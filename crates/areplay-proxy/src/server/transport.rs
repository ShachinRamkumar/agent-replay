use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use areplay_types::HttpExchange;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use http::header::{CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::redact::redact_headers;

use super::capture::Capture;
use super::{State, StreamTasks};

pub(super) type ProxyBody = UnsyncBoxBody<Bytes, io::Error>;
type ChunkStream = Pin<Box<dyn Stream<Item = io::Result<Chunk>> + Send>>;

struct Chunk {
    bytes: Bytes,
    recorded_offset_ms: Option<u64>,
}

enum Payload {
    Complete(Vec<u8>),
    Stream(ChunkStream),
}

pub(super) struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    is_sse: bool,
    error_message: Option<String>,
    payload: Payload,
}

impl Reply {
    pub(super) fn json(status: StatusCode, body: Value) -> Self {
        Self::text(status, "application/json", body.to_string())
    }

    fn text(status: StatusCode, content_type: &'static str, body: String) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        Self {
            status,
            headers,
            is_sse: false,
            error_message: None,
            payload: Payload::Complete(body.into_bytes()),
        }
    }

    pub(super) fn diagnostic(status: StatusCode, code: &str, message: &str) -> Self {
        let mut reply = Self::json(status, json!({ "error": code, "message": message }));
        reply.error_message = Some(message.to_owned());
        reply
    }

    pub(super) fn injected_status(status: u16, body: Option<&str>) -> Self {
        let status = StatusCode::from_u16(status).expect("validated fault status");
        if let Some(body) = body {
            let content_type = if serde_json::from_str::<Value>(body).is_ok() {
                "application/json"
            } else {
                "text/plain; charset=utf-8"
            };
            return Self::text(status, content_type, body.to_owned());
        }
        let (code, message) = if status == StatusCode::TOO_MANY_REQUESTS {
            (
                "rate_limit_exceeded",
                "Rate limit exceeded. Please retry later.".to_owned(),
            )
        } else {
            (
                "injected_http_status",
                format!("The proxy injected HTTP {}.", status.as_u16()),
            )
        };
        Self::json(
            status,
            json!({
                "error": { "type": code, "code": code, "message": message }
            }),
        )
    }

    pub(super) fn replay(exchange: HttpExchange, fast: bool) -> Self {
        let Ok(status) = StatusCode::from_u16(exchange.response_status) else {
            return Self::diagnostic(
                StatusCode::BAD_GATEWAY,
                "invalid_recorded_status",
                "The recorded exchange has an invalid response status.",
            );
        };
        if !(200..=599).contains(&status.as_u16()) {
            return Self::diagnostic(
                StatusCode::BAD_GATEWAY,
                "invalid_recorded_status",
                "The recorded exchange has an invalid final response status.",
            );
        }
        let mut headers = restore_headers(exchange.response_headers);
        remove_hop_headers(&mut headers);
        let payload = if exchange.is_sse && !exchange.sse_chunks.is_empty() {
            let started = Instant::now();
            let chunks = stream::iter(exchange.sse_chunks).then(move |chunk| async move {
                if !fast {
                    let target = Duration::from_millis(chunk.offset_ms);
                    if let Some(delay) = target.checked_sub(started.elapsed())
                        && !delay.is_zero()
                    {
                        tokio::time::sleep(delay).await;
                    }
                }
                Ok(Chunk {
                    bytes: Bytes::from(chunk.data),
                    recorded_offset_ms: Some(chunk.offset_ms),
                })
            });
            Payload::Stream(Box::pin(chunks))
        } else {
            Payload::Complete(exchange.response_body)
        };
        Self {
            status,
            headers,
            is_sse: exchange.is_sse,
            error_message: None,
            payload,
        }
    }

    pub(super) async fn respond(
        self,
        mut capture: Capture,
        state: Arc<State>,
        streams: StreamTasks,
    ) -> Response<ProxyBody> {
        capture.set_response(self.status.as_u16(), &self.headers, self.is_sse);
        if self.error_message.is_some() {
            capture.step.error_message = self.error_message;
        }
        let payload = if capture.exchange.method == Method::HEAD.as_str()
            || matches!(
                self.status,
                StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
            ) {
            Payload::Complete(Vec::new())
        } else {
            self.payload
        };
        let body = match payload {
            Payload::Complete(bytes) => {
                let body = Bytes::from(bytes.clone());
                capture.exchange.response_body = bytes;
                state.save(capture).await;
                Full::new(body)
                    .map_err(|never| match never {})
                    .boxed_unsync()
            }
            Payload::Stream(chunks) => start_stream(capture, chunks, state, streams),
        };
        let mut response = Response::new(body);
        *response.status_mut() = self.status;
        *response.headers_mut() = self.headers;
        response
    }
}

fn start_stream(
    mut capture: Capture,
    mut chunks: ChunkStream,
    state: Arc<State>,
    streams: StreamTasks,
) -> ProxyBody {
    let (sender, receiver) = mpsc::channel(1);
    let mut tasks = streams.lock().expect("stream task lock poisoned");
    while let Some(result) = tasks.try_join_next() {
        if let Err(error) = result {
            state.report_error(error.into());
        }
    }
    tasks.spawn(async move {
        let mut stream_error = None;
        while let Some(result) = chunks.next().await {
            match result {
                Ok(chunk) => {
                    capture.append_chunk(&chunk.bytes, chunk.recorded_offset_ms);
                    if !sender.is_closed() {
                        let _ = sender.send(Ok(Frame::data(chunk.bytes))).await;
                    }
                }
                Err(error) => {
                    capture.step.is_error = true;
                    capture.step.error_message = Some(error.to_string());
                    stream_error = Some(error);
                    break;
                }
            }
        }
        state.save(capture).await;
        if let Some(error) = stream_error {
            let _ = sender.send(Err(error)).await;
        }
    });
    let frames = stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|frame| (frame, receiver))
    });
    StreamBody::new(frames).boxed_unsync()
}

pub(super) struct Upstream {
    base: String,
    client: reqwest::Client,
}

impl Upstream {
    pub(super) fn new(base: &str) -> Result<Self> {
        let url = reqwest::Url::parse(base).context("invalid upstream base URL")?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            bail!(
                "upstream base URL must be an HTTP(S) origin or base path without credentials, query, or fragment"
            );
        }
        let client = reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .build()
            .context("could not build upstream HTTP client")?;
        Ok(Self {
            base: url.as_str().trim_end_matches('/').to_owned(),
            client,
        })
    }

    pub(super) fn display_url(&self, target: &str) -> String {
        format!("{}{target}", self.base)
    }

    pub(super) async fn forward(
        &self,
        parts: &http::request::Parts,
        target: &str,
        body: Vec<u8>,
    ) -> Reply {
        if !target.starts_with('/') || parts.method == Method::CONNECT {
            return Reply::diagnostic(
                StatusCode::BAD_REQUEST,
                "unsupported_request_target",
                "The proxy requires a path and does not support CONNECT.",
            );
        }
        let mut headers = parts.headers.clone();
        remove_hop_headers(&mut headers);
        headers.remove(HOST);
        headers.remove(CONTENT_LENGTH);
        headers.remove(http::header::EXPECT);
        let result = self
            .client
            .request(parts.method.clone(), self.display_url(target))
            .headers(headers)
            .body(body)
            .send()
            .await;
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                tracing::debug!(error = %error.without_url(), "upstream request failed");
                return Reply::diagnostic(
                    StatusCode::BAD_GATEWAY,
                    "upstream_request_failed",
                    "The upstream server did not return a response.",
                );
            }
        };
        let status = response.status();
        let mut headers = response.headers().clone();
        remove_hop_headers(&mut headers);
        let is_sse = headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
            });
        let payload = if is_sse {
            let chunks = response.bytes_stream().map(|result| {
                result
                    .map(|bytes| Chunk {
                        bytes,
                        recorded_offset_ms: None,
                    })
                    .map_err(|_| io::Error::other("The upstream SSE stream ended with an error."))
            });
            Payload::Stream(Box::pin(chunks))
        } else {
            match response.bytes().await {
                Ok(bytes) => Payload::Complete(bytes.to_vec()),
                Err(_) => {
                    return Reply::diagnostic(
                        StatusCode::BAD_GATEWAY,
                        "upstream_body_error",
                        "The proxy could not read the upstream response.",
                    );
                }
            }
        };
        Reply {
            status,
            headers,
            is_sse,
            error_message: None,
            payload,
        }
    }
}

fn remove_hop_headers(headers: &mut HeaderMap) {
    let connection_headers: Vec<_> = headers
        .get_all(CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect();
    for name in connection_headers {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

pub(super) fn record_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut fields = BTreeMap::new();
    for name in headers.keys() {
        // HTTP values cannot contain CR or LF. Use LF for repeats and CR for opaque bytes.
        let values: Vec<_> = headers
            .get_all(name)
            .iter()
            .map(|value| match std::str::from_utf8(value.as_bytes()) {
                Ok(text) => text.to_owned(),
                Err(_) => format!("\r{}", hex::encode(value.as_bytes())),
            })
            .collect();
        fields.insert(name.as_str().to_owned(), values.join("\n"));
    }
    redact_headers(&fields)
}

fn restore_headers(fields: BTreeMap<String, String>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, values) in fields {
        if let Ok(name) = HeaderName::from_bytes(name.as_bytes()) {
            for value in values.split('\n') {
                let bytes = match value.strip_prefix('\r') {
                    Some(hex) => match hex::decode(hex) {
                        Ok(bytes) => bytes,
                        Err(_) => continue,
                    },
                    None => value.as_bytes().to_vec(),
                };
                if let Ok(value) = HeaderValue::from_bytes(&bytes) {
                    headers.append(name.clone(), value);
                }
            }
        }
    }
    headers
}
