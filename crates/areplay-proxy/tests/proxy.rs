use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use areplay_proxy::{
    ProxyConfig, ProxyMode, ProxyServer, RunningProxy, VecExchangeSink, compute_request_fingerprint,
};
use areplay_types::{FaultRule, HttpExchange, Step, StepKind, TokenUsage};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::header::{AUTHORIZATION, CONNECTION, CONTENT_TYPE, SET_COOKIE};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use reqwest::Client;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};

const CHAT: &str = "/v1/chat/completions?tag=a%2Fb";
const MESSAGES: &str = "/v1/messages";
const CHAT_REQUEST: &str = r#"{"model":"gpt-original","messages":[]}"#;
const MESSAGES_REQUEST: &str = r#"{"model":"claude-sonnet-4","stream":true}"#;
const CHAT_RESPONSE: &str = r#"{"usage":{"prompt_tokens":23,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":12}}}"#;
const SSE_FIRST: &str = concat!(
    "event: message_start\r\n",
    "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":17,\"cache_read_input_tokens\":5,\"cache_creation_input_tokens\":3}}}\r\n\r\n",
    "event: message_delta\n",
    "data: {\"type\":\"message_delta\",\"usage\":"
);
const SSE_SECOND: &str = "{\"output_tokens\":8}}\n\ndata: malformed\n\ndata: [DONE]\n\n";

type TestBody = UnsyncBoxBody<Bytes, Infallible>;
type Entry = (Step, HttpExchange);

struct SeenRequest {
    target: String,
    headers: HeaderMap,
    body: Vec<u8>,
}

struct Upstream {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<SeenRequest>>>,
    release_sse: Arc<Semaphore>,
    listener: JoinHandle<()>,
}

impl Upstream {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let release_sse = Arc::new(Semaphore::new(0));
        let request_log = requests.clone();
        let gate = release_sse.clone();
        let listener = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (socket, _) = result.unwrap();
                        let log = request_log.clone();
                        let gate = gate.clone();
                        connections.spawn(async move {
                            let _ = http1::Builder::new()
                                .auto_date_header(false)
                                .serve_connection(TokioIo::new(socket), service_fn(move |request| {
                                    upstream_reply(request, log.clone(), gate.clone())
                                }))
                                .await;
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Self {
            addr,
            requests,
            release_sse,
            listener,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    async fn shutdown(self) {
        self.listener.abort();
        assert!(self.listener.await.unwrap_err().is_cancelled());
        assert!(tokio::net::TcpStream::connect(self.addr).await.is_err());
    }
}

async fn upstream_reply(
    request: Request<Incoming>,
    requests: Arc<Mutex<Vec<SeenRequest>>>,
    release_sse: Arc<Semaphore>,
) -> Result<Response<TestBody>, Infallible> {
    let (parts, body) = request.into_parts();
    let is_sse = parts.uri.path() == MESSAGES;
    let body = body.collect().await.unwrap().to_bytes().to_vec();
    requests.lock().unwrap().push(SeenRequest {
        target: parts.uri.path_and_query().unwrap().as_str().to_owned(),
        headers: parts.headers,
        body,
    });
    let (content_type, body) = if is_sse {
        let first =
            stream::once(async { Ok(Frame::data(Bytes::from_static(SSE_FIRST.as_bytes()))) });
        let second = stream::once(async move {
            release_sse.acquire().await.unwrap().forget();
            Ok(Frame::data(Bytes::from_static(SSE_SECOND.as_bytes())))
        });
        (
            "text/event-stream; charset=utf-8",
            StreamBody::new(first.chain(second)).boxed_unsync(),
        )
    } else {
        (
            "application/json",
            Full::new(Bytes::from_static(CHAT_RESPONSE.as_bytes())).boxed_unsync(),
        )
    };
    Ok(Response::builder()
        .status(if is_sse { 200 } else { 201 })
        .header(CONTENT_TYPE, content_type)
        .header(SET_COOKIE, "session=secret")
        .header("x-upstream", "mock")
        .header("x-repeat", "one")
        .header("x-repeat", "two")
        .header("x-opaque", HeaderValue::from_bytes(b"\xe9").unwrap())
        .header(CONNECTION, "x-hop-by-hop")
        .header("x-hop-by-hop", "private")
        .body(body)
        .unwrap())
}

fn client() -> Client {
    Client::builder()
        .http1_only()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

async fn start_proxy(mode: ProxyMode, faults: Vec<FaultRule>) -> (RunningProxy, VecExchangeSink) {
    let sink = VecExchangeSink::new();
    let proxy = ProxyServer::start(
        ProxyConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            mode,
            faults,
        },
        sink.clone(),
    )
    .await
    .unwrap();
    assert_eq!(proxy.base_url(), format!("http://{}", proxy.addr()));
    (proxy, sink)
}

fn assert_headers(headers: &HeaderMap, cookie: &str) {
    assert_eq!(headers[SET_COOKIE], cookie);
    assert_eq!(headers["x-upstream"], "mock");
    assert_eq!(
        headers.get_all("x-repeat").iter().collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert_eq!(headers["x-opaque"].as_bytes(), b"\xe9");
    assert!(!headers.contains_key("x-hop-by-hop"));
}

async fn record_baseline() -> Vec<Entry> {
    let upstream = Upstream::start().await;
    let (proxy, sink) = start_proxy(
        ProxyMode::Record {
            upstream_base_url: upstream.base_url(),
        },
        vec![],
    )
    .await;
    let client = client();
    let chat = client
        .post(format!("{}{CHAT}", proxy.base_url()))
        .header(AUTHORIZATION, "Bearer live-secret")
        .header("proxy-authorization", "Basic proxy-secret")
        .header(CONNECTION, "x-client-hop")
        .header("x-client-hop", "do not forward")
        .body(CHAT_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(chat.status(), StatusCode::CREATED);
    assert_headers(chat.headers(), "session=secret");
    assert_eq!(chat.bytes().await.unwrap(), CHAT_RESPONSE);

    let messages = client
        .post(format!("{}{MESSAGES}", proxy.base_url()))
        .header("x-api-key", "live-key")
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(messages.status(), StatusCode::OK);
    assert_eq!(
        messages.headers()[CONTENT_TYPE],
        "text/event-stream; charset=utf-8"
    );
    assert_headers(messages.headers(), "session=secret");
    let mut body = messages.bytes_stream();
    let first = timeout(Duration::from_secs(2), body.next()).await.unwrap();
    assert_eq!(first.unwrap().unwrap(), SSE_FIRST);
    sleep(Duration::from_millis(55)).await;
    upstream.release_sse.add_permits(1);
    let mut remaining = Vec::new();
    while let Some(chunk) = body.next().await {
        remaining.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(remaining, SSE_SECOND.as_bytes());

    proxy.shutdown().await.unwrap();
    {
        let requests = upstream.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].target, CHAT);
        assert_eq!(requests[0].body, CHAT_REQUEST.as_bytes());
        assert_eq!(requests[0].headers[AUTHORIZATION], "Bearer live-secret");
        assert!(!requests[0].headers.contains_key("proxy-authorization"));
        assert!(!requests[0].headers.contains_key("x-client-hop"));
        assert_eq!(requests[1].headers["x-api-key"], "live-key");
    }
    upstream.shutdown().await;
    sink.snapshot()
}

fn exchanges(entries: &[Entry]) -> Vec<HttpExchange> {
    entries
        .iter()
        .map(|(_, exchange)| exchange.clone())
        .collect()
}

#[tokio::test]
async fn record_streams_and_redacts_json_and_sse() {
    let entries = record_baseline().await;
    assert_eq!(entries.len(), 2);
    let (chat_step, chat) = &entries[0];
    assert_eq!(chat_step.step_index, 1);
    assert_eq!(chat_step.kind, StepKind::LlmCall);
    assert_eq!(chat_step.provider.as_deref(), Some("openai"));
    assert_eq!(chat_step.model.as_deref(), Some("gpt-original"));
    assert_eq!(chat_step.status_code, Some(201));
    assert_eq!(
        chat_step.usage,
        TokenUsage {
            input_tokens: 23,
            output_tokens: 7,
            cached_input_tokens: 12
        }
    );
    assert_eq!(chat.request_headers["authorization"], "[REDACTED]");
    assert_eq!(chat.request_headers["proxy-authorization"], "[REDACTED]");
    assert_eq!(chat.response_headers["set-cookie"], "[REDACTED]");
    assert!(!chat.is_sse);
    assert_eq!(
        chat.request_fingerprint,
        compute_request_fingerprint("POST", CHAT, CHAT_REQUEST.as_bytes())
    );
    assert_eq!(
        chat_step.request_fingerprint.as_ref(),
        Some(&chat.request_fingerprint)
    );

    let (message_step, messages) = &entries[1];
    assert_eq!(message_step.step_index, 2);
    assert_eq!(message_step.provider.as_deref(), Some("anthropic"));
    assert_eq!(message_step.label, "POST /v1/messages (claude-sonnet-4)");
    assert_eq!(
        message_step.usage,
        TokenUsage {
            input_tokens: 25,
            output_tokens: 8,
            cached_input_tokens: 5
        }
    );
    assert_eq!(messages.request_headers["x-api-key"], "[REDACTED]");
    assert_eq!(messages.response_headers["set-cookie"], "[REDACTED]");
    assert!(messages.is_sse);
    assert_eq!(messages.sse_chunks.len(), 2);
    assert_eq!(messages.sse_chunks[0].data, SSE_FIRST.as_bytes());
    assert_eq!(messages.sse_chunks[1].data, SSE_SECOND.as_bytes());
    assert!(messages.sse_chunks[1].offset_ms - messages.sse_chunks[0].offset_ms >= 50);
    assert_eq!(
        messages.response_body,
        [SSE_FIRST, SSE_SECOND].concat().as_bytes()
    );
}

#[tokio::test]
async fn strict_offline_replay_serves_saved_bytes_and_paces_sse() {
    let baseline = record_baseline().await;
    let recorded = exchanges(&baseline);
    let (proxy, sink) = start_proxy(
        ProxyMode::OfflineReplay {
            recorded: recorded.clone(),
            fast: false,
            strict_fingerprint: true,
        },
        vec![],
    )
    .await;
    let client = client();
    let chat_url = format!("{}{CHAT}", proxy.base_url());
    let chat = client
        .post(chat_url.clone())
        .body(r#"{ "messages": [], "model": "gpt-original" }"#)
        .send()
        .await
        .unwrap();
    assert_eq!(chat.status(), recorded[0].response_status);
    assert_headers(chat.headers(), "[REDACTED]");
    assert_eq!(
        chat.bytes().await.unwrap().as_ref(),
        recorded[0].response_body
    );

    let started = Instant::now();
    let messages = client
        .post(format!("{}{MESSAGES}", proxy.base_url()))
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(messages.status(), recorded[1].response_status);
    assert_headers(messages.headers(), "[REDACTED]");
    assert_eq!(
        messages.bytes().await.unwrap().as_ref(),
        recorded[1].response_body
    );
    assert!(started.elapsed() >= Duration::from_millis(recorded[1].sse_chunks[1].offset_ms));
    let exhausted = client
        .post(chat_url)
        .body(CHAT_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(exhausted.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        exhausted.json::<Value>().await.unwrap()["error"],
        "replay_exhausted"
    );
    proxy.shutdown().await.unwrap();
    assert_eq!(sink.snapshot()[1].1.sse_chunks, recorded[1].sse_chunks);

    let (proxy, _) = start_proxy(
        ProxyMode::OfflineReplay {
            recorded: recorded.clone(),
            fast: true,
            strict_fingerprint: true,
        },
        vec![],
    )
    .await;
    let mismatch = client
        .post(format!("{}{CHAT}", proxy.base_url()))
        .body(r#"{"model":"other"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::CONFLICT);
    let problem = mismatch.json::<Value>().await.unwrap();
    assert_eq!(problem["step_index"], 1);
    assert_eq!(
        problem["expected_fingerprint"],
        recorded[0].request_fingerprint
    );
    assert_eq!(
        problem["actual_fingerprint"],
        compute_request_fingerprint("POST", CHAT, br#"{"model":"other"}"#)
    );
    proxy.shutdown().await.unwrap();
}

#[tokio::test]
async fn fork_replays_prefix_then_swaps_models_and_injects_faults() {
    let baseline = record_baseline().await;
    let upstream = Upstream::start().await;
    let global_latency = FaultRule::parse("latency:50ms@step4").unwrap();
    let (proxy, sink) = start_proxy(
        ProxyMode::CounterfactualFork {
            upstream_base_url: upstream.base_url(),
            recorded: exchanges(&baseline),
            fork_at_step: 2,
            fast_prefix: true,
            model_override: Some("fork-model".into()),
            faults: [
                "http:429@step3",
                "model:rule-model@step4",
                "drop@step5",
                "timeout:35ms@step6",
            ]
            .into_iter()
            .map(|rule| FaultRule::parse(rule).unwrap())
            .collect(),
        },
        vec![global_latency, FaultRule::parse("http:500@step1").unwrap()],
    )
    .await;
    let client = client();
    let url = format!("{}{CHAT}", proxy.base_url());
    let send = || client.post(url.clone()).body(CHAT_REQUEST).send();

    assert_eq!(send().await.unwrap().text().await.unwrap(), CHAT_RESPONSE);
    assert_eq!(upstream.request_count(), 0);
    assert_eq!(send().await.unwrap().status(), StatusCode::CREATED);
    assert_eq!(upstream.request_count(), 1);
    let limited = send().await.unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        limited.json::<Value>().await.unwrap()["error"]["type"],
        "rate_limit_exceeded"
    );
    assert_eq!(upstream.request_count(), 1);
    let started = Instant::now();
    assert_eq!(send().await.unwrap().status(), StatusCode::CREATED);
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert!(send().await.is_err());
    let started = Instant::now();
    let timed_out = send().await.unwrap();
    assert_eq!(timed_out.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(started.elapsed() >= Duration::from_millis(35));
    assert_eq!(upstream.request_count(), 2);
    {
        let requests = upstream.requests.lock().unwrap();
        let models: Vec<_> = requests
            .iter()
            .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap()["model"].clone())
            .collect();
        assert_eq!(models, [json!("fork-model"), json!("rule-model")]);
    }
    proxy.shutdown().await.unwrap();
    upstream.shutdown().await;
    let captures = sink.snapshot();
    assert_eq!(
        captures
            .iter()
            .map(|(step, _)| step.step_index)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6]
    );
    assert_eq!(captures[0].1.response_body, baseline[0].1.response_body);
    assert_eq!(captures[0].0.injected_fault, None);
    assert_eq!(captures[1].0.model.as_deref(), Some("fork-model"));
    assert_eq!(captures[1].1.request_body, CHAT_REQUEST.as_bytes());
    assert_eq!(
        captures[1].1.request_fingerprint,
        baseline[0].1.request_fingerprint
    );
    assert_eq!(
        captures[2].0.injected_fault.as_deref(),
        Some("http:429@step3")
    );
    assert!(captures[2].0.is_error);
    assert_eq!(captures[3].0.model.as_deref(), Some("rule-model"));
    assert_eq!(
        captures[3].0.injected_fault.as_deref(),
        Some("model:rule-model@step4")
    );
    assert_eq!(captures[4].0.injected_fault.as_deref(), Some("drop@step5"));
    assert_eq!(captures[4].0.status_code, None);
    assert_eq!(captures[4].1.response_status, 0);
    assert!(captures[4].0.is_error);
    assert_eq!(
        captures[5].0.injected_fault.as_deref(),
        Some("timeout:35ms@step6")
    );
    assert_eq!(captures[5].0.status_code, Some(504));
    assert!(captures[5].0.is_error);
}

#[tokio::test]
async fn non_strict_replay_prefers_unused_fingerprints_and_accepts_faults() {
    let baseline = record_baseline().await;
    let mut recorded = exchanges(&baseline);
    // At normal speed step 2 would extend beyond the client's request timeout.
    recorded[1].sse_chunks[1].offset_ms = 30_000;
    let (proxy, sink) = start_proxy(
        ProxyMode::OfflineReplay {
            recorded: recorded.clone(),
            fast: true,
            strict_fingerprint: false,
        },
        vec![FaultRule::parse("http:503@step3").unwrap()],
    )
    .await;
    let client = client();
    let stream_url = format!("{}{MESSAGES}", proxy.base_url());
    let sse = client
        .post(&stream_url)
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(
        sse.bytes().await.unwrap().as_ref(),
        recorded[1].response_body
    );
    let chat = client
        .post(format!("{}{CHAT}", proxy.base_url()))
        .body(CHAT_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(chat.bytes().await.unwrap(), CHAT_RESPONSE);
    let exhausted = client
        .post(&stream_url)
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(exhausted.status(), StatusCode::BAD_GATEWAY);
    proxy.shutdown().await.unwrap();
    assert_eq!(sink.snapshot()[0].1.sse_chunks, recorded[1].sse_chunks);

    let (proxy, sink) = start_proxy(
        ProxyMode::OfflineReplay {
            recorded,
            fast: true,
            strict_fingerprint: false,
        },
        vec![FaultRule::parse("http:503@step2").unwrap()],
    )
    .await;
    // Step 1 falls back to its recorded response when no fingerprint matches.
    let fallback = client
        .get(format!("{}/unrecognized", proxy.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(fallback.status(), StatusCode::CREATED);
    let fault = client
        .post(format!("{}{MESSAGES}", proxy.base_url()))
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(fault.status(), StatusCode::SERVICE_UNAVAILABLE);
    proxy.shutdown().await.unwrap();
    let captures = sink.snapshot();
    assert_eq!(captures[0].0.label, "GET /unrecognized");
    assert_eq!(captures[0].0.kind, StepKind::ToolHttpCall);
    assert_eq!(
        captures[1].0.injected_fault.as_deref(),
        Some("http:503@step2")
    );
}

#[tokio::test]
async fn record_finishes_sse_capture_after_client_disconnects() {
    let upstream = Upstream::start().await;
    let (proxy, sink) = start_proxy(
        ProxyMode::Record {
            upstream_base_url: upstream.base_url(),
        },
        vec![FaultRule::parse("http:503@step1").unwrap()],
    )
    .await;
    let client = client();
    let unavailable = client
        .post(format!("{}{CHAT}", proxy.base_url()))
        .body(CHAT_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(upstream.request_count(), 0);

    let mut response = client
        .post(format!("{}{MESSAGES}", proxy.base_url()))
        .body(MESSAGES_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(response.chunk().await.unwrap().unwrap(), SSE_FIRST);
    drop(response);
    drop(client);
    let shutdown = tokio::spawn(proxy.shutdown());
    upstream.release_sse.add_permits(1);
    timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        sink.snapshot()[1].1.response_body,
        [SSE_FIRST, SSE_SECOND].concat().as_bytes()
    );
    upstream.shutdown().await;
}
