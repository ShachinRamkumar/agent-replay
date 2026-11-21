use areplay_types::{HttpExchange, SseChunk, Step};
use http::HeaderMap;
use http::request::Parts;
use tokio::time::Instant;

use crate::fingerprint::compute_request_fingerprint;
use crate::llm::{extract_token_usage, request_info};

use super::transport::record_headers;

pub(super) struct Capture {
    pub(super) started: Instant,
    pub(super) step: Step,
    pub(super) exchange: HttpExchange,
}

impl Capture {
    pub(super) fn new(step_index: u32, parts: &Parts) -> Self {
        let started = Instant::now();
        let method = parts.method.to_string();
        let path_and_query = parts
            .uri
            .path_and_query()
            .map_or("/", |target| target.as_str());
        let info = request_info(&method, path_and_query, &[]);
        Self {
            started,
            step: Step {
                step_index,
                kind: info.kind,
                started_at_ms: chrono::Utc::now().timestamp_millis(),
                duration_ms: 0,
                label: info.label,
                provider: Some(info.provider),
                model: info.model,
                status_code: None,
                is_error: false,
                error_message: None,
                usage: Default::default(),
                pre_snapshot_id: None,
                post_snapshot_id: None,
                injected_fault: None,
                request_fingerprint: None,
            },
            exchange: HttpExchange {
                step_index,
                method,
                path_and_query: path_and_query.to_owned(),
                upstream_url: String::new(),
                request_headers: record_headers(&parts.headers),
                request_body: Vec::new(),
                request_fingerprint: String::new(),
                response_status: 0,
                response_headers: Default::default(),
                response_body: Vec::new(),
                is_sse: false,
                sse_chunks: Vec::new(),
                duration_ms: 0,
            },
        }
    }

    pub(super) fn set_request_body(&mut self, body: Vec<u8>) {
        self.set_request_info(&body);
        let fingerprint = compute_request_fingerprint(
            &self.exchange.method,
            &self.exchange.path_and_query,
            &body,
        );
        self.step.request_fingerprint = Some(fingerprint.clone());
        self.exchange.request_fingerprint = fingerprint;
        self.exchange.request_body = body;
    }

    pub(super) fn set_request_info(&mut self, body: &[u8]) {
        let info = request_info(&self.exchange.method, &self.exchange.path_and_query, body);
        self.step.model = info.model;
        self.step.label = info.label;
    }

    pub(super) fn set_response(&mut self, status: u16, headers: &HeaderMap, is_sse: bool) {
        self.step.status_code = Some(status);
        self.step.is_error |= status >= 400;
        self.exchange.response_status = status;
        self.exchange.response_headers = record_headers(headers);
        self.exchange.is_sse = is_sse;
    }

    pub(super) fn append_chunk(&mut self, data: &[u8], offset_ms: Option<u64>) {
        self.exchange.sse_chunks.push(SseChunk {
            offset_ms: offset_ms.unwrap_or_else(|| self.elapsed_ms()),
            data: data.to_vec(),
        });
        self.exchange.response_body.extend_from_slice(data);
    }

    fn elapsed_ms(&self) -> u64 {
        self.started
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    pub(super) fn finish(&mut self) {
        let duration = self.elapsed_ms();
        self.step.duration_ms = duration;
        self.exchange.duration_ms = duration;
        self.step.usage = extract_token_usage(&self.exchange.response_body, self.exchange.is_sse);
    }
}
