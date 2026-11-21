use areplay_types::{StepKind, TokenUsage};
use serde_json::Value;

/// Provider and display metadata inferred from the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestInfo {
    pub provider: String,
    pub model: Option<String>,
    pub kind: StepKind,
    pub label: String,
}

/// Identify the provider and model of a POST request.
pub fn extract_request_info(path: &str, req_body: &[u8]) -> RequestInfo {
    request_info("POST", path, req_body)
}

pub(crate) fn request_info(method: &str, target: &str, body: &[u8]) -> RequestInfo {
    let path = target.split_once('?').map_or(target, |(path, _)| path);
    let endpoint = path
        .trim_end_matches('/')
        .strip_prefix("/v1/")
        .unwrap_or_else(|| path.trim_matches('/'));
    let provider = match endpoint {
        "messages" | "messages/count_tokens" => "anthropic",
        "chat/completions" | "completions" | "responses" | "embeddings" => "openai",
        _ if endpoint.starts_with("responses/") => "openai",
        _ => "http",
    };
    let kind = if provider == "http" {
        StepKind::ToolHttpCall
    } else {
        StepKind::LlmCall
    };
    let model = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|json| json.get("model")?.as_str().map(str::to_owned));
    let label = match &model {
        Some(model) => format!("{method} {path} ({model})"),
        None => format!("{method} {path}"),
    };
    RequestInfo {
        provider: provider.to_owned(),
        model,
        kind,
        label,
    }
}

/// Extract token totals from a JSON response or the usage events in an SSE response.
pub fn extract_token_usage(resp_body: &[u8], is_sse: bool) -> TokenUsage {
    let mut usage = Usage::default();
    if is_sse {
        let body = String::from_utf8_lossy(resp_body);
        let body = body.trim_start_matches('\u{feff}');
        let normalized;
        let body = if body.contains('\r') {
            normalized = body.replace("\r\n", "\n").replace('\r', "\n");
            normalized.as_str()
        } else {
            body
        };
        let mut data = Vec::new();
        for line in body.split('\n').chain(std::iter::once("")) {
            if line.is_empty() {
                read_event_usage(&data, &mut usage);
                data.clear();
            } else if let Some(value) = line.strip_prefix("data:") {
                data.push(value.strip_prefix(' ').unwrap_or(value));
            }
        }
    } else if let Ok(response) = serde_json::from_slice(resp_body) {
        update_usage(&response, &mut usage);
    }
    usage.totals()
}

fn read_event_usage(data: &[&str], usage: &mut Usage) {
    if data.len() > 1
        && let Ok(event) = serde_json::from_str(&data.join("\n"))
    {
        update_usage(&event, usage);
        return;
    }
    for line in data {
        if let Ok(event) = serde_json::from_str(line) {
            update_usage(&event, usage);
        }
    }
}

#[derive(Default)]
struct Usage {
    input_tokens: u64,
    output_tokens: u64,
    openai_cached: u64,
    anthropic_cache_read: Option<u64>,
    anthropic_cache_write: u64,
}

impl Usage {
    fn totals(self) -> TokenUsage {
        let cache_read = self.anthropic_cache_read.unwrap_or_default();
        TokenUsage {
            input_tokens: self
                .input_tokens
                .saturating_add(cache_read)
                .saturating_add(self.anthropic_cache_write),
            output_tokens: self.output_tokens,
            cached_input_tokens: self.anthropic_cache_read.unwrap_or(self.openai_cached),
        }
    }
}

fn update_usage(response: &Value, usage: &mut Usage) {
    // Anthropic starts with message.usage. OpenAI Responses reports response.usage at completion.
    for fields in [
        &response["message"]["usage"],
        &response["response"]["usage"],
        &response["usage"],
    ] {
        if let Some(input) = fields["input_tokens"]
            .as_u64()
            .or_else(|| fields["prompt_tokens"].as_u64())
        {
            usage.input_tokens = input;
        }
        if let Some(output) = fields["output_tokens"]
            .as_u64()
            .or_else(|| fields["completion_tokens"].as_u64())
        {
            usage.output_tokens = output;
        }
        if let Some(cached) = fields["prompt_tokens_details"]["cached_tokens"]
            .as_u64()
            .or_else(|| fields["input_tokens_details"]["cached_tokens"].as_u64())
        {
            usage.openai_cached = cached;
        }
        if let Some(read) = fields["cache_read_input_tokens"].as_u64() {
            usage.anthropic_cache_read = Some(read);
        }
        if let Some(write) = fields["cache_creation_input_tokens"].as_u64() {
            usage.anthropic_cache_write = write;
        }
    }
}

/// Set the top-level model on a JSON object. Other bodies are returned verbatim.
pub fn rewrite_request_model(req_body: &[u8], new_model: &str) -> Vec<u8> {
    let Ok(Value::Object(mut request)) = serde_json::from_slice(req_body) else {
        return req_body.to_vec();
    };
    request.insert("model".to_owned(), Value::String(new_model.to_owned()));
    Value::Object(request).to_string().into_bytes()
}
