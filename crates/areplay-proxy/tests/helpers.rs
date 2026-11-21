use std::collections::BTreeMap;

use areplay_proxy::{
    compute_request_fingerprint, extract_request_info, extract_token_usage, redact_headers,
    rewrite_request_model,
};
use areplay_types::{StepKind, TokenUsage};
use serde_json::{Value, json};

#[test]
fn fingerprint_sorts_nested_objects_and_preserves_other_request_inputs() {
    let target = "/v1/test?q=1";
    let original = br#"{"z":0, "a":[{"z":2,"a":1},3]}"#;
    let digest = compute_request_fingerprint("POST", target, original);
    assert_eq!(
        digest,
        "f1b73f41df8656ce85a0d75f9dda2cbe8fc107758445a9e68bf60e3428b78d17"
    );
    assert_eq!(
        digest,
        compute_request_fingerprint("POST", target, br#"{ "a": [{"a":1,"z":2},3], "z":0 }"#)
    );
    assert_ne!(
        digest,
        compute_request_fingerprint("POST", target, br#"{"a":[3,{"a":1,"z":2}],"z":0}"#)
    );
    assert_ne!(digest, compute_request_fingerprint("GET", target, original));
    assert_ne!(
        digest,
        compute_request_fingerprint("POST", "/v1/test?q=2", original)
    );
    assert_ne!(
        compute_request_fingerprint("POST", target, b"plain text"),
        compute_request_fingerprint("POST", target, b"plain text ")
    );
}

#[test]
fn redaction_is_case_insensitive_and_preserves_header_names() {
    let sensitive = [
        "Authorization",
        "PROXY-Authorization",
        "X-API-Key",
        "Api-Key",
        "COOKIE",
        "Set-Cookie",
        "X-Auth-Token",
        "X-Goog-Api-Key",
    ];
    let mut headers: BTreeMap<_, _> = sensitive
        .iter()
        .map(|name| (name.to_string(), "secret".to_owned()))
        .collect();
    headers.insert("X-Visible".to_owned(), "value".to_owned());
    let redacted = redact_headers(&headers);
    for name in sensitive {
        assert_eq!(redacted[name], "[REDACTED]");
        assert_eq!(headers[name], "secret");
    }
    assert_eq!(redacted["X-Visible"], "value");
}

#[test]
fn provider_helpers_detect_routes_and_only_rewrite_top_level_models() {
    let request = br#"{"model":"original","nested":{"model":"keep"}}"#;
    let info = extract_request_info("/v1/responses?query=ignored", request);
    assert_eq!(info.provider, "openai");
    assert_eq!(info.label, "POST /v1/responses (original)");
    assert_eq!(info.model.as_deref(), Some("original"));
    assert_eq!(info.kind, StepKind::LlmCall);
    let generic = extract_request_info("/uploads", b"binary");
    assert_eq!(generic.provider, "http");
    assert_eq!(generic.kind, StepKind::ToolHttpCall);
    assert_eq!(generic.model, None);
    let rewritten = rewrite_request_model(request, "replacement");
    assert_eq!(
        serde_json::from_slice::<Value>(&rewritten).unwrap(),
        json!({"model":"replacement","nested":{"model":"keep"}})
    );
    assert_eq!(rewrite_request_model(b"binary", "replacement"), b"binary");
    assert_eq!(rewrite_request_model(b"[]", "replacement"), b"[]");
}

#[test]
fn usage_supports_responses_json_and_sse_and_anthropic_json() {
    let expected = TokenUsage {
        input_tokens: 41,
        output_tokens: 12,
        cached_input_tokens: 7,
    };
    assert_eq!(
        extract_token_usage(
            br#"{"usage":{"input_tokens":41,"output_tokens":12,"input_tokens_details":{"cached_tokens":7}}}"#,
            false
        ),
        expected
    );
    assert_eq!(
        extract_token_usage(
            br#"{"usage":{"input_tokens":29,"output_tokens":12,"cache_read_input_tokens":7,"cache_creation_input_tokens":5}}"#,
            false
        ),
        expected
    );
    let cases = [
        concat!(
            "data: {\"usage\":null}\n\n",
            "data: {\"usage\":{\"prompt_tokens\":41,\"completion_tokens\":12,\"prompt_tokens_details\":{\"cached_tokens\":7}}}\n\n",
            "data: [DONE]\n\n"
        ),
        concat!(
            "event: response.completed\r",
            "data: {\"response\":{\r",
            "data: \"usage\":{\"input_tokens\":41,\"output_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":7}}}}\r\r"
        ),
    ];
    for sse in cases {
        assert_eq!(extract_token_usage(sse.as_bytes(), true), expected);
    }
    assert_eq!(
        extract_token_usage(b"data: malformed\n\ndata: [DONE]\n\n", true),
        TokenUsage::default()
    );
}
