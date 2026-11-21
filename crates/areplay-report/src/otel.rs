//! OTLP/HTTP JSON export for captured runs.

use std::collections::HashMap;

use anyhow::Result;
use areplay_types::{Step, StepKind, TrajectoryBundle};
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{run_bounds_ms, step_end_ms, step_failed, step_kind};

/// Build an OTLP ExportTraceServiceRequest with a root span and one child per step.
pub fn build_otlp_trace_json(bundle: &TrajectoryBundle) -> Value {
    let run = &bundle.run;
    let trace_id = id_hex(&Sha256::digest(&run.run_id)[..16]);
    let root_id = span_id(&run.run_id, b"run");
    let (start, end) = run_bounds_ms(bundle);
    let root_status = match run.exit_code {
        Some(0) => json!({ "code": 1 }),
        Some(code) => json!({ "code": 2, "message": format!("Process exited with code {code}") }),
        None => json!({ "code": 0 }),
    };

    let snapshots: HashMap<_, _> = bundle
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id.as_str(), snapshot.root_hash.as_str()))
        .collect();
    let mut spans = Vec::with_capacity(bundle.steps.len() + 1);
    spans.push(json!({
        "traceId": trace_id,
        "spanId": root_id,
        "name": "agent_replay.run",
        "kind": 1,
        "startTimeUnixNano": unix_nanos(start),
        "endTimeUnixNano": unix_nanos(end),
        "status": root_status,
    }));

    let mut occurrences = HashMap::new();
    for step in &bundle.steps {
        let occurrence = occurrences.entry(step.step_index).or_insert(0_u64);
        let step_key = format!("step:{}:{occurrence}", step.step_index);
        *occurrence += 1;
        let root_hash = step
            .post_snapshot_id
            .as_deref()
            .and_then(|id| snapshots.get(id).copied());
        let kind = match step.kind {
            StepKind::LlmCall | StepKind::ToolHttpCall => 3,
            _ => 1,
        };
        spans.push(json!({
            "traceId": trace_id,
            "spanId": span_id(&run.run_id, step_key.as_bytes()),
            "parentSpanId": root_id,
            "name": if step.label.is_empty() { step_kind(step.kind) } else { &step.label },
            "kind": kind,
            "startTimeUnixNano": unix_nanos(step.started_at_ms.into()),
            "endTimeUnixNano": unix_nanos(step_end_ms(step)),
            "attributes": step_attributes(step, root_hash),
            "status": step_status(step),
        }));
    }

    json!({
        "resourceSpans": [{
            "resource": { "attributes": [
                string_attribute("service.name", "agent-replay"),
                string_attribute("agent_replay.run_id", &run.run_id),
                int_attribute("agent_replay.schema_version", run.schema_version.into()),
            ] },
            "scopeSpans": [{
                "scope": { "name": "agent-replay", "version": env!("CARGO_PKG_VERSION") },
                "spans": spans,
            }],
        }],
    })
}

/// Serialize the OTLP request as indented JSON.
pub fn export_otlp_json_string(bundle: &TrajectoryBundle) -> Result<String> {
    Ok(serde_json::to_string_pretty(&build_otlp_trace_json(
        bundle,
    ))?)
}

/// POST the OTLP request to the supplied traces URL and return its HTTP status.
pub async fn send_otlp_http(
    bundle: &TrajectoryBundle,
    endpoint_url: &str,
    headers: &[(String, String)],
) -> Result<u16> {
    let mut request_headers = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes())?;
        let mut value = HeaderValue::from_str(value)?;
        value.set_sensitive(true);
        request_headers.append(name, value);
    }
    request_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post(endpoint_url)
        .headers(request_headers)
        .json(&build_otlp_trace_json(bundle))
        .send()
        .await?;
    Ok(response.status().as_u16())
}

fn step_attributes(step: &Step, root_hash: Option<&str>) -> Vec<Value> {
    let mut attributes = vec![
        int_attribute("agent_replay.step.index", step.step_index.into()),
        string_attribute("agent_replay.step.kind", step_kind(step.kind)),
        json!({
            "key": "agent_replay.fault.injected",
            "value": { "boolValue": step.injected_fault.is_some() || step.kind == StepKind::FaultInjected },
        }),
    ];
    for (key, value) in [
        ("gen_ai.system", step.provider.as_deref()),
        ("gen_ai.request.model", step.model.as_deref()),
        ("agent_replay.fault.spec", step.injected_fault.as_deref()),
        (
            "agent_replay.request_fingerprint",
            step.request_fingerprint.as_deref(),
        ),
        (
            "agent_replay.snapshot.post_id",
            step.post_snapshot_id.as_deref(),
        ),
        ("agent_replay.snapshot.root_hash", root_hash),
    ] {
        if let Some(value) = value {
            attributes.push(string_attribute(key, value));
        }
    }
    if let Some(status) = step.status_code {
        attributes.push(int_attribute("http.response.status_code", status.into()));
    }
    if step.kind == StepKind::LlmCall || step.model.is_some() || step.usage != Default::default() {
        attributes.extend([
            int_attribute("gen_ai.usage.input_tokens", step.usage.input_tokens),
            int_attribute("gen_ai.usage.output_tokens", step.usage.output_tokens),
            int_attribute(
                "gen_ai.usage.cached_input_tokens",
                step.usage.cached_input_tokens,
            ),
        ]);
    }
    attributes
}

fn step_status(step: &Step) -> Value {
    if !step_failed(step) {
        return json!({ "code": 1 });
    }
    let message = step.error_message.clone().unwrap_or_else(|| {
        step.status_code
            .filter(|&status| status >= 400)
            .map_or_else(
                || "Step failed".to_owned(),
                |status| format!("HTTP {status}"),
            )
    });
    json!({ "code": 2, "message": message })
}

fn span_id(run_id: &str, key: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update((run_id.len() as u64).to_be_bytes());
    hash.update(run_id);
    hash.update(key);
    id_hex(&hash.finalize()[..8])
}

fn id_hex(bytes: &[u8]) -> String {
    if bytes.iter().all(|&byte| byte == 0) {
        format!("{:0width$x}", 1, width = bytes.len() * 2)
    } else {
        hex::encode(bytes)
    }
}

fn unix_nanos(ms: i128) -> String {
    (ms * 1_000_000).clamp(0, i128::from(u64::MAX)).to_string()
}

fn string_attribute(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

fn int_attribute(key: &str, value: u64) -> Value {
    let value = value.min(i64::MAX as u64).to_string();
    json!({ "key": key, "value": { "intValue": value } })
}
