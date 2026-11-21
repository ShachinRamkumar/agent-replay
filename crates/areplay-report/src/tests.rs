use std::collections::BTreeSet;

use crate::{
    build_otlp_trace_json, demo_trajectories, export_otlp_json_string, render_diff_html,
    render_run_html,
};
use areplay_types::{SseChunk, TrajectoryBundle};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn resource(payload: &Value) -> &Value {
    &payload["resourceSpans"][0]
}

fn spans(payload: &Value) -> &[Value] {
    resource(payload)["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap()
}

fn attribute<'a>(container: &'a Value, key: &str) -> &'a Value {
    &container["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|value| value["key"] == key)
        .unwrap()["value"]
}

#[test]
fn otlp_encodes_resource_identifiers_timing_and_status() {
    let demo = demo_trajectories();
    let bundle = &demo.baseline;
    let payload = build_otlp_trace_json(bundle);
    assert_eq!(
        attribute(&resource(&payload)["resource"], "service.name"),
        &json!({"stringValue":"agent-replay"})
    );
    assert_eq!(
        attribute(&resource(&payload)["resource"], "agent_replay.run_id"),
        &json!({"stringValue":bundle.run.run_id})
    );
    assert_eq!(
        attribute(
            &resource(&payload)["resource"],
            "agent_replay.schema_version"
        ),
        &json!({"intValue":"1"})
    );
    let spans = spans(&payload);
    let root = &spans[0];
    assert_eq!(spans.len(), bundle.steps.len() + 1);
    assert_eq!(root["name"], "agent_replay.run");
    assert!(root.get("parentSpanId").is_none());
    assert_eq!(
        root["traceId"],
        hex::encode(&Sha256::digest(&bundle.run.run_id)[..16])
    );
    assert_eq!(
        root["status"],
        json!({"code":2,"message":"Process exited with code 1"})
    );
    assert_eq!(
        root["startTimeUnixNano"],
        (bundle.run.created_at_ms * 1_000_000).to_string()
    );
    assert_eq!(
        root["endTimeUnixNano"],
        (bundle.run.finished_at_ms.unwrap() * 1_000_000).to_string()
    );

    let mut span_ids = BTreeSet::new();
    for span in spans {
        let trace_id = span["traceId"].as_str().unwrap();
        let span_id = span["spanId"].as_str().unwrap();
        assert_eq!(hex::decode(trace_id).unwrap().len(), 16);
        assert_eq!(hex::decode(span_id).unwrap().len(), 8);
        assert!(span_ids.insert(span_id));
        assert_eq!(span["traceId"], root["traceId"]);
    }
    for (span, step) in spans[1..].iter().zip(&bundle.steps) {
        let start_ns = step.started_at_ms as u64 * 1_000_000;
        let end_ns = start_ns + step.duration_ms * 1_000_000;
        assert_eq!(span["parentSpanId"], root["spanId"]);
        assert_eq!(span["startTimeUnixNano"], start_ns.to_string());
        assert_eq!(span["endTimeUnixNano"], end_ns.to_string());
        assert_eq!(
            attribute(span, "agent_replay.step.index")["intValue"],
            step.step_index.to_string()
        );
    }
    assert_eq!(
        attribute(&spans[1], "agent_replay.step.kind")["stringValue"],
        "llm_call"
    );
    assert_eq!(
        attribute(&spans[1], "gen_ai.system")["stringValue"],
        "openai"
    );
    assert_eq!(
        attribute(&spans[1], "gen_ai.request.model")["stringValue"],
        "gpt-4.1"
    );
    assert_eq!(
        attribute(&spans[1], "gen_ai.usage.input_tokens")["intValue"],
        "2800"
    );
    assert_eq!(
        attribute(&spans[1], "gen_ai.usage.output_tokens")["intValue"],
        "465"
    );
    assert_eq!(
        attribute(&spans[1], "gen_ai.usage.cached_input_tokens")["intValue"],
        "640"
    );
    assert_eq!(
        attribute(&spans[1], "agent_replay.request_fingerprint")["stringValue"],
        bundle.exchanges[0].request_fingerprint
    );
    assert_eq!(
        attribute(&spans[2], "agent_replay.snapshot.post_id")["stringValue"],
        bundle.snapshots[1].snapshot_id
    );
    assert_eq!(
        attribute(&spans[2], "agent_replay.snapshot.root_hash")["stringValue"],
        bundle.snapshots[1].root_hash
    );
    assert_eq!(
        attribute(&spans[3], "http.response.status_code")["intValue"],
        "429"
    );
    assert_eq!(spans[1]["status"], json!({"code":1}));
    assert_eq!(
        spans[3]["status"],
        json!({"code":2,"message":"HTTP 429 Too Many Requests"})
    );

    let exported = export_otlp_json_string(bundle).unwrap();
    assert!(exported.starts_with("{\n  \"resourceSpans\":"));
    assert_eq!(serde_json::from_str::<Value>(&exported).unwrap(), payload);
}

#[test]
fn otlp_handles_faults_unfinished_runs_and_reordered_steps() {
    let mut fork = demo_trajectories().forked;
    let trace = build_otlp_trace_json(&fork);
    let fork_spans = spans(&trace);
    assert_eq!(fork_spans[0]["status"], json!({"code":1}));
    assert_eq!(
        attribute(&fork_spans[3], "agent_replay.fault.injected")["boolValue"],
        true
    );
    assert_eq!(
        attribute(&fork_spans[3], "agent_replay.fault.spec")["stringValue"],
        "http:429@step3"
    );
    assert_eq!(fork_spans[3]["status"]["code"], 2);

    fork.run.exit_code = None;
    fork.run.finished_at_ms = None;
    fork.steps[2].is_error = false;
    fork.steps[2].error_message = None;
    let last = fork.steps.last().unwrap();
    let last_end = (last.started_at_ms as u64 + last.duration_ms) * 1_000_000;
    fork.steps.reverse();
    let reordered = build_otlp_trace_json(&fork);
    let reordered = spans(&reordered);
    assert_eq!(reordered[0]["status"], json!({"code":0}));
    assert_eq!(reordered[0]["endTimeUnixNano"], last_end.to_string());
    assert_eq!(reordered[2]["spanId"], fork_spans[3]["spanId"]);
    assert_eq!(
        reordered[2]["status"],
        json!({"code":2,"message":"HTTP 429"})
    );
}

const DATA_TAG: &str = "<script id=\"report-data\" type=\"application/json\">";

fn report_data(html: &str) -> Value {
    let (_, tail) = html.split_once(DATA_TAG).unwrap();
    let (json, _) = tail.split_once("</script>").unwrap();
    serde_json::from_str(json).unwrap()
}

fn assert_standalone(html: &str) {
    assert!(html.starts_with("<!doctype html>"));
    assert!(html.trim_end().ends_with("</html>"));
    assert!(html.contains("<style>"));
    assert!(html.contains("theme-toggle"));
    assert!(html.contains("Step inspector"));
    assert!(html.contains("Workspace file diffs"));
    assert_eq!(html.matches("</script>").count(), 2);
    for (_, tail) in html.match_indices('<') {
        if tail.starts_with("<script") || tail.starts_with("<link") {
            let (tag, _) = tail.split_once('>').unwrap();
            assert!(!tag.contains("http://") && !tag.contains("https://"));
            assert!(!tag.contains(" src=") && !tag.contains(" href="));
        }
    }
}

#[test]
fn html_embeds_run_and_synchronized_comparison_data() {
    let demo = demo_trajectories();
    let html = render_run_html(&demo.forked).unwrap();
    assert_standalone(&html);
    for marker in [
        "Timing waterfall",
        "SSE chunk timeline",
        "next step",
        "diff-hunk",
    ] {
        assert!(
            html.to_ascii_lowercase()
                .contains(&marker.to_ascii_lowercase()),
            "{marker}"
        );
    }
    let run = report_data(&html);
    assert_eq!(run["steps"].as_array().unwrap().len(), 4);
    assert_eq!(run["exchanges"]["3"].as_array().unwrap().len(), 1);
    assert_eq!(run["exchanges"]["3"][0]["response_status"], 200);
    assert!(run["exchanges"]["3"][0]["sse_chunks"][0]["offset_ms"].is_u64());

    let html = render_diff_html(&demo.baseline, &demo.forked, &demo.diff).unwrap();
    assert_standalone(&html);
    for marker in [
        "First divergence",
        "Token delta",
        "Latency delta",
        "Baseline → fork exit code",
        "Step comparison",
    ] {
        assert!(html.contains(marker), "{marker}");
    }
    let data = report_data(&html);
    assert_eq!(data["diff"]["first_divergence_step"], 3);
    assert_eq!(data["baseline"]["exit_code"], 1);
    assert_eq!(data["candidate"]["exit_code"], 0);
    assert_eq!(
        data["diff"]["workspace_diffs"][0]["rel_path"],
        "src/billing.rs"
    );
}

#[test]
fn html_escapes_captured_script_delimiters_and_redacts_credentials() {
    let mut demo = demo_trajectories();
    let exchange = &mut demo.baseline.exchanges[0];
    let captured = "</ScRiPt><script src=\"https://example.invalid/a.js\"></script>&";
    exchange
        .request_headers
        .insert("AUTHORIZATION".into(), "Bearer hidden-bearer".into());
    exchange.response_headers.insert(
        "Set-Cookie".into(),
        "session=hidden-session; HttpOnly".into(),
    );
    exchange.request_body = json!({
        "content": captured, "api_key": "hidden-in-json", "notes": "Echoed hidden-bearer"
    })
    .to_string()
    .into_bytes();
    exchange.response_body = json!({
        "message": captured, "log": "Echoed hidden-session", "nested": [{"password":"hidden-in-response"}]
    }).to_string().into_bytes();
    exchange
        .path_and_query
        .push_str("?a=1&access_token=hidden-in-query");
    exchange.upstream_url =
        "https://hidden-user:hidden-password@example.invalid/?a=1&api_key=hidden-in-url".into();

    for html in [
        render_run_html(&demo.baseline).unwrap(),
        render_diff_html(&demo.baseline, &demo.forked, &demo.diff).unwrap(),
    ] {
        assert_standalone(&html);
        assert!(!html.contains(captured));
        assert!(html.contains(r"\u003c/ScRiPt\u003e"));
        assert!(!html.contains("hidden-"));
        let data = report_data(&html);
        let run = data.get("baseline").unwrap_or(&data);
        let exchange = &run["exchanges"]["1"][0];
        assert_eq!(exchange["request_headers"]["AUTHORIZATION"], "[REDACTED]");
        assert_eq!(exchange["response_headers"]["Set-Cookie"], "[REDACTED]");
        let request: Value =
            serde_json::from_str(exchange["request_body"].as_str().unwrap()).unwrap();
        let response: Value =
            serde_json::from_str(exchange["response_body"].as_str().unwrap()).unwrap();
        assert_eq!(request["content"], captured);
        assert_eq!(response["message"], captured);
        assert_eq!(request["api_key"], "[REDACTED]");
        assert_eq!(response["nested"][0]["password"], "[REDACTED]");
    }
}

#[test]
fn html_keeps_sse_timing_when_an_event_spans_capture_chunks() {
    let mut demo = demo_trajectories();
    let exchange = &mut demo.baseline.exchanges[1];
    exchange.sse_chunks = vec![
        SseChunk {
            offset_ms: 13,
            data: b"event: message\r\ndata: {\"access_".to_vec(),
        },
        SseChunk {
            offset_ms: 21,
            data: b"token\":\r\ndata: \"hidden-stream-secret\"}\r\n\r\n".to_vec(),
        },
    ];
    exchange.response_body.clear();
    let html = render_run_html(&demo.baseline).unwrap();
    assert!(!html.contains("hidden-stream-secret"));
    let data = report_data(&html);
    let response = &data["exchanges"]["2"][0];
    assert!(
        response["response_body"]
            .as_str()
            .unwrap()
            .contains("[REDACTED]")
    );
    assert_eq!(
        response["sse_chunks"],
        json!([
            {"offset_ms": 13, "data": null}, {"offset_ms": 21, "data": null},
        ])
    );
}

#[test]
fn demo_is_deterministic_and_reconciles_steps_tokens_and_workspaces() {
    let demo = demo_trajectories();
    let fresh = demo_trajectories();
    assert_eq!(demo.baseline, fresh.baseline);
    assert_eq!(demo.forked, fresh.forked);
    assert_eq!(demo.diff, fresh.diff);
    assert_eq!(demo.baseline.steps.len(), 6);
    assert_eq!(demo.forked.steps.len(), 4);
    assert_eq!(
        demo.forked.run.parent_run_id.as_ref(),
        Some(&demo.baseline.run.run_id)
    );
    assert_eq!(
        demo.forked.run.forked_from_step,
        demo.diff.first_divergence_step
    );
    assert_eq!(
        demo.forked.run.model_override.as_deref(),
        Some("claude-sonnet-4")
    );
    assert_eq!(demo.baseline.steps[..2], demo.forked.steps[..2]);
    assert_eq!(demo.baseline.exchanges[..2], demo.forked.exchanges[..2]);
    let first_mismatch = demo
        .baseline
        .steps
        .iter()
        .zip(&demo.forked.steps)
        .find(|(base, fork)| base != fork)
        .map(|(base, _)| base.step_index);
    assert_eq!(first_mismatch, Some(3));
    assert_eq!(demo.diff.first_divergence_step, first_mismatch);
    assert_eq!(
        demo.diff
            .step_diffs
            .iter()
            .find(|step| step.diverged)
            .unwrap()
            .step_index,
        3
    );
    assert_eq!(
        demo.forked.steps[2].injected_fault.as_deref(),
        Some("http:429@step3")
    );

    let total =
        |run: &TrajectoryBundle| run.steps.iter().map(|step| step.usage.total()).sum::<u64>();
    assert_eq!(demo.diff.baseline_total_tokens, total(&demo.baseline));
    assert_eq!(demo.diff.candidate_total_tokens, total(&demo.forked));
    assert_eq!(
        demo.diff.token_delta,
        total(&demo.forked) as i64 - total(&demo.baseline) as i64
    );
    let savings = (-demo.diff.token_delta) as f64 / demo.diff.baseline_total_tokens as f64;
    assert!((0.35..=0.40).contains(&savings));

    for run in [&demo.baseline, &demo.forked] {
        for exchange in &run.exchanges {
            for headers in [&exchange.request_headers, &exchange.response_headers] {
                for (key, value) in headers {
                    if matches!(
                        key.as_str(),
                        "authorization"
                            | "proxy-authorization"
                            | "x-api-key"
                            | "cookie"
                            | "set-cookie"
                    ) {
                        assert_eq!(value, "[REDACTED]");
                    }
                }
            }
            if exchange.is_sse {
                let reassembled: Vec<_> = exchange
                    .sse_chunks
                    .iter()
                    .flat_map(|chunk| chunk.data.iter().copied())
                    .collect();
                assert_eq!(reassembled, exchange.response_body);
                assert!(
                    exchange
                        .sse_chunks
                        .iter()
                        .map(|chunk| chunk.offset_ms)
                        .is_sorted()
                );
                assert!(exchange.sse_chunks.last().unwrap().offset_ms <= exchange.duration_ms);
            }
        }

        for (snapshot, after) in [
            (run.snapshots.first().unwrap(), false),
            (run.snapshots.last().unwrap(), true),
        ] {
            for file in &run.final_workspace_diffs {
                let matching = snapshot
                    .entries
                    .iter()
                    .find(|entry| entry.rel_path == file.rel_path)
                    .unwrap();
                let hash = if after {
                    file.after_sha256.as_ref()
                } else {
                    file.before_sha256.as_ref()
                };
                assert_eq!(hash, Some(&matching.sha256));
                assert!(file.unified_diff.as_ref().unwrap().contains("@@"));
            }
        }
    }
    assert_eq!(demo.diff.workspace_diffs.len(), 2);
}
