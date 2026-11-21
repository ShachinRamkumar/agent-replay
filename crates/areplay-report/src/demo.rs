//! A deterministic checkout bug and its counterfactual replay.

use std::collections::BTreeMap;

use areplay_types::{
    BUNDLE_SCHEMA_VERSION, DiffReport, FileChangeKind, FileDiff, FileSnapshotEntry, HttpExchange,
    RunMetadata, SseChunk, Step, StepDiff, StepKind, TokenUsage, TrajectoryBundle,
    WorkspaceSnapshot,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const START_MS: i64 = 1_754_321_000_000;
const BASELINE_ID: &str = "checkout-rounding-baseline";
const FORK_ID: &str = "checkout-rounding-fork";
const OPENAI_MODEL: &str = "gpt-4.1";
const ANTHROPIC_MODEL: &str = "claude-sonnet-4";
const BILLING_PATH: &str = "src/billing.rs";
const TEST_PATH: &str = "tests/billing_test.rs";

const BILLING_BEFORE: &str = r#"pub fn line_total(unit_price: f64, quantity: u32) -> i64 {
    let unit_cents = (unit_price * 100.0) as i64;
    unit_cents * i64::from(quantity)
}
"#;
const BILLING_PATCH: &str = r#"pub fn line_total(unit_price: f64, quantity: u32) -> i64 {
    (unit_price * f64::from(quantity) * 100.0).round() as i64
}
"#;
const BILLING_BASELINE: &str = r#"pub fn line_total(unit_price: f64, quantity: u32) -> i64 {
    (unit_price * f64::from(quantity) * 100.0).ceil() as i64
}
"#;
const BILLING_FORK: &str = r#"pub fn line_total(unit_price: f64, quantity: u32) -> i64 {
    let unit_cents = (unit_price * 100.0).round() as i64;
    unit_cents * i64::from(quantity)
}
"#;
const TEST_BEFORE: &str = r#"use checkout::billing::line_total;

#[test]
fn totals_whole_cent_prices() {
    assert_eq!(line_total(19.99, 2), 3_998);
}
"#;
const ROUNDING_TEST: &str = r#"
#[test]
fn rounds_unit_price_before_multiplying() {
    assert_eq!(line_total(0.335, 3), 102);
}
"#;
const BOUNDARY_TEST: &str = r#"
#[test]
fn rounds_below_half_cent_down() {
    assert_eq!(line_total(0.334, 3), 99);
}
"#;

/// Two recordings of the same task and their computed comparison.
pub struct DemoPair {
    pub baseline: TrajectoryBundle,
    pub forked: TrajectoryBundle,
    pub diff: DiffReport,
}

/// Build a credential-free replay of a checkout rounding fix.
pub fn demo_trajectories() -> DemoPair {
    let mut plan = step(
        1,
        StepKind::LlmCall,
        180,
        1_450,
        "Locate the checkout rounding bug",
    );
    let mut patch = step(
        2,
        StepKind::LlmCall,
        1_710,
        2_200,
        "Patch line-total rounding",
    );
    let mut check = step(
        3,
        StepKind::ToolHttpCall,
        4_010,
        190,
        "Check the payments contract",
    );
    let mut retry = step(
        4,
        StepKind::LlmCall,
        4_250,
        8_100,
        "Retry with the full repository context",
    );
    let mut failed = step(
        5,
        StepKind::ShellCommand,
        12_460,
        2_060,
        "Run cargo test --test billing_test",
    );
    let mut capture = step(
        6,
        StepKind::WorkspaceSnapshot,
        14_580,
        70,
        "Capture the failing workspace",
    );

    let mut recover = step(
        3,
        StepKind::LlmCall,
        4_010,
        3_430,
        "Honor Retry-After and narrow the patch",
    );
    let passed = step(
        4,
        StepKind::ShellCommand,
        7_520,
        1_120,
        "Run cargo test --test billing_test",
    );

    let plan_exchange = openai(
        &mut plan,
        "Checkout invoices are off by one cent after per-item discounts. Inspect src/billing.rs and propose a fix.",
        "line_total casts a floating-point price to integer cents before multiplying. Inspect the payments contract to confirm the rounding boundary.",
        usage(2_800, 465, 640),
        false,
    );
    let patch_exchange = openai(
        &mut patch,
        "Apply a minimal fix to the supplied billing function and run the payments contract check.",
        "Round the extended line price to the nearest cent. I will verify that boundary against the payments contract.",
        usage(4_400, 700, 1_280),
        true,
    );
    let limited = contract_check(&mut check);
    let retry_exchange = openai(
        &mut retry,
        "The contract API returned 429. The entire test log and repository context are attached. Revise the patch without waiting for the contract.",
        "Round the line total upward to prevent accidental undercharging. Add a regression assertion for a discounted unit price of 0.335.",
        usage(9_200, 1_400, 0),
        true,
    );
    failed.is_error = true;
    failed.error_message =
        Some("rounds_unit_price_before_multiplying: expected 102¢, got 101¢".into());

    recover.injected_fault = Some("http:429@step3".into());
    recover.status_code = Some(429);
    recover.is_error = true;
    recover.error_message =
        Some("HTTP 429 Too Many Requests. Recovered after Retry-After: 1.".into());
    let recovered = exchange(
        recover.step_index,
        "/v1/contracts/checkout-rounding",
        "https://payments-check.example",
        json!({"fixture": "discounted-line-item"}),
        200,
        185,
        json!({"currency": "USD", "rounding_mode": "half_up", "round_at": "unit_price", "minor_unit": 2}),
    );
    let recovery_exchange = anthropic(&mut recover);

    let baseline_tests = format!("{TEST_BEFORE}{ROUNDING_TEST}");
    let fork_tests = format!("{baseline_tests}{BOUNDARY_TEST}");
    let initial = snapshot("checkout-start", 0, BILLING_BEFORE, TEST_BEFORE);
    let provisional = snapshot("checkout-patch", 3_910, BILLING_PATCH, TEST_BEFORE);
    let baseline_final = snapshot(
        "checkout-baseline-final",
        14_650,
        BILLING_BASELINE,
        &baseline_tests,
    );
    let fork_final = snapshot("checkout-fork-final", 7_440, BILLING_FORK, &fork_tests);
    patch.pre_snapshot_id = Some(initial.snapshot_id.clone());
    patch.post_snapshot_id = Some(provisional.snapshot_id.clone());
    retry.pre_snapshot_id = Some(provisional.snapshot_id.clone());
    capture.post_snapshot_id = Some(baseline_final.snapshot_id.clone());
    recover.pre_snapshot_id = Some(provisional.snapshot_id.clone());
    recover.post_snapshot_id = Some(fork_final.snapshot_id.clone());

    let baseline = TrajectoryBundle {
        run: run(BASELINE_ID, 14_700, 1),
        steps: vec![plan.clone(), patch.clone(), check, retry, failed, capture],
        exchanges: vec![
            plan_exchange.clone(),
            patch_exchange.clone(),
            limited.clone(),
            retry_exchange,
        ],
        snapshots: vec![initial.clone(), provisional.clone(), baseline_final],
        final_workspace_diffs: file_diffs(
            BILLING_BEFORE,
            TEST_BEFORE,
            BILLING_BASELINE,
            &baseline_tests,
        ),
    };
    let forked = TrajectoryBundle {
        run: RunMetadata {
            parent_run_id: Some(BASELINE_ID.into()),
            forked_from_step: Some(3),
            model_override: Some(ANTHROPIC_MODEL.into()),
            ..run(FORK_ID, 8_690, 0)
        },
        steps: vec![plan, patch, recover, passed],
        exchanges: vec![
            plan_exchange,
            patch_exchange,
            limited,
            recovered,
            recovery_exchange,
        ],
        snapshots: vec![initial, provisional, fork_final],
        final_workspace_diffs: file_diffs(BILLING_BEFORE, TEST_BEFORE, BILLING_FORK, &fork_tests),
    };
    let diff = compare(
        &baseline,
        &forked,
        file_diffs(BILLING_BASELINE, &baseline_tests, BILLING_FORK, &fork_tests),
    );
    DemoPair {
        baseline,
        forked,
        diff,
    }
}

fn run(id: &str, duration_ms: i64, exit_code: i32) -> RunMetadata {
    RunMetadata {
        run_id: id.into(),
        schema_version: BUNDLE_SCHEMA_VERSION,
        created_at_ms: START_MS,
        finished_at_ms: Some(START_MS + duration_ms),
        command: vec![
            "checkout-agent".into(),
            "fix checkout rounding after discounts".into(),
        ],
        workspace_root: "/workspace/checkout".into(),
        exit_code: Some(exit_code),
        parent_run_id: None,
        forked_from_step: None,
        model_override: None,
        notes: None,
        env_pins: BTreeMap::new(),
    }
}

fn step(index: u32, kind: StepKind, offset_ms: i64, duration_ms: u64, label: &str) -> Step {
    Step {
        step_index: index,
        kind,
        started_at_ms: START_MS + offset_ms,
        duration_ms,
        label: label.into(),
        provider: None,
        model: None,
        status_code: None,
        is_error: false,
        error_message: None,
        usage: TokenUsage::default(),
        pre_snapshot_id: None,
        post_snapshot_id: None,
        injected_fault: None,
        request_fingerprint: None,
    }
}

fn usage(input_tokens: u64, output_tokens: u64, cached_input_tokens: u64) -> TokenUsage {
    TokenUsage {
        input_tokens,
        output_tokens,
        cached_input_tokens,
    }
}

fn openai(
    step: &mut Step,
    prompt: &str,
    reply: &str,
    tokens: TokenUsage,
    streaming: bool,
) -> HttpExchange {
    let accounting = json!({
        "prompt_tokens": tokens.input_tokens,
        "completion_tokens": tokens.output_tokens,
        "total_tokens": tokens.total(),
        "prompt_tokens_details": {"cached_tokens": tokens.cached_input_tokens},
    });
    let mut response = exchange(
        step.step_index,
        "/v1/chat/completions",
        "https://api.openai.com",
        json!({
            "model": OPENAI_MODEL, "stream": streaming,
            "messages": [{"role": "user", "content": prompt}],
        }),
        200,
        step.duration_ms,
        json!({
            "id": format!("chatcmpl-demo-{}", step.step_index),
            "object": "chat.completion", "model": OPENAI_MODEL,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": reply}, "finish_reason": "stop"}],
            "usage": accounting,
        }),
    );
    response
        .request_headers
        .insert("authorization".into(), "[REDACTED]".into());
    if streaming {
        let usage_offset = step.duration_ms - 30;
        let id = format!("chatcmpl-demo-{}", step.step_index);
        let chunk = |choices: Value, usage: Value| {
            format!(
                "data: {}\n\n",
                json!({
                    "id": id, "object": "chat.completion.chunk", "model": OPENAI_MODEL,
                    "choices": choices, "usage": usage,
                })
            )
        };
        let mut request: Value =
            serde_json::from_slice(&response.request_body).expect("valid demo request");
        request["stream_options"] = json!({"include_usage": true});
        response.request_body = request.to_string().into_bytes();
        response.request_fingerprint =
            request_fingerprint(&response.path_and_query, &response.request_body);
        stream(
            &mut response,
            [
                (
                    205,
                    chunk(
                        json!([{"index": 0, "delta": {"role": "assistant"}, "finish_reason": null}]),
                        Value::Null,
                    ),
                ),
                (
                    480,
                    chunk(
                        json!([{"index": 0, "delta": {"content": reply}, "finish_reason": null}]),
                        Value::Null,
                    ),
                ),
                (
                    usage_offset - 10,
                    chunk(
                        json!([{"index": 0, "delta": {}, "finish_reason": "stop"}]),
                        Value::Null,
                    ),
                ),
                (usage_offset, chunk(json!([]), accounting)),
                (step.duration_ms - 15, "data: [DONE]\n\n".into()),
            ],
        );
    }
    step.provider = Some("openai".into());
    step.model = Some(OPENAI_MODEL.into());
    step.status_code = Some(200);
    step.usage = tokens;
    step.request_fingerprint = Some(response.request_fingerprint.clone());
    response
}

fn contract_check(step: &mut Step) -> HttpExchange {
    let mut response = exchange(
        step.step_index,
        "/v1/contracts/checkout-rounding",
        "https://payments-check.example",
        json!({"fixture": "discounted-line-item"}),
        429,
        step.duration_ms,
        json!({"error": {"code": "rate_limit_exceeded", "message": "Contract check quota exceeded. Try again in one second."}}),
    );
    response
        .response_headers
        .insert("retry-after".into(), "1".into());
    step.status_code = Some(429);
    step.is_error = true;
    step.error_message = Some("HTTP 429 Too Many Requests".into());
    step.request_fingerprint = Some(response.request_fingerprint.clone());
    response
}

fn anthropic(step: &mut Step) -> HttpExchange {
    let tokens = usage(3_170, 413, 1_024);
    let mut response = exchange(
        step.step_index,
        "/v1/messages",
        "https://api.anthropic.com",
        json!({
            "model": ANTHROPIC_MODEL, "max_tokens": 1024, "stream": true,
            "messages": [{"role": "user", "content": "After waiting for Retry-After, the contract check returned round_at=unit_price. Keep the existing function and cover both sides of the half-cent boundary."}],
        }),
        200,
        1_710,
        Value::Null,
    );
    response.request_headers.extend([
        ("anthropic-version".into(), "2023-06-01".into()),
        ("x-api-key".into(), "[REDACTED]".into()),
    ]);
    let event = |name: &str, mut data: Value| {
        data["type"] = json!(name);
        format!("event: {name}\ndata: {data}\n\n")
    };
    stream(
        &mut response,
        [
            (
                165,
                event(
                    "message_start",
                    json!({
                        "message": {
                            "id": "msg_checkout_fork", "type": "message", "role": "assistant",
                            "model": ANTHROPIC_MODEL, "content": [], "stop_reason": null, "stop_sequence": null,
                            "usage": {"input_tokens": tokens.input_tokens - tokens.cached_input_tokens,
                                "cache_read_input_tokens": tokens.cached_input_tokens, "output_tokens": 0},
                        }
                    }),
                ),
            ),
            (
                190,
                event(
                    "content_block_start",
                    json!({"index": 0, "content_block": {"type": "text", "text": ""}}),
                ),
            ),
            (
                430,
                event(
                    "content_block_delta",
                    json!({
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "Round each unit price before multiplying. Add fixtures at 0.334 and 0.335 to catch rounding in either direction."},
                    }),
                ),
            ),
            (1_640, event("content_block_stop", json!({"index": 0}))),
            (
                1_665,
                event(
                    "message_delta",
                    json!({
                        "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                        "usage": {"output_tokens": tokens.output_tokens},
                    }),
                ),
            ),
            (1_680, event("message_stop", json!({}))),
        ],
    );
    step.provider = Some("anthropic".into());
    step.model = Some(ANTHROPIC_MODEL.into());
    step.usage = tokens;
    step.request_fingerprint = Some(response.request_fingerprint.clone());
    response
}

fn exchange(
    step_index: u32,
    path: &str,
    origin: &str,
    request: Value,
    response_status: u16,
    duration_ms: u64,
    response: Value,
) -> HttpExchange {
    let request_body = request.to_string().into_bytes();
    let headers = BTreeMap::from([("content-type".into(), "application/json".into())]);
    HttpExchange {
        step_index,
        method: "POST".into(),
        path_and_query: path.into(),
        upstream_url: format!("{origin}{path}"),
        request_headers: headers.clone(),
        request_fingerprint: request_fingerprint(path, &request_body),
        request_body,
        response_status,
        response_headers: headers,
        response_body: response.to_string().into_bytes(),
        is_sse: false,
        sse_chunks: Vec::new(),
        duration_ms,
    }
}

fn stream(exchange: &mut HttpExchange, chunks: impl IntoIterator<Item = (u64, String)>) {
    exchange.is_sse = true;
    exchange
        .response_headers
        .insert("content-type".into(), "text/event-stream".into());
    exchange.sse_chunks = chunks
        .into_iter()
        .map(|(offset_ms, data)| SseChunk {
            offset_ms,
            data: data.into_bytes(),
        })
        .collect();
    exchange.response_body = exchange
        .sse_chunks
        .iter()
        .flat_map(|chunk| chunk.data.iter().copied())
        .collect();
}

fn snapshot(id: &str, offset_ms: i64, billing: &str, tests: &str) -> WorkspaceSnapshot {
    let entries: Vec<_> = [(BILLING_PATH, billing), (TEST_PATH, tests)]
        .into_iter()
        .map(|(path, text)| FileSnapshotEntry {
            rel_path: path.into(),
            sha256: hash(text.as_bytes()),
            size_bytes: text.len() as u64,
            unix_mode: 0o644,
        })
        .collect();
    let mut root = Sha256::new();
    for entry in &entries {
        root.update((entry.rel_path.len() as u64).to_le_bytes());
        root.update(entry.rel_path.as_bytes());
        root.update(entry.sha256.as_bytes());
        root.update(entry.unix_mode.to_le_bytes());
    }
    WorkspaceSnapshot {
        snapshot_id: id.into(),
        created_at_ms: START_MS + offset_ms,
        root_hash: hex::encode(root.finalize()),
        file_count: entries.len(),
        total_bytes: entries.iter().map(|entry| entry.size_bytes).sum(),
        entries,
    }
}

fn request_fingerprint(path: &str, body: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"POST\n");
    hash.update(path);
    hash.update(b"\n");
    hash.update(body);
    hex::encode(hash.finalize())
}

fn hash(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn file_diffs(
    before_billing: &str,
    before_tests: &str,
    after_billing: &str,
    after_tests: &str,
) -> Vec<FileDiff> {
    [
        (BILLING_PATH, before_billing, after_billing),
        (TEST_PATH, before_tests, after_tests),
    ]
    .into_iter()
    .filter(|(_, before, after)| before != after)
    .map(|(path, before, after)| FileDiff {
        rel_path: path.into(),
        kind: FileChangeKind::Modified,
        before_sha256: Some(hash(before.as_bytes())),
        after_sha256: Some(hash(after.as_bytes())),
        unified_diff: Some(unified_demo_diff(path, before, after)),
        is_binary: false,
    })
    .collect()
}

fn unified_demo_diff(path: &str, before: &str, after: &str) -> String {
    let before: Vec<_> = before.lines().collect();
    let after: Vec<_> = after.lines().collect();
    let common = before
        .iter()
        .zip(&after)
        .take_while(|(a, b)| a == b)
        .count();
    let tail = before[common..]
        .iter()
        .rev()
        .zip(after[common..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let (old_end, new_end) = (before.len() - tail, after.len() - tail);
    let start = common.saturating_sub(3);
    let context_end = tail.min(3);
    let mut diff = format!(
        "--- a/{path}\n+++ b/{path}\n@@ -{},{} +{},{} @@\n",
        start + 1,
        old_end + context_end - start,
        start + 1,
        new_end + context_end - start,
    );
    for (symbol, lines) in [
        (' ', &before[start..common]),
        ('-', &before[common..old_end]),
        ('+', &after[common..new_end]),
        (' ', &before[old_end..old_end + context_end]),
    ] {
        for line in lines {
            diff.push(symbol);
            diff.push_str(line);
            diff.push('\n');
        }
    }
    diff
}

fn compare(
    baseline: &TrajectoryBundle,
    candidate: &TrajectoryBundle,
    workspace_diffs: Vec<FileDiff>,
) -> DiffReport {
    let mut steps_by_index = BTreeMap::<u32, (Option<&Step>, Option<&Step>)>::new();
    for step in &baseline.steps {
        steps_by_index.entry(step.step_index).or_default().0 = Some(step);
    }
    for step in &candidate.steps {
        steps_by_index.entry(step.step_index).or_default().1 = Some(step);
    }
    let step_diffs: Vec<_> = steps_by_index.into_iter().map(|(step_index, (base, fork))| {
        let divergence_reason = match (base, fork) {
            (Some(a), Some(b)) if a == b => None,
            (Some(_), Some(b)) => Some(b.injected_fault.as_ref().map_or_else(
                || "Step behavior changed".into(),
                |fault| format!("Injected {fault}. The fork waited and fetched the contract before patching."),
            )),
            (Some(_), None) => Some("Step only in baseline".into()),
            _ => Some("Step only in fork".into()),
        };
        StepDiff {
            step_index,
            diverged: divergence_reason.is_some(),
            divergence_reason,
            baseline_label: base.map(|step| step.label.clone()),
            candidate_label: fork.map(|step| step.label.clone()),
            baseline_status: base.and_then(|step| step.status_code),
            candidate_status: fork.and_then(|step| step.status_code),
            baseline_model: base.and_then(|step| step.model.clone()),
            candidate_model: fork.and_then(|step| step.model.clone()),
            baseline_duration_ms: base.map(|step| step.duration_ms),
            candidate_duration_ms: fork.map(|step| step.duration_ms),
            baseline_tokens: base.map_or(0, |step| step.usage.total()),
            candidate_tokens: fork.map_or(0, |step| step.usage.total()),
        }
    }).collect();
    let baseline_total_tokens = step_diffs
        .iter()
        .map(|step| step.baseline_tokens)
        .sum::<u64>();
    let candidate_total_tokens = step_diffs
        .iter()
        .map(|step| step.candidate_tokens)
        .sum::<u64>();
    let duration = |bundle: &TrajectoryBundle| {
        bundle
            .steps
            .iter()
            .map(|step| step.duration_ms)
            .sum::<u64>()
    };
    let baseline_duration_ms = duration(baseline);
    let candidate_duration_ms = duration(candidate);
    DiffReport {
        baseline_run_id: baseline.run.run_id.clone(),
        candidate_run_id: candidate.run.run_id.clone(),
        first_divergence_step: step_diffs
            .iter()
            .find(|step| step.diverged)
            .map(|step| step.step_index),
        baseline_total_steps: baseline.steps.len(),
        candidate_total_steps: candidate.steps.len(),
        baseline_total_tokens,
        candidate_total_tokens,
        token_delta: candidate_total_tokens as i64 - baseline_total_tokens as i64,
        baseline_duration_ms,
        candidate_duration_ms,
        duration_delta_ms: candidate_duration_ms as i64 - baseline_duration_ms as i64,
        step_diffs,
        workspace_diffs,
    }
}
