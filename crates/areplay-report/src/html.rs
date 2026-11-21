//! Standalone reports for trajectory inspection and fork comparison.

use std::collections::BTreeMap;

use anyhow::Result;
use areplay_types::{DiffReport, FileDiff, HttpExchange, Step, TrajectoryBundle};
use reqwest::Url;
use serde::Serialize;
use serde_json::Value;

use crate::run_bounds_ms;

const HTML: &str = include_str!("viewer.html.in");
const CSS: &str = include_str!("viewer.css");
const JS: &str = include_str!("viewer.js");

/// Render a run as a self-contained HTML document.
pub fn render_run_html(bundle: &TrajectoryBundle) -> Result<String> {
    render("Trajectory · agent-replay", RunView::from(bundle))
}

/// Render a synchronized baseline and candidate comparison as a self-contained HTML document.
pub fn render_diff_html(
    baseline: &TrajectoryBundle,
    candidate: &TrajectoryBundle,
    diff: &DiffReport,
) -> Result<String> {
    render(
        "Run comparison · agent-replay",
        DiffView {
            baseline: RunView::from(baseline),
            candidate: RunView::from(candidate),
            diff,
        },
    )
}

fn render(title: &str, data: impl Serialize) -> Result<String> {
    let json = serde_json::to_string(&data)?
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    let mut parts = HTML.split("<!-- INLINE -->");
    let mut page = String::with_capacity(HTML.len() + CSS.len() + JS.len() + json.len());
    page.push_str(parts.next().expect("viewer template"));
    for inline in [title, CSS, &json, JS] {
        page.push_str(inline);
        page.push_str(parts.next().expect("viewer template slot"));
    }
    Ok(page)
}

#[derive(Serialize)]
struct DiffView<'a> {
    baseline: RunView<'a>,
    candidate: RunView<'a>,
    diff: &'a DiffReport,
}

#[derive(Serialize)]
struct RunView<'a> {
    run_id: &'a str,
    command: &'a [String],
    exit_code: Option<i32>,
    parent_run_id: Option<&'a str>,
    forked_from_step: Option<u32>,
    model_override: Option<&'a str>,
    start_ms: i128,
    duration_ms: i128,
    steps: Vec<&'a Step>,
    exchanges: BTreeMap<u32, Vec<ExchangeView>>,
    files: &'a [FileDiff],
}

impl<'a> From<&'a TrajectoryBundle> for RunView<'a> {
    fn from(bundle: &'a TrajectoryBundle) -> Self {
        let run = &bundle.run;
        let (start_ms, end_ms) = run_bounds_ms(bundle);
        let mut steps: Vec<_> = bundle.steps.iter().collect();
        steps.sort_by_key(|step| step.step_index);
        let mut exchanges = BTreeMap::<u32, Vec<_>>::new();
        for exchange in &bundle.exchanges {
            exchanges
                .entry(exchange.step_index)
                .or_default()
                .push(ExchangeView::from(exchange));
        }
        Self {
            run_id: &run.run_id,
            command: &run.command,
            exit_code: run.exit_code,
            parent_run_id: run.parent_run_id.as_deref(),
            forked_from_step: run.forked_from_step,
            model_override: run.model_override.as_deref(),
            start_ms,
            duration_ms: end_ms - start_ms,
            steps,
            exchanges,
            files: &bundle.final_workspace_diffs,
        }
    }
}

#[derive(Serialize)]
struct ExchangeView {
    method: String,
    path_and_query: String,
    upstream_url: String,
    request_headers: BTreeMap<String, String>,
    request_body: String,
    request_fingerprint: String,
    response_status: u16,
    response_headers: BTreeMap<String, String>,
    response_body: String,
    is_sse: bool,
    sse_chunks: Vec<ChunkView>,
    duration_ms: u64,
}

#[derive(Serialize)]
struct ChunkView {
    offset_ms: u64,
    data: Option<String>,
}

impl From<&HttpExchange> for ExchangeView {
    fn from(exchange: &HttpExchange) -> Self {
        let secrets = header_secrets(exchange);
        let sse_chunks = redact_chunks(exchange, &secrets);
        let mut response_body = display_body(&exchange.response_body, exchange.is_sse, &secrets);
        if response_body.is_empty() && !sse_chunks.is_empty() {
            response_body = display_body(&join_chunks(exchange), true, &secrets);
        }
        Self {
            method: exchange.method.clone(),
            path_and_query: redact_target(&exchange.path_and_query, &secrets),
            upstream_url: redact_url(&exchange.upstream_url, &secrets),
            request_headers: redact_headers(&exchange.request_headers, &secrets),
            request_body: display_body(&exchange.request_body, false, &secrets),
            request_fingerprint: exchange.request_fingerprint.clone(),
            response_status: exchange.response_status,
            response_headers: redact_headers(&exchange.response_headers, &secrets),
            response_body,
            is_sse: exchange.is_sse,
            sse_chunks,
            duration_ms: exchange.duration_ms,
        }
    }
}

const REDACTED: &str = "[REDACTED]";

fn sensitive(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().replace('_', "-").as_str(),
        "authorization"
            | "proxy-authorization"
            | "x-api-key"
            | "api-key"
            | "apikey"
            | "cookie"
            | "set-cookie"
            | "access-token"
            | "refresh-token"
            | "id-token"
            | "token"
            | "password"
            | "client-secret"
            | "x-auth-token"
            | "x-access-token"
    )
}

fn header_secrets(exchange: &HttpExchange) -> Vec<&str> {
    let mut secrets = Vec::new();
    for (name, value) in exchange
        .request_headers
        .iter()
        .chain(&exchange.response_headers)
    {
        if sensitive(name) && value != REDACTED && !value.is_empty() {
            secrets.push(value.as_str());
            if name.eq_ignore_ascii_case("cookie") || name.eq_ignore_ascii_case("set-cookie") {
                let cookies = value.split(';').filter_map(|part| part.split_once('='));
                secrets.extend(cookies.map(|(_, value)| value.trim()));
            }
            if (name.eq_ignore_ascii_case("authorization")
                || name.eq_ignore_ascii_case("proxy-authorization"))
                && let Some((_, credential)) = value.split_once(' ')
            {
                secrets.push(credential.trim());
            }
        }
    }
    secrets.retain(|secret| !secret.is_empty() && *secret != REDACTED);
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets
}

fn scrub(value: &str, secrets: &[&str]) -> String {
    secrets.iter().fold(value.to_owned(), |text, secret| {
        text.replace(secret, REDACTED)
    })
}

fn redact_headers(
    headers: &BTreeMap<String, String>,
    secrets: &[&str],
) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = if sensitive(name) {
                REDACTED.into()
            } else {
                scrub(value, secrets)
            };
            (name.clone(), value)
        })
        .collect()
}

fn redact_target(target: &str, secrets: &[&str]) -> String {
    let Some((path, query)) = target.split_once('?') else {
        return scrub(target, secrets);
    };
    let mut url = Url::parse("http://localhost/").expect("valid URL");
    url.set_query(Some(query));
    redact_query(&mut url, secrets);
    format!(
        "{}?{}",
        scrub(path, secrets),
        url.query().unwrap_or_default()
    )
}

fn redact_url(text: &str, secrets: &[&str]) -> String {
    let Ok(mut url) = Url::parse(text) else {
        return redact_target(text, secrets);
    };
    if !url.username().is_empty() || url.password().is_some() {
        let _ = url.set_password(None);
        let _ = url.set_username("");
    }
    redact_query(&mut url, secrets);
    scrub(url.as_str(), secrets)
}

fn redact_query(url: &mut Url, secrets: &[&str]) {
    let mut changed = false;
    let query: Vec<_> = url
        .query_pairs()
        .map(|(key, value)| {
            let safe = if sensitive(&key) {
                REDACTED.into()
            } else {
                scrub(&value, secrets)
            };
            changed |= safe != value;
            (key.into_owned(), safe)
        })
        .collect();
    if changed {
        url.query_pairs_mut().clear().extend_pairs(query);
    }
}

fn display_body(bytes: &[u8], is_sse: bool, secrets: &[&str]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if is_sse {
        redact_sse(&text, secrets)
    } else if let Some(json) = parse_redacted_json(&text, secrets) {
        serde_json::to_string_pretty(&json.value).expect("serializable body")
    } else {
        scrub(&text, secrets)
    }
}

fn redact_sse(mut text: &str, secrets: &[&str]) -> String {
    let mut safe = String::with_capacity(text.len());
    let mut event = Vec::new();
    while !text.is_empty() {
        let end = text.find(['\r', '\n']).map_or(text.len(), |index| {
            index
                + if text[index..].starts_with("\r\n") {
                    2
                } else {
                    1
                }
        });
        let (line, rest) = text.split_at(end);
        if line.trim_end_matches(['\r', '\n']).is_empty() {
            append_sse_event(&mut safe, &event, secrets);
            event.clear();
            safe.push_str(line);
        } else {
            event.push(line);
        }
        text = rest;
    }
    append_sse_event(&mut safe, &event, secrets);
    safe
}

fn append_sse_event(output: &mut String, lines: &[&str], secrets: &[&str]) {
    let mut data = String::new();
    for line in lines {
        if let Some(value) = line.strip_prefix("data:") {
            data.push_str(
                value
                    .strip_prefix(' ')
                    .unwrap_or(value)
                    .trim_end_matches(['\r', '\n']),
            );
            data.push('\n');
        }
    }
    let mut redacted = parse_redacted_json(&data, secrets).filter(|json| json.changed);
    let rewrite_data = redacted.is_some();
    for line in lines {
        if rewrite_data && line.starts_with("data:") {
            if let Some(json) = redacted.take() {
                let ending = &line[line.trim_end_matches(['\r', '\n']).len()..];
                output.push_str(&format!("data: {}{ending}", json.value));
            }
        } else {
            output.push_str(&scrub(line, secrets));
        }
    }
}

struct RedactedJson {
    value: Value,
    changed: bool,
}

fn parse_redacted_json(text: &str, secrets: &[&str]) -> Option<RedactedJson> {
    let mut value: Value = serde_json::from_str(text).ok()?;
    let mut changed = false;
    redact_json(&mut value, secrets, &mut changed);
    Some(RedactedJson { value, changed })
}

fn redact_json(value: &mut Value, secrets: &[&str], changed: &mut bool) {
    match value {
        Value::Object(fields) => {
            for (key, field) in fields {
                if sensitive(key) {
                    *changed |= field.as_str() != Some(REDACTED);
                    *field = Value::String(REDACTED.into());
                } else {
                    redact_json(field, secrets, changed);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                redact_json(item, secrets, changed);
            }
        }
        Value::String(text) => {
            let safe = scrub(text, secrets);
            *changed |= safe != *text;
            *text = safe;
        }
        _ => {}
    }
}

fn redact_chunks(exchange: &HttpExchange, secrets: &[&str]) -> Vec<ChunkView> {
    if !exchange.is_sse || exchange.sse_chunks.is_empty() {
        return Vec::new();
    }
    let mut chunks: Vec<_> = exchange
        .sse_chunks
        .iter()
        .map(|chunk| ChunkView {
            offset_ms: chunk.offset_ms,
            data: Some(display_body(&chunk.data, true, secrets)),
        })
        .collect();
    let joined = display_body(&join_chunks(exchange), true, secrets);
    let concatenated: String = chunks
        .iter()
        .filter_map(|chunk| chunk.data.as_deref())
        .collect();
    if concatenated != joined {
        // Keep the timing when a redaction or UTF-8 code point crosses a chunk boundary.
        for chunk in &mut chunks {
            chunk.data = None;
        }
    }
    chunks
}

fn join_chunks(exchange: &HttpExchange) -> Vec<u8> {
    exchange
        .sse_chunks
        .iter()
        .flat_map(|chunk| chunk.data.iter().copied())
        .collect()
}
