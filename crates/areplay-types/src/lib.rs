use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use thiserror::Error;

/// Schema version embedded in every `.areplay` SQLite bundle.
pub const BUNDLE_SCHEMA_VERSION: u32 = 1;

/// Metadata for a single recorded, replayed, or forked agent execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMetadata {
    pub run_id: String,
    pub schema_version: u32,
    pub created_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub command: Vec<String>,
    pub workspace_root: String,
    pub exit_code: Option<i32>,
    pub parent_run_id: Option<String>,
    pub forked_from_step: Option<u32>,
    pub model_override: Option<String>,
    pub notes: Option<String>,
    #[serde(default)]
    pub env_pins: BTreeMap<String, String>,
}

/// High-level category of a captured trajectory step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    LlmCall,
    ToolHttpCall,
    ShellCommand,
    WorkspaceSnapshot,
    FaultInjected,
}

/// Token accounting extracted from OpenAI/Anthropic/generic LLM responses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_input_tokens: u64,
}

impl TokenUsage {
    pub fn total(&self) -> u64 {
        self.input_tokens + self.output_tokens
    }
}

/// A single ordered step within an agent trajectory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub step_index: u32,
    pub kind: StepKind,
    pub started_at_ms: i64,
    pub duration_ms: u64,
    pub label: String,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub status_code: Option<u16>,
    pub is_error: bool,
    pub error_message: Option<String>,
    pub usage: TokenUsage,
    pub pre_snapshot_id: Option<String>,
    pub post_snapshot_id: Option<String>,
    pub injected_fault: Option<String>,
    pub request_fingerprint: Option<String>,
}

/// Captured HTTP (including SSE streaming) request/response exchange linked to a step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpExchange {
    pub step_index: u32,
    pub method: String,
    pub path_and_query: String,
    pub upstream_url: String,
    pub request_headers: BTreeMap<String, String>,
    pub request_body: Vec<u8>,
    pub request_fingerprint: String,
    pub response_status: u16,
    pub response_headers: BTreeMap<String, String>,
    pub response_body: Vec<u8>,
    pub is_sse: bool,
    #[serde(default)]
    pub sse_chunks: Vec<SseChunk>,
    pub duration_ms: u64,
}

/// Single Server-Sent Events chunk captured with relative offset for faithful replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SseChunk {
    pub offset_ms: u64,
    pub data: Vec<u8>,
}

/// Single file entry inside a content-addressed workspace snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSnapshotEntry {
    pub rel_path: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub unix_mode: u32,
}

/// Complete manifest of a workspace snapshot stored in the `.areplay` bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSnapshot {
    pub snapshot_id: String,
    pub created_at_ms: i64,
    pub root_hash: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub entries: Vec<FileSnapshotEntry>,
}

/// Change kind for a file between two workspace snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeKind {
    Added,
    Modified,
    Deleted,
}

/// File-level diff between two snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDiff {
    pub rel_path: String,
    pub kind: FileChangeKind,
    pub before_sha256: Option<String>,
    pub after_sha256: Option<String>,
    pub unified_diff: Option<String>,
    pub is_binary: bool,
}

/// Step-level comparison entry between a baseline run and a forked/replayed run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepDiff {
    pub step_index: u32,
    pub diverged: bool,
    pub divergence_reason: Option<String>,
    pub baseline_label: Option<String>,
    pub candidate_label: Option<String>,
    pub baseline_status: Option<u16>,
    pub candidate_status: Option<u16>,
    pub baseline_model: Option<String>,
    pub candidate_model: Option<String>,
    pub baseline_duration_ms: Option<u64>,
    pub candidate_duration_ms: Option<u64>,
    pub baseline_tokens: u64,
    pub candidate_tokens: u64,
}

/// Aggregate comparison report between two `.areplay` runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiffReport {
    pub baseline_run_id: String,
    pub candidate_run_id: String,
    pub first_divergence_step: Option<u32>,
    pub baseline_total_steps: usize,
    pub candidate_total_steps: usize,
    pub baseline_total_tokens: u64,
    pub candidate_total_tokens: u64,
    pub token_delta: i64,
    pub baseline_duration_ms: u64,
    pub candidate_duration_ms: u64,
    pub duration_delta_ms: i64,
    pub step_diffs: Vec<StepDiff>,
    pub workspace_diffs: Vec<FileDiff>,
}

/// Self-contained in-memory representation of a recorded run for reporting/export.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrajectoryBundle {
    pub run: RunMetadata,
    pub steps: Vec<Step>,
    pub exchanges: Vec<HttpExchange>,
    pub snapshots: Vec<WorkspaceSnapshot>,
    #[serde(default)]
    pub final_workspace_diffs: Vec<FileDiff>,
}

/// Fault action injected during counterfactual replay or fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FaultAction {
    /// Return a synthetic HTTP error status (e.g. 429, 500, 503).
    HttpStatus { status: u16, body: Option<String> },
    /// Delay response by `delay_ms` before forwarding/returning.
    Latency { delay_ms: u64 },
    /// Stall for `timeout_ms` then abort/return 504 Gateway Timeout.
    Timeout { timeout_ms: u64 },
    /// Abruptly close the connection without a response.
    DropConnection,
    /// Rewrite the JSON `"model"` field in outbound LLM requests.
    ModelSwap { model: String },
}

/// Parsed counterfactual fault rule, e.g. `http:429@step4`, `latency:500ms@step2`, `timeout:2000ms@step5`, `drop@step3`, `model:claude-sonnet@step4..`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultRule {
    /// Inclusive 1-based step index where rule activates.
    pub at_step: u32,
    /// Optional inclusive end step (`None` means only `at_step`; `Some(u32::MAX)` means from `at_step` onward).
    pub through_step: Option<u32>,
    pub action: FaultAction,
    pub raw_spec: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FaultParseError {
    #[error("invalid fault spec '{0}': expected '<action>@step<N>' (e.g. 'http:429@step4')")]
    InvalidSyntax(String),
    #[error("invalid step selector '{0}'")]
    InvalidStep(String),
    #[error("invalid fault action '{0}'")]
    InvalidAction(String),
}

impl FaultRule {
    /// Returns true if this fault rule applies to the given 1-based step index.
    pub fn matches_step(&self, step_index: u32) -> bool {
        match self.through_step {
            None => step_index == self.at_step,
            Some(end) => step_index >= self.at_step && step_index <= end,
        }
    }

    /// Parses specs like:
    /// - `http:429@step4`
    /// - `http:503@step2..5`
    /// - `latency:500ms@step3`
    /// - `timeout:2000ms@step5`
    /// - `drop@step4`
    /// - `model:gpt-5-mini@step4..`
    pub fn parse(spec: &str) -> Result<Self, FaultParseError> {
        let trimmed = spec.trim();
        let (action_part, step_part) = trimmed
            .rsplit_once("@step")
            .ok_or_else(|| FaultParseError::InvalidSyntax(trimmed.to_string()))?;

        let (at_step, through_step) = if let Some((start_s, end_s)) = step_part.split_once("..") {
            let start = start_s
                .parse::<u32>()
                .map_err(|_| FaultParseError::InvalidStep(step_part.to_string()))?;
            if start == 0 {
                return Err(FaultParseError::InvalidStep(step_part.to_string()));
            }
            if end_s.is_empty() {
                (start, Some(u32::MAX))
            } else {
                let end = end_s
                    .parse::<u32>()
                    .map_err(|_| FaultParseError::InvalidStep(step_part.to_string()))?;
                if end < start {
                    return Err(FaultParseError::InvalidStep(step_part.to_string()));
                }
                (start, Some(end))
            }
        } else {
            let step = step_part
                .parse::<u32>()
                .map_err(|_| FaultParseError::InvalidStep(step_part.to_string()))?;
            if step == 0 {
                return Err(FaultParseError::InvalidStep(step_part.to_string()));
            }
            (step, None)
        };

        let action = if action_part == "drop" {
            FaultAction::DropConnection
        } else if let Some(code_s) = action_part.strip_prefix("http:") {
            let status = code_s
                .parse::<u16>()
                .map_err(|_| FaultParseError::InvalidAction(action_part.to_string()))?;
            if !(100..=599).contains(&status) {
                return Err(FaultParseError::InvalidAction(action_part.to_string()));
            }
            FaultAction::HttpStatus { status, body: None }
        } else if let Some(ms_s) = action_part.strip_prefix("latency:") {
            let delay_ms = parse_duration_ms(ms_s)
                .ok_or_else(|| FaultParseError::InvalidAction(action_part.to_string()))?;
            FaultAction::Latency { delay_ms }
        } else if let Some(ms_s) = action_part.strip_prefix("timeout:") {
            let timeout_ms = parse_duration_ms(ms_s)
                .ok_or_else(|| FaultParseError::InvalidAction(action_part.to_string()))?;
            FaultAction::Timeout { timeout_ms }
        } else if let Some(model) = action_part.strip_prefix("model:") {
            if model.trim().is_empty() {
                return Err(FaultParseError::InvalidAction(action_part.to_string()));
            }
            FaultAction::ModelSwap {
                model: model.trim().to_string(),
            }
        } else {
            return Err(FaultParseError::InvalidAction(action_part.to_string()));
        };

        Ok(Self {
            at_step,
            through_step,
            action,
            raw_spec: trimmed.to_string(),
        })
    }
}

fn parse_duration_ms(raw: &str) -> Option<u64> {
    if let Some(ms) = raw.strip_suffix("ms") {
        ms.parse::<u64>().ok()
    } else if let Some(secs) = raw.strip_suffix('s') {
        secs.parse::<u64>().ok().map(|s| s.saturating_mul(1000))
    } else {
        raw.parse::<u64>().ok()
    }
}

impl fmt::Display for FaultRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.raw_spec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_fault_rules() {
        let r = FaultRule::parse("http:429@step4").unwrap();
        assert!(r.matches_step(4));
        assert!(!r.matches_step(3));
        assert_eq!(
            r.action,
            FaultAction::HttpStatus {
                status: 429,
                body: None
            }
        );

        let r2 = FaultRule::parse("latency:500ms@step2..4").unwrap();
        assert!(r2.matches_step(2));
        assert!(r2.matches_step(4));
        assert!(!r2.matches_step(5));
        assert_eq!(r2.action, FaultAction::Latency { delay_ms: 500 });

        let r3 = FaultRule::parse("model:claude-sonnet@step3..").unwrap();
        assert!(!r3.matches_step(2));
        assert!(r3.matches_step(3));
        assert!(r3.matches_step(99));

        assert!(FaultRule::parse("http:429@step0").is_err());
        assert!(FaultRule::parse("badspec").is_err());
    }
}
