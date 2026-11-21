//! OpenTelemetry exports, standalone trajectory reports, and demo trajectories.

pub mod demo;
pub mod html;
pub mod otel;

#[cfg(test)]
mod tests;

pub use demo::{DemoPair, demo_trajectories};
pub use html::{render_diff_html, render_run_html};
pub use otel::{build_otlp_trace_json, export_otlp_json_string, send_otlp_http};

use areplay_types::{Step, StepKind, TrajectoryBundle};

fn step_kind(kind: StepKind) -> &'static str {
    match kind {
        StepKind::LlmCall => "llm_call",
        StepKind::ToolHttpCall => "tool_http_call",
        StepKind::ShellCommand => "shell_command",
        StepKind::WorkspaceSnapshot => "workspace_snapshot",
        StepKind::FaultInjected => "fault_injected",
    }
}

fn step_end_ms(step: &Step) -> i128 {
    i128::from(step.started_at_ms) + i128::from(step.duration_ms)
}

fn run_bounds_ms(bundle: &TrajectoryBundle) -> (i128, i128) {
    let mut start = i128::from(bundle.run.created_at_ms);
    let mut end = i128::from(
        bundle
            .run
            .finished_at_ms
            .unwrap_or(bundle.run.created_at_ms),
    );
    for step in &bundle.steps {
        start = start.min(i128::from(step.started_at_ms));
        end = end.max(step_end_ms(step));
    }
    (start, end.max(start))
}

fn step_failed(step: &Step) -> bool {
    step.is_error || step.status_code.is_some_and(|status| status >= 400)
}
