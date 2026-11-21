//! Step alignment and workspace comparison for recorded and counterfactual runs.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use areplay_types::{DiffReport, FileDiff, Step, StepDiff, TrajectoryBundle, WorkspaceSnapshot};

use crate::snapshot::compare_snapshots;
use crate::store::BundleStore;

/// Aligns steps by index and reports candidate-minus-baseline deltas.
/// Run duration is the sum of step durations.
pub fn diff_runs(
    baseline: &TrajectoryBundle,
    candidate: &TrajectoryBundle,
    workspace_diffs: Vec<FileDiff>,
) -> DiffReport {
    compare_runs(
        &baseline.run.run_id,
        &baseline.steps,
        &candidate.run.run_id,
        &candidate.steps,
        workspace_diffs,
    )
}

fn compare_runs(
    baseline_id: &str,
    baseline: &[Step],
    candidate_id: &str,
    candidate: &[Step],
    workspace_diffs: Vec<FileDiff>,
) -> DiffReport {
    let mut aligned = BTreeMap::new();
    for step in baseline {
        aligned.entry(step.step_index).or_insert((None, None)).0 = Some(step);
    }
    for step in candidate {
        aligned.entry(step.step_index).or_insert((None, None)).1 = Some(step);
    }

    let step_diffs: Vec<_> = aligned
        .into_iter()
        .map(|(index, (before, after))| compare_step(index, before, after))
        .collect();
    let first_divergence_step = step_diffs
        .iter()
        .find(|step| step.diverged)
        .map(|step| step.step_index);
    let (baseline_tokens, baseline_duration) = totals(baseline);
    let (candidate_tokens, candidate_duration) = totals(candidate);

    DiffReport {
        baseline_run_id: baseline_id.to_owned(),
        candidate_run_id: candidate_id.to_owned(),
        first_divergence_step,
        baseline_total_steps: baseline.len(),
        candidate_total_steps: candidate.len(),
        baseline_total_tokens: report_total(baseline_tokens),
        candidate_total_tokens: report_total(candidate_tokens),
        token_delta: report_delta(baseline_tokens, candidate_tokens),
        baseline_duration_ms: report_total(baseline_duration),
        candidate_duration_ms: report_total(candidate_duration),
        duration_delta_ms: report_delta(baseline_duration, candidate_duration),
        step_diffs,
        workspace_diffs,
    }
}

/// Compares runs and their final workspace snapshots, which can live in separate stores.
/// File changes retain their hashes when imported content is unavailable.
pub fn diff_store_runs(
    store_a: &BundleStore,
    run_a: &str,
    store_b: &BundleStore,
    run_b: &str,
) -> Result<DiffReport> {
    let (baseline, before) = load_steps_and_snapshot(store_a, run_a)?;
    let (candidate, after) = load_steps_and_snapshot(store_b, run_b)?;
    let workspace_diffs = match (before, after) {
        (Some(before), Some(after)) => compare_snapshots(store_a, &before, store_b, &after)?.files,
        _ => Vec::new(),
    };
    Ok(compare_runs(
        run_a,
        &baseline,
        run_b,
        &candidate,
        workspace_diffs,
    ))
}

fn load_steps_and_snapshot(
    store: &BundleStore,
    run_id: &str,
) -> Result<(Vec<Step>, Option<WorkspaceSnapshot>)> {
    store.read_transaction(|| {
        store
            .get_run(run_id)?
            .with_context(|| format!("run {run_id:?} not found"))?;
        Ok((store.get_steps(run_id)?, store.latest_snapshot(run_id)?))
    })
}

fn compare_step(index: u32, before: Option<&Step>, after: Option<&Step>) -> StepDiff {
    let divergence_reason = divergence_reason(before, after);
    StepDiff {
        step_index: index,
        diverged: divergence_reason.is_some(),
        divergence_reason,
        baseline_label: before.map(|step| step.label.clone()),
        candidate_label: after.map(|step| step.label.clone()),
        baseline_status: before.and_then(|step| step.status_code),
        candidate_status: after.and_then(|step| step.status_code),
        baseline_model: before.and_then(|step| step.model.clone()),
        candidate_model: after.and_then(|step| step.model.clone()),
        baseline_duration_ms: before.map(|step| step.duration_ms),
        candidate_duration_ms: after.map(|step| step.duration_ms),
        baseline_tokens: before.map_or(0, |step| report_total(tokens(step))),
        candidate_tokens: after.map_or(0, |step| report_total(tokens(step))),
    }
}

fn divergence_reason(before: Option<&Step>, after: Option<&Step>) -> Option<String> {
    let (before, after) = match (before, after) {
        (Some(before), Some(after)) => (before, after),
        (Some(_), None) => return Some("missing step in candidate".to_owned()),
        (None, Some(_)) => return Some("extra step in candidate".to_owned()),
        (None, None) => return None,
    };
    if before.injected_fault != after.injected_fault {
        Some(format!(
            "injected fault mismatch: {:?} vs {:?}",
            before.injected_fault, after.injected_fault
        ))
    } else if before.status_code != after.status_code || before.is_error != after.is_error {
        Some(format!(
            "status mismatch: {:?} (error={}) vs {:?} (error={})",
            before.status_code, before.is_error, after.status_code, after.is_error
        ))
    } else if before.model != after.model {
        Some(format!(
            "model mismatch: {:?} vs {:?}",
            before.model, after.model
        ))
    } else if before.kind != after.kind || before.label != after.label {
        Some(format!(
            "step kind or label mismatch: {:?} {:?} vs {:?} {:?}",
            before.kind, before.label, after.kind, after.label
        ))
    } else if before.request_fingerprint != after.request_fingerprint {
        Some("request fingerprint mismatch".to_owned())
    } else {
        None
    }
}

fn tokens(step: &Step) -> u128 {
    u128::from(step.usage.input_tokens) + u128::from(step.usage.output_tokens)
}

fn totals(steps: &[Step]) -> (u128, u128) {
    steps
        .iter()
        .fold((0, 0), |(tokens_so_far, duration), step| {
            (
                tokens_so_far + tokens(step),
                duration + u128::from(step.duration_ms),
            )
        })
}

fn report_total(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn report_delta(baseline: u128, candidate: u128) -> i64 {
    if candidate >= baseline {
        i64::try_from(candidate - baseline).unwrap_or(i64::MAX)
    } else if let Ok(magnitude) = i64::try_from(baseline - candidate) {
        -magnitude
    } else {
        i64::MIN
    }
}
