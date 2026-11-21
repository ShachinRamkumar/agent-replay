use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::Result;
use areplay_core::{
    BundleStore, SnapshotOptions, capture_workspace, diff_runs, diff_snapshots, diff_store_runs,
    restore_workspace,
};
use areplay_types::{
    BUNDLE_SCHEMA_VERSION, FileChangeKind, FileSnapshotEntry, HttpExchange, RunMetadata, SseChunk,
    Step, StepKind, TokenUsage, TrajectoryBundle, WorkspaceSnapshot,
};
use tempfile::tempdir;

fn run(id: &str) -> RunMetadata {
    RunMetadata {
        run_id: id.into(),
        schema_version: BUNDLE_SCHEMA_VERSION,
        created_at_ms: 1000,
        finished_at_ms: None,
        command: vec!["agent".into(), "--prompt".into(), "Do a task.".into()],
        workspace_root: "/workspace".into(),
        exit_code: None,
        parent_run_id: Some("parent-in-another-store".into()),
        forked_from_step: Some(2),
        model_override: Some("model-a".into()),
        notes: Some("Example run".into()),
        env_pins: BTreeMap::from([("rust".into(), "1.85".into())]),
    }
}

fn step(step_index: u32) -> Step {
    Step {
        step_index,
        kind: StepKind::LlmCall,
        started_at_ms: 1000,
        duration_ms: 25,
        label: "Generate response".into(),
        provider: Some("example".into()),
        model: Some("model-a".into()),
        status_code: Some(200),
        is_error: false,
        error_message: None,
        usage: TokenUsage {
            input_tokens: 10,
            output_tokens: 5,
            cached_input_tokens: 3,
        },
        pre_snapshot_id: Some("before".into()),
        post_snapshot_id: Some("after".into()),
        injected_fault: None,
        request_fingerprint: Some("request-a".into()),
    }
}

fn exchange(step_index: u32) -> HttpExchange {
    HttpExchange {
        step_index,
        method: "POST".into(),
        path_and_query: "/v1/responses?stream=true".into(),
        upstream_url: "https://example.test/v1/responses?stream=true".into(),
        request_headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
        request_body: br#"{"stream":true}"#.to_vec(),
        request_fingerprint: "request-a".into(),
        response_status: 200,
        response_headers: BTreeMap::from([("content-type".into(), "text/event-stream".into())]),
        response_body: b"data: first\n\ndata: second\n\n".to_vec(),
        is_sse: true,
        sse_chunks: vec![
            SseChunk {
                offset_ms: 10,
                data: b"data: first\n\n".to_vec(),
            },
            SseChunk {
                offset_ms: 25,
                data: b"data: second\n\n".to_vec(),
            },
        ],
        duration_ms: 25,
    }
}

fn bundle(id: &str, steps: Vec<Step>) -> TrajectoryBundle {
    TrajectoryBundle {
        run: run(id),
        steps,
        exchanges: Vec::new(),
        snapshots: Vec::new(),
        final_workspace_diffs: Vec::new(),
    }
}

#[test]
fn wal_round_trip_deduplicates_blobs_and_persists_sse() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("trace.areplay");
    let store = BundleStore::create(&path)?;
    assert!(store.latest_run()?.is_none());
    let mut baseline = run("baseline");
    store.insert_run(&baseline)?;
    store.insert_run(&run("same-created-at"))?;
    assert_eq!(store.latest_run()?.unwrap().run_id, "same-created-at");
    assert!(store.record_step("unknown-run", &step(1)).is_err());

    let expected = vec![exchange(1), exchange(2)];
    let mut sensitive = expected[1].clone();
    sensitive
        .request_headers
        .insert("Authorization".into(), "Bearer example-secret".into());
    sensitive
        .response_headers
        .insert("Set-Cookie".into(), "example-secret=abc".into());
    store.record_exchange("baseline", &sensitive)?;
    store.record_exchange("baseline", &expected[0])?;
    store.record_step("baseline", &step(2))?;
    store.record_step("baseline", &step(1))?;
    assert!(store.record_step("baseline", &step(1)).is_err());
    store.finish_run("baseline", 2000, Some(0))?;
    baseline.finished_at_ms = Some(2000);
    baseline.exit_code = Some(0);
    assert_eq!(store.get_run("baseline")?, Some(baseline.clone()));

    let hash = store.put_blob(b"hello")?;
    assert_eq!(
        hash,
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
    assert_eq!(store.put_blob(b"hello")?, hash);
    let sql = rusqlite::Connection::open(&path)?;
    let journal: String = sql.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    let existing_blobs: i64 = sql.query_row("SELECT count(*) FROM blobs", [], |row| row.get(0))?;
    assert_eq!(journal, "wal");
    assert_eq!(existing_blobs, 1);
    drop(sql);
    drop(store);

    let reopened = BundleStore::open(&path)?;
    assert_eq!(reopened.get_blob(&hash)?.as_deref(), Some(&b"hello"[..]));
    assert_eq!(reopened.list_runs()?.len(), 2);
    let exported = reopened.export_bundle("baseline")?;
    assert_eq!(exported.run, baseline);
    assert_eq!(exported.steps, vec![step(1), step(2)]);
    assert_eq!(exported.exchanges, expected);
    assert_eq!(
        BundleStore::create(&path)?.get_run("baseline")?,
        Some(baseline)
    );

    let imported = BundleStore::open_in_memory()?;
    imported.import_bundle(&exported)?;
    assert_eq!(imported.export_bundle("baseline")?, exported);
    Ok(())
}

#[test]
fn rejects_missing_unsupported_or_unrelated_database() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("trace.areplay");
    assert!(BundleStore::open(&path).is_err());
    assert!(!path.exists());
    drop(BundleStore::create(&path)?);
    rusqlite::Connection::open(&path)?.execute(
        "UPDATE meta SET value = '999' WHERE key = 'schema_version'",
        [],
    )?;
    assert!(BundleStore::open(&path).is_err());
    assert!(BundleStore::create(&path).is_err());

    let other = dir.path().join("unrelated.sqlite");
    rusqlite::Connection::open(&other)?.execute("CREATE TABLE unrelated (id INTEGER)", [])?;
    assert!(BundleStore::create(&other).is_err());
    Ok(())
}

#[test]
fn import_rolls_back_all_rows_after_a_duplicate_step() -> Result<()> {
    let store = BundleStore::open_in_memory()?;
    let invalid = bundle("invalid", vec![step(1), step(1)]);
    assert!(store.import_bundle(&invalid).is_err());
    assert!(store.get_run("invalid")?.is_none());
    assert!(store.get_steps("invalid")?.is_empty());
    store.import_bundle(&bundle("invalid", vec![step(1)]))?;
    assert_eq!(store.get_steps("invalid")?, vec![step(1)]);
    Ok(())
}

fn write_file(root: &Path, path: &str, data: &[u8]) -> Result<()> {
    let target = root.join(path);
    fs::create_dir_all(target.parent().unwrap())?;
    fs::write(target, data)?;
    Ok(())
}

#[test]
fn captures_diffs_and_restores_workspace_bytes() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let store = BundleStore::create(root.join("record.areplay"))?;
    store.insert_run(&run("recorded"))?;
    let opts = SnapshotOptions {
        exclude_prefixes: vec!["private/build".into()],
        max_file_bytes: 64,
    };
    let excluded = [
        ".DS_Store",
        ".git/config",
        "target/cache",
        "node_modules/cache",
        ".venv/cache",
        "__pycache__/cache",
        "private/build/cache",
        "ignored.areplay",
        "ignored.areplay-wal",
        "ignored.areplay-shm",
    ];
    for path in excluded {
        write_file(root, path, b"excluded")?;
    }
    write_file(
        root,
        "private/building",
        b"custom prefix is component-aware",
    )?;
    write_file(root, "large", &[1; 65])?;
    write_file(root, "a/source.txt", b"before\nline two\n")?;
    write_file(root, "a.txt", b"lexical order")?;
    write_file(root, "deleted.txt", b"delete me\n")?;
    write_file(root, "z-binary", b"before\0")?;
    let before = capture_workspace(&store, "recorded", root, &opts)?;
    assert_eq!(
        before
            .entries
            .iter()
            .map(|entry| entry.rel_path.as_str())
            .collect::<Vec<_>>(),
        [
            "a.txt",
            "a/source.txt",
            "deleted.txt",
            "private/building",
            "z-binary"
        ]
    );
    assert_eq!(before.file_count, 5);
    assert_eq!(before.total_bytes, 78);
    let identical = capture_workspace(&store, "recorded", root, &opts)?;
    assert_ne!(before.snapshot_id, identical.snapshot_id);
    assert_eq!(before.root_hash, identical.root_hash);

    write_file(root, "a/source.txt", b"after\nline two\n")?;
    write_file(root, "added.txt", b"new file\n")?;
    write_file(root, "invalid-utf8", &[0xff])?;
    write_file(root, "z-binary", b"after\0")?;
    fs::remove_file(root.join("deleted.txt"))?;
    let after = capture_workspace(&store, "recorded", root, &opts)?;
    assert_ne!(before.root_hash, after.root_hash);
    let changes = diff_snapshots(&store, &before.snapshot_id, &after.snapshot_id)?;
    assert_eq!(
        changes
            .iter()
            .map(|change| (change.rel_path.as_str(), change.kind))
            .collect::<Vec<_>>(),
        [
            ("a/source.txt", FileChangeKind::Modified),
            ("added.txt", FileChangeKind::Added),
            ("deleted.txt", FileChangeKind::Deleted),
            ("invalid-utf8", FileChangeKind::Added),
            ("z-binary", FileChangeKind::Modified),
        ]
    );
    assert!(
        changes[0]
            .unified_diff
            .as_ref()
            .unwrap()
            .contains("-before\n+after\n")
    );
    assert!(
        changes[1]
            .unified_diff
            .as_ref()
            .unwrap()
            .starts_with("--- /dev/null\n")
    );
    assert!(
        changes[2]
            .unified_diff
            .as_ref()
            .unwrap()
            .contains("+++ /dev/null\n")
    );
    for file in &changes[3..] {
        assert!(file.is_binary && file.unified_diff.is_none());
    }

    let exported = store.export_bundle("recorded")?;
    assert_eq!(exported.snapshots, vec![before.clone(), identical, after]);
    assert_eq!(exported.final_workspace_diffs, changes);

    let imported = BundleStore::open_in_memory()?;
    imported.import_bundle(&exported)?;
    assert_eq!(imported.export_bundle("recorded")?, exported);
    assert!(
        diff_snapshots(
            &imported,
            &before.snapshot_id,
            &exported.snapshots[2].snapshot_id
        )
        .is_err()
    );
    assert!(restore_workspace(&imported, &before.snapshot_id, root, &opts).is_err());
    assert_eq!(fs::read(root.join("a/source.txt"))?, b"after\nline two\n");
    assert!(root.join("added.txt").exists());

    for path in excluded {
        write_file(root, path, b"still excluded")?;
    }
    restore_workspace(&store, &before.snapshot_id, root, &opts)?;
    let restored = capture_workspace(&store, "recorded", root, &opts)?;
    assert_eq!(restored.entries, before.entries);
    assert_eq!(restored.root_hash, before.root_hash);
    assert!(!root.join("added.txt").exists());
    assert!(!root.join("invalid-utf8").exists());
    assert_eq!(fs::read(root.join("z-binary"))?, b"before\0");
    assert_eq!(fs::read(root.join("deleted.txt"))?, b"delete me\n");
    assert_eq!(fs::read(root.join("large"))?, &[1; 65]);
    for path in excluded {
        assert_eq!(fs::read(root.join(path))?, b"still excluded");
    }
    Ok(())
}

#[test]
fn restores_when_files_and_directories_swap_and_protects_excluded_children() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let store = BundleStore::open_in_memory()?;
    store.insert_run(&run("swap"))?;
    let opts = SnapshotOptions::default();
    write_file(root, "file", b"one")?;
    write_file(root, "directory/deep/file", b"two")?;
    let before = capture_workspace(&store, "swap", root, &opts)?;
    fs::remove_file(root.join("file"))?;
    fs::remove_dir_all(root.join("directory"))?;
    write_file(root, "file/nested/file", b"replacement")?;
    write_file(root, "file/nested/.git/config", b"keep me")?;
    write_file(root, "directory", b"three")?;

    assert!(restore_workspace(&store, &before.snapshot_id, root, &opts).is_err());
    assert_eq!(fs::read(root.join("file/nested/file"))?, b"replacement");
    assert_eq!(fs::read(root.join("directory"))?, b"three");
    assert_eq!(fs::read(root.join("file/nested/.git/config"))?, b"keep me");

    fs::remove_dir_all(root.join("file/nested/.git"))?;
    restore_workspace(&store, &before.snapshot_id, root, &opts)?;
    assert_eq!(fs::read(root.join("file"))?, b"one");
    assert_eq!(fs::read(root.join("directory/deep/file"))?, b"two");
    Ok(())
}

#[test]
fn invalid_snapshot_paths_are_rejected_before_any_restore_changes() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path().join("workspace");
    write_file(&root, "keep.txt", b"unchanged")?;
    write_file(dir.path(), "outside.txt", b"outside")?;

    let store = BundleStore::open_in_memory()?;
    store.insert_run(&run("invalid-paths"))?;
    let hash = store.put_blob(b"changed")?;
    for (index, invalid) in [
        "../outside.txt".to_owned(),
        "nested/../../outside.txt".to_owned(),
        dir.path().join("outside.txt").display().to_string(),
        "C:/outside.txt".to_owned(),
        "local\\..\\outside.txt".to_owned(),
        ".git/config".to_owned(),
        "file//alias".to_owned(),
        "file/./alias".to_owned(),
    ]
    .into_iter()
    .enumerate()
    {
        let entry = |path| FileSnapshotEntry {
            rel_path: path,
            sha256: hash.clone(),
            size_bytes: 7,
            unix_mode: 0o644,
        };
        let snapshot = WorkspaceSnapshot {
            snapshot_id: index.to_string(),
            created_at_ms: 1000,
            root_hash: "unused".into(),
            file_count: 2,
            total_bytes: 14,
            entries: vec![entry("valid.txt".into()), entry(invalid)],
        };
        store.save_snapshot("invalid-paths", &snapshot)?;
        assert!(
            restore_workspace(&store, &snapshot.snapshot_id, &root, &Default::default()).is_err()
        );
        assert!(!root.join("valid.txt").exists());
        assert_eq!(fs::read(root.join("keep.txt"))?, b"unchanged");
        assert_eq!(fs::read(dir.path().join("outside.txt"))?, b"outside");
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn skips_symlinks_and_restores_permissions_without_modifying_hard_links() -> Result<()> {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempdir()?;
    let root = dir.path().join("workspace");
    let outside = dir.path().join("outside");
    write_file(&root, "nested/file", b"recorded")?;
    fs::set_permissions(root.join("nested/file"), fs::Permissions::from_mode(0o751))?;
    write_file(&outside, "file", b"outside")?;
    symlink(&outside, root.join("link"))?;
    symlink(root.join("nested/file"), root.join("local-link"))?;

    let store = BundleStore::open_in_memory()?;
    store.insert_run(&run("modes"))?;
    let opts = SnapshotOptions::default();
    let before = capture_workspace(&store, "modes", &root, &opts)?;
    assert_eq!(before.file_count, 1);
    assert_eq!(before.entries[0].unix_mode, 0o751);

    fs::set_permissions(root.join("nested/file"), fs::Permissions::from_mode(0o644))?;
    let mode_changed = capture_workspace(&store, "modes", &root, &opts)?;
    let changes = diff_snapshots(&store, &before.snapshot_id, &mode_changed.snapshot_id)?;
    assert_ne!(before.root_hash, mode_changed.root_hash);
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].kind, FileChangeKind::Modified);
    assert_eq!(changes[0].before_sha256, changes[0].after_sha256);
    assert!(changes[0].unified_diff.is_none());

    fs::remove_dir_all(root.join("nested"))?;
    symlink(&outside, root.join("nested"))?;
    assert!(restore_workspace(&store, &before.snapshot_id, &root, &opts).is_err());
    assert_eq!(fs::read(outside.join("file"))?, b"outside");

    fs::remove_file(root.join("nested"))?;
    fs::create_dir(root.join("nested"))?;
    fs::hard_link(outside.join("file"), root.join("nested/file"))?;
    restore_workspace(&store, &before.snapshot_id, &root, &opts)?;
    assert_eq!(fs::read(root.join("nested/file"))?, b"recorded");
    assert_eq!(fs::read(outside.join("file"))?, b"outside");
    assert!(root.join("link").is_symlink());
    assert!(root.join("local-link").is_symlink());
    assert_eq!(
        fs::metadata(root.join("nested/file"))?.permissions().mode() & 0o777,
        0o751
    );
    Ok(())
}

#[test]
fn aligns_unsorted_steps_and_reports_signed_deltas_and_reasons() {
    let original = vec![step(8), step(2), step(4), step(6), step(10), step(12)];
    let baseline = bundle("baseline", original.clone());
    let mut changed = original;
    changed[0].injected_fault = Some("latency:500ms@step8".into());
    changed[1].duration_ms = 20;
    changed[1].usage.output_tokens = 7;
    changed[2].status_code = Some(429);
    changed[2].is_error = true;
    changed[3].model = Some("model-b".into());
    changed[4].request_fingerprint = Some("request-b".into());
    changed[5].kind = StepKind::ToolHttpCall;
    changed.push(step(16));
    let candidate = bundle("candidate", changed);
    let report = diff_runs(&baseline, &candidate, Vec::new());
    assert_eq!(report.first_divergence_step, Some(4));
    assert_eq!(report.baseline_total_steps, 6);
    assert_eq!(report.candidate_total_steps, 7);
    assert_eq!(report.baseline_total_tokens, 90);
    assert_eq!(report.candidate_total_tokens, 107);
    assert_eq!(report.token_delta, 17);
    assert_eq!(report.baseline_duration_ms, 150);
    assert_eq!(report.candidate_duration_ms, 170);
    assert_eq!(report.duration_delta_ms, 20);
    assert!(!report.step_diffs[0].diverged);
    assert_eq!(report.step_diffs[0].baseline_tokens, 15);
    assert_eq!(report.step_diffs[0].candidate_tokens, 17);

    for (row, (index, reason)) in report.step_diffs[1..].iter().zip([
        (4, "status mismatch"),
        (6, "model mismatch"),
        (8, "injected fault mismatch"),
        (10, "request fingerprint mismatch"),
        (12, "step kind or label mismatch"),
        (16, "extra step in candidate"),
    ]) {
        assert_eq!(row.step_index, index);
        assert!(row.diverged);
        assert!(row.divergence_reason.as_ref().unwrap().starts_with(reason));
    }
    let reverse = diff_runs(&candidate, &baseline, Vec::new());
    assert_eq!(reverse.token_delta, -17);
    assert_eq!(reverse.duration_delta_ms, -20);
    assert_eq!(
        reverse
            .step_diffs
            .last()
            .unwrap()
            .divergence_reason
            .as_deref(),
        Some("missing step in candidate")
    );
    assert_eq!(
        diff_runs(&baseline, &baseline, Vec::new()).first_divergence_step,
        None
    );
}

#[test]
fn compares_final_snapshots_across_stores_and_handles_missing_blobs() -> Result<()> {
    let dir = tempdir()?;
    let opts = SnapshotOptions::default();
    let before = BundleStore::open_in_memory()?;
    before.insert_run(&run("baseline"))?;
    write_file(dir.path(), "file.txt", b"baseline\n")?;
    capture_workspace(&before, "baseline", dir.path(), &opts)?;

    let after = BundleStore::open_in_memory()?;
    after.insert_run(&run("candidate"))?;
    capture_workspace(&after, "candidate", dir.path(), &opts)?;
    write_file(dir.path(), "file.txt", b"candidate\n")?;
    capture_workspace(&after, "candidate", dir.path(), &opts)?;

    let report = diff_store_runs(&before, "baseline", &after, "candidate")?;
    assert_eq!(report.workspace_diffs.len(), 1);
    let file = &report.workspace_diffs[0];
    assert!(
        file.unified_diff
            .as_ref()
            .unwrap()
            .contains("-baseline\n+candidate\n")
    );
    assert_ne!(file.before_sha256, file.after_sha256);

    let copy = BundleStore::open_in_memory()?;
    copy.import_bundle(&after.export_bundle("candidate")?)?;
    let missing = diff_store_runs(&before, "baseline", &copy, "candidate")?;
    assert_eq!(missing.workspace_diffs[0].kind, FileChangeKind::Modified);
    assert!(missing.workspace_diffs[0].unified_diff.is_none());
    assert_eq!(missing.workspace_diffs[0].after_sha256, file.after_sha256);
    let copied_baseline = BundleStore::open_in_memory()?;
    copied_baseline.import_bundle(&before.export_bundle("baseline")?)?;
    let recovered = diff_store_runs(&copied_baseline, "baseline", &after, "candidate")?;
    assert_eq!(recovered.workspace_diffs, report.workspace_diffs);
    Ok(())
}
