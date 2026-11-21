//! Persistent storage for recorded runs and workspace content.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use areplay_types::{
    BUNDLE_SCHEMA_VERSION, FileDiff, FileSnapshotEntry, HttpExchange, RunMetadata, Step,
    TokenUsage, TrajectoryBundle, WorkspaceSnapshot,
};
use rusqlite::types::Type;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior, params,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::snapshot::compare_snapshots;

const RUN_COLUMNS: &str = "run_id, schema_version, created_at_ms, finished_at_ms, command,
    workspace_root, exit_code, parent_run_id, forked_from_step, model_override, notes, env_pins";

const SNAPSHOT_COLUMNS: &str = "snapshot_id, created_at_ms, root_hash, file_count, total_bytes";

/// A connection to a versioned SQLite bundle.
pub struct BundleStore {
    conn: Connection,
}

#[derive(Serialize, Deserialize)]
struct ImportedWorkspaceDiffs {
    endpoints: Option<[String; 2]>,
    files: Vec<FileDiff>,
}

impl BundleStore {
    /// Creates a bundle, or opens an existing bundle with the same schema version.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let conn =
            Connection::open(path).with_context(|| format!("open bundle at {}", path.display()))?;
        Self::initialize(conn)
    }

    /// Opens an existing bundle and checks its schema version.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .with_context(|| format!("open bundle at {}", path.display()))?;
        Self::configure_connection(&conn)?;
        Self::check_version(&conn)?;
        Self::enable_wal(&conn)?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory()?)
    }

    fn initialize(mut conn: Connection) -> Result<Self> {
        Self::configure_connection(&conn)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let has_schema: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*')",
            [],
            |row| row.get(0),
        )?;
        if has_schema {
            Self::check_version(&tx)?;
        } else {
            tx.execute_batch(include_str!("schema.sql"))?;
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('schema_version', ?1)",
                [BUNDLE_SCHEMA_VERSION.to_string()],
            )?;
        }
        tx.commit()?;
        Self::enable_wal(&conn)?;
        Ok(Self { conn })
    }

    fn configure_connection(conn: &Connection) -> Result<()> {
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", true)?;
        Ok(())
    }

    fn check_version(conn: &Connection) -> Result<()> {
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .context("read bundle schema version")?;
        ensure!(
            version.parse::<u32>().ok() == Some(BUNDLE_SCHEMA_VERSION),
            "unsupported bundle schema version {version:?}, expected {BUNDLE_SCHEMA_VERSION}"
        );
        Ok(())
    }

    fn enable_wal(conn: &Connection) -> Result<()> {
        let journal: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        ensure!(
            journal == "wal" || (journal == "memory" && conn.path() == Some("")),
            "could not enable WAL journal mode (SQLite selected {journal})"
        );
        Ok(())
    }

    pub(crate) fn write_transaction<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.transaction(TransactionBehavior::Immediate, operation)
    }

    pub(crate) fn read_transaction<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.transaction(TransactionBehavior::Deferred, operation)
    }

    fn transaction<T>(
        &self,
        behavior: TransactionBehavior,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let tx = Transaction::new_unchecked(&self.conn, behavior)?;
        let value = operation()?;
        tx.commit()?;
        Ok(value)
    }

    pub fn insert_run(&self, run: &RunMetadata) -> Result<()> {
        ensure!(
            run.schema_version == BUNDLE_SCHEMA_VERSION,
            "unsupported run schema version {}, expected {BUNDLE_SCHEMA_VERSION}",
            run.schema_version
        );
        self.conn.execute(
            "INSERT INTO runs (run_id, schema_version, created_at_ms, finished_at_ms, command,
                workspace_root, exit_code, parent_run_id, forked_from_step, model_override, notes, env_pins)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                run.run_id,
                run.schema_version,
                run.created_at_ms,
                run.finished_at_ms,
                serde_json::to_string(&run.command)?,
                run.workspace_root,
                run.exit_code,
                run.parent_run_id,
                run.forked_from_step,
                run.model_override,
                run.notes,
                serde_json::to_string(&run.env_pins)?,
            ],
        )?;
        Ok(())
    }

    pub fn finish_run(
        &self,
        run_id: &str,
        finished_at_ms: i64,
        exit_code: Option<i32>,
    ) -> Result<()> {
        let updated = self.conn.execute(
            "UPDATE runs SET finished_at_ms = ?2, exit_code = ?3 WHERE run_id = ?1",
            params![run_id, finished_at_ms, exit_code],
        )?;
        ensure!(updated == 1, "run {run_id:?} not found");
        Ok(())
    }

    pub fn get_run(&self, run_id: &str) -> Result<Option<RunMetadata>> {
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ?1");
        Ok(self.conn.query_row(&sql, [run_id], read_run).optional()?)
    }

    pub fn latest_run(&self) -> Result<Option<RunMetadata>> {
        let sql = format!(
            "SELECT {RUN_COLUMNS} FROM runs ORDER BY created_at_ms DESC, rowid DESC LIMIT 1"
        );
        Ok(self.conn.query_row(&sql, [], read_run).optional()?)
    }

    /// Lists runs newest first.
    pub fn list_runs(&self) -> Result<Vec<RunMetadata>> {
        let sql = format!("SELECT {RUN_COLUMNS} FROM runs ORDER BY created_at_ms DESC, rowid DESC");
        let mut stmt = self.conn.prepare(&sql)?;
        Ok(stmt
            .query_map([], read_run)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn record_step(&self, run_id: &str, step: &Step) -> Result<()> {
        self.conn.execute(
            "INSERT INTO steps (run_id, step_index, kind, started_at_ms, duration_ms,
                label, provider, model, status_code, is_error, error_message, input_tokens,
                output_tokens, cached_input_tokens, pre_snapshot_id, post_snapshot_id,
                injected_fault, request_fingerprint)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
            params![
                run_id,
                step.step_index,
                serde_json::to_string(&step.kind)?,
                step.started_at_ms,
                step.duration_ms,
                step.label,
                step.provider,
                step.model,
                step.status_code,
                step.is_error,
                step.error_message,
                step.usage.input_tokens,
                step.usage.output_tokens,
                step.usage.cached_input_tokens,
                step.pre_snapshot_id,
                step.post_snapshot_id,
                step.injected_fault,
                step.request_fingerprint,
            ],
        )?;
        Ok(())
    }

    pub fn record_exchange(&self, run_id: &str, exchange: &HttpExchange) -> Result<()> {
        self.conn.execute(
            "INSERT INTO http_exchanges (run_id, step_index, method, path_and_query, upstream_url,
                request_headers, request_body, request_fingerprint, response_status,
                response_headers, response_body, is_sse, sse_chunks, duration_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                run_id,
                exchange.step_index,
                exchange.method,
                exchange.path_and_query,
                exchange.upstream_url,
                encode_headers(&exchange.request_headers)?,
                exchange.request_body,
                exchange.request_fingerprint,
                exchange.response_status,
                encode_headers(&exchange.response_headers)?,
                exchange.response_body,
                exchange.is_sse,
                serde_json::to_string(&exchange.sse_chunks)?,
                exchange.duration_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_steps(&self, run_id: &str) -> Result<Vec<Step>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_index, kind, started_at_ms, duration_ms, label, provider, model,
                status_code, is_error, error_message, input_tokens, output_tokens, cached_input_tokens,
                pre_snapshot_id, post_snapshot_id, injected_fault, request_fingerprint
             FROM steps WHERE run_id = ?1 ORDER BY step_index",
        )?;
        Ok(stmt
            .query_map([run_id], read_step)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn get_exchanges(&self, run_id: &str) -> Result<Vec<HttpExchange>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_index, method, path_and_query, upstream_url, request_headers, request_body,
                request_fingerprint, response_status, response_headers, response_body, is_sse,
                sse_chunks, duration_ms
             FROM http_exchanges WHERE run_id = ?1 ORDER BY step_index",
        )?;
        Ok(stmt
            .query_map([run_id], read_exchange)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn put_blob(&self, data: &[u8]) -> Result<String> {
        let hash = sha256(data);
        self.conn.execute(
            "INSERT OR IGNORE INTO blobs (sha256, size_bytes, data) VALUES (?1, ?2, ?3)",
            params![hash, data.len(), data],
        )?;
        Ok(hash)
    }

    pub fn get_blob(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT data FROM blobs WHERE sha256 = ?1",
                [sha256],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn save_snapshot(&self, run_id: &str, snapshot: &WorkspaceSnapshot) -> Result<()> {
        self.write_transaction(|| self.insert_snapshot(run_id, snapshot))
    }

    pub(crate) fn insert_snapshot(&self, run_id: &str, snapshot: &WorkspaceSnapshot) -> Result<()> {
        self.conn.execute(
            "INSERT INTO snapshots (snapshot_id, run_id, created_at_ms, root_hash, file_count, total_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                snapshot.snapshot_id,
                run_id,
                snapshot.created_at_ms,
                snapshot.root_hash,
                snapshot.file_count,
                snapshot.total_bytes,
            ],
        )?;
        let mut stmt = self.conn.prepare(
            "INSERT INTO snapshot_entries (snapshot_id, rel_path, sha256, size_bytes, unix_mode)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        for entry in &snapshot.entries {
            stmt.execute(params![
                snapshot.snapshot_id,
                entry.rel_path,
                entry.sha256,
                entry.size_bytes,
                entry.unix_mode,
            ])?;
        }
        Ok(())
    }

    pub fn get_snapshot(&self, snapshot_id: &str) -> Result<Option<WorkspaceSnapshot>> {
        let sql = format!("SELECT {SNAPSHOT_COLUMNS} FROM snapshots WHERE snapshot_id = ?1");
        self.conn
            .query_row(&sql, [snapshot_id], read_snapshot)
            .optional()?
            .map(|snapshot| self.load_entries(snapshot))
            .transpose()
    }

    /// Lists snapshots oldest first, preserving insertion order for equal timestamps.
    pub fn list_snapshots(&self, run_id: &str) -> Result<Vec<WorkspaceSnapshot>> {
        let sql = format!(
            "SELECT {SNAPSHOT_COLUMNS} FROM snapshots WHERE run_id = ?1 ORDER BY created_at_ms, rowid"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        stmt.query_map([run_id], read_snapshot)?
            .map(|snapshot| self.load_entries(snapshot?))
            .collect()
    }

    pub(crate) fn latest_snapshot(&self, run_id: &str) -> Result<Option<WorkspaceSnapshot>> {
        let sql = format!(
            "SELECT {SNAPSHOT_COLUMNS} FROM snapshots WHERE run_id = ?1
             ORDER BY created_at_ms DESC, rowid DESC LIMIT 1"
        );
        self.conn
            .query_row(&sql, [run_id], read_snapshot)
            .optional()?
            .map(|snapshot| self.load_entries(snapshot))
            .transpose()
    }

    fn load_entries(&self, mut snapshot: WorkspaceSnapshot) -> Result<WorkspaceSnapshot> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT rel_path, sha256, size_bytes, unix_mode FROM snapshot_entries
             WHERE snapshot_id = ?1 ORDER BY rel_path",
        )?;
        snapshot.entries = stmt
            .query_map([&snapshot.snapshot_id], |row| {
                Ok(FileSnapshotEntry {
                    rel_path: row.get(0)?,
                    sha256: row.get(1)?,
                    size_bytes: row.get(2)?,
                    unix_mode: row.get(3)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(snapshot)
    }

    /// Exports a run and computes its workspace changes between the first and last snapshots.
    pub fn export_bundle(&self, run_id: &str) -> Result<TrajectoryBundle> {
        self.read_transaction(|| {
            let run = self
                .get_run(run_id)?
                .with_context(|| format!("run {run_id:?} not found"))?;
            let steps = self.get_steps(run_id)?;
            let exchanges = self.get_exchanges(run_id)?;
            let snapshots = self.list_snapshots(run_id)?;
            let final_workspace_diffs = self.final_workspace_diffs(run_id, &snapshots)?;
            Ok(TrajectoryBundle {
                run,
                steps,
                exchanges,
                snapshots,
                final_workspace_diffs,
            })
        })
    }

    fn final_workspace_diffs(
        &self,
        run_id: &str,
        snapshots: &[WorkspaceSnapshot],
    ) -> Result<Vec<FileDiff>> {
        let endpoints = snapshot_endpoints(snapshots);
        let computed = if let Some((before, after)) = endpoints {
            let diffs = compare_snapshots(self, before, self, after)?;
            if !diffs.missing_blobs {
                return Ok(diffs.files);
            }
            diffs.files
        } else {
            Vec::new()
        };

        let imported: Option<ImportedWorkspaceDiffs> = self.conn.query_row(
            "SELECT imported_workspace_diffs FROM runs WHERE run_id = ?1",
            [run_id],
            |row| {
                row.get::<_, Option<String>>(0)?
                    .map(|value| decode_json(&value, 0))
                    .transpose()
            },
        )?;
        if let Some(imported) = imported
            && imported.endpoints == endpoint_ids(endpoints)
        {
            return Ok(imported.files);
        }

        Ok(computed)
    }

    /// Imports a run atomically. Snapshot manifests may reference blobs absent from this store.
    pub fn import_bundle(&self, bundle: &TrajectoryBundle) -> Result<()> {
        self.write_transaction(|| {
            let run_id = &bundle.run.run_id;
            self.insert_run(&bundle.run)?;
            for step in &bundle.steps {
                self.record_step(run_id, step)?;
            }
            for exchange in &bundle.exchanges {
                self.record_exchange(run_id, exchange)?;
            }
            for snapshot in &bundle.snapshots {
                self.insert_snapshot(run_id, snapshot)?;
            }

            if !bundle.final_workspace_diffs.is_empty() {
                let snapshots = self.list_snapshots(run_id)?;
                let imported = ImportedWorkspaceDiffs {
                    endpoints: endpoint_ids(snapshot_endpoints(&snapshots)),
                    files: bundle.final_workspace_diffs.clone(),
                };
                self.conn.execute(
                    "UPDATE runs SET imported_workspace_diffs = ?2 WHERE run_id = ?1",
                    params![run_id, serde_json::to_string(&imported)?],
                )?;
            }
            Ok(())
        })
    }
}

fn snapshot_endpoints(
    snapshots: &[WorkspaceSnapshot],
) -> Option<(&WorkspaceSnapshot, &WorkspaceSnapshot)> {
    match snapshots {
        [first, .., last] => Some((first, last)),
        _ => None,
    }
}

fn endpoint_ids(
    endpoints: Option<(&WorkspaceSnapshot, &WorkspaceSnapshot)>,
) -> Option<[String; 2]> {
    endpoints.map(|(before, after)| [before.snapshot_id.clone(), after.snapshot_id.clone()])
}

pub(crate) fn sha256(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn read_run(row: &Row<'_>) -> rusqlite::Result<RunMetadata> {
    Ok(RunMetadata {
        run_id: row.get(0)?,
        schema_version: row.get(1)?,
        created_at_ms: row.get(2)?,
        finished_at_ms: row.get(3)?,
        command: read_json(row, 4)?,
        workspace_root: row.get(5)?,
        exit_code: row.get(6)?,
        parent_run_id: row.get(7)?,
        forked_from_step: row.get(8)?,
        model_override: row.get(9)?,
        notes: row.get(10)?,
        env_pins: read_json(row, 11)?,
    })
}

fn read_step(row: &Row<'_>) -> rusqlite::Result<Step> {
    Ok(Step {
        step_index: row.get(0)?,
        kind: read_json(row, 1)?,
        started_at_ms: row.get(2)?,
        duration_ms: row.get(3)?,
        label: row.get(4)?,
        provider: row.get(5)?,
        model: row.get(6)?,
        status_code: row.get(7)?,
        is_error: row.get(8)?,
        error_message: row.get(9)?,
        usage: TokenUsage {
            input_tokens: row.get(10)?,
            output_tokens: row.get(11)?,
            cached_input_tokens: row.get(12)?,
        },
        pre_snapshot_id: row.get(13)?,
        post_snapshot_id: row.get(14)?,
        injected_fault: row.get(15)?,
        request_fingerprint: row.get(16)?,
    })
}

fn read_exchange(row: &Row<'_>) -> rusqlite::Result<HttpExchange> {
    Ok(HttpExchange {
        step_index: row.get(0)?,
        method: row.get(1)?,
        path_and_query: row.get(2)?,
        upstream_url: row.get(3)?,
        request_headers: read_json(row, 4)?,
        request_body: row.get(5)?,
        request_fingerprint: row.get(6)?,
        response_status: row.get(7)?,
        response_headers: read_json(row, 8)?,
        response_body: row.get(9)?,
        is_sse: row.get(10)?,
        sse_chunks: read_json(row, 11)?,
        duration_ms: row.get(12)?,
    })
}

fn read_snapshot(row: &Row<'_>) -> rusqlite::Result<WorkspaceSnapshot> {
    Ok(WorkspaceSnapshot {
        snapshot_id: row.get(0)?,
        created_at_ms: row.get(1)?,
        root_hash: row.get(2)?,
        file_count: row.get(3)?,
        total_bytes: row.get(4)?,
        entries: Vec::new(),
    })
}

fn read_json<T: DeserializeOwned>(row: &Row<'_>, column: usize) -> rusqlite::Result<T> {
    decode_json(&row.get::<_, String>(column)?, column)
}

fn decode_json<T: DeserializeOwned>(value: &str, column: usize) -> rusqlite::Result<T> {
    serde_json::from_str(value)
        .map_err(|err| rusqlite::Error::FromSqlConversionFailure(column, Type::Text, Box::new(err)))
}

fn encode_headers(headers: &BTreeMap<String, String>) -> Result<String> {
    let public_headers: BTreeMap<_, _> = headers
        .iter()
        .filter(|(name, _)| {
            ![
                "authorization",
                "x-api-key",
                "api-key",
                "cookie",
                "set-cookie",
                "proxy-authorization",
                "x-auth-token",
                "x-goog-api-key",
            ]
            .iter()
            .any(|private| name.eq_ignore_ascii_case(private))
        })
        .collect();
    Ok(serde_json::to_string(&public_headers)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_connections_enable_foreign_keys_and_busy_timeout() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.areplay");
        let created = BundleStore::create(&path)?;
        let reopened = BundleStore::open(&path)?;
        let memory = BundleStore::open_in_memory()?;

        for store in [created, reopened, memory] {
            let foreign_keys: bool =
                store
                    .conn
                    .pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
            let busy_timeout: u64 = store
                .conn
                .pragma_query_value(None, "busy_timeout", |row| row.get(0))?;
            assert!(foreign_keys);
            assert_eq!(busy_timeout, 5000);
        }
        Ok(())
    }
}
