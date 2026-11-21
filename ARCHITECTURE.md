# agent-replay Architecture & Workspace Contract

`agent-replay` is a deterministic record, offline-replay, and counterfactual fault-injection harness for AI coding and terminal agents.

## Workspace Crates (Strict Ownership Boundaries)

1. **`crates/areplay-types`** *(Frozen shared contract)*
   - Canonical serde structs: `RunMetadata`, `Step`, `StepKind`, `TokenUsage`, `HttpExchange`, `SseChunk`, `WorkspaceSnapshot`, `FileSnapshotEntry`, `FileDiff`, `StepDiff`, `DiffReport`, `TrajectoryBundle`, `FaultRule`, `FaultAction`.
2. **`crates/areplay-core`**
   - SQLite `.areplay` bundle store (`BundleStore`) using `rusqlite` (`bundled`), WAL mode, content-addressed `blobs(sha256 PRIMARY KEY, data BLOB)`, `runs`, `steps`, `http_exchanges`, `snapshots`, `snapshot_entries`.
   - Workspace snapshot & restore engine (fast copy / APFS `clonefile` on macOS when applicable, ignores `.git`, `target`, `node_modules`, `.venv`, `*.areplay`), SHA-256 content addressing, and unified diffs (`similar`).
   - Run diff engine (`diff_runs`) computing first divergence step, per-step token/status/model/latency deltas, and final workspace file diffs.
3. **`crates/areplay-proxy`**
   - Local async HTTP/1.1 + SSE streaming reverse proxy (`tokio` + `hyper` + `reqwest`) with three modes:
     - **Record:** forwards to upstream (`OPENAI_BASE_URL` / `ANTHROPIC_BASE_URL` / generic), preserves streaming SSE chunks with relative `offset_ms`, redacts sensitive auth headers (`authorization`, `x-api-key`, `cookie`, `set-cookie`, `proxy-authorization`), extracts provider/model/token usage, computes deterministic canonical `request_fingerprint`, and streams completed exchanges into an injected sink/callback.
     - **Offline Replay:** serves recorded responses ($0, zero upstream network!) matched by step sequence or canonical `request_fingerprint`, supporting both instant (`fast = true`) and paced SSE replay.
     - **Counterfactual Fork:** serves offline recorded exchanges for steps `1..fork_step`, then forwards to live upstream from `fork_step` onward while applying `FaultRule`s (`http:429@stepN`, `latency:500ms@stepN`, `timeout:2000ms@stepN`, `drop@stepN`, `model:<name>@stepN..`).
4. **`crates/areplay-report`**
   - **OpenTelemetry GenAI Span Exporter:** emits standard OTLP `ExportTraceServiceRequest` JSON (`gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `agent_replay.step.index`, `agent_replay.fault.injected`, `agent_replay.snapshot.root_hash`) plus async OTLP/HTTP POST delivery.
   - **Zero-Backend Interactive HTML Viewer:** single self-contained HTML output (zero external CDN dependencies) for both single-run trajectory inspection (`render_run_html`) and side-by-side counterfactual fork diffs (`render_diff_html`) with dark/light toggle, keyboard step navigation (`j`/`k`), HTTP/SSE inspector, unified file diff viewer, and timing waterfall.
   - **Demo Bundle Generator:** deterministic realistic baseline vs. forked counterfactual pair (`demo_trajectories()`) for instant zero-credential evaluation.

## Security & Determinism Boundaries

- **Redaction:** Never persist raw API keys, bearer tokens, or cookies in `.areplay` bundles or HTML/OTel exports.
- **Honest Determinism Scope:** `agent-replay` seals the *agent-visible HTTP/LLM and workspace-snapshot contract* (not kernel-level `rr` syscall replay for arbitrary nondeterministic shell commands).
- **Git Hygiene:** Zero AI attribution or `Co-Authored-By` trailers anywhere in commits, code, or docs.
