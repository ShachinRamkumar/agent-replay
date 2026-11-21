# agent-replay

`rr`-style deterministic record, $0 offline replay, and counterfactual fault injection for AI coding and terminal agents.

Wrap any agent's HTTP/LLM boundary and workspace into a single content-addressed SQLite `.areplay` bundle — replay trajectories completely offline for **$0**, fork from **Step N** with a swapped model or injected `429`/timeout fault, diff exact divergence and workspace changes, export **OpenTelemetry GenAI (OTLP)** spans, and inspect everything in a zero-dependency interactive HTML viewer.

## Architecture

```mermaid
flowchart LR
    A["AI Agent Process<br/>(OPENAI_BASE_URL / ANTHROPIC_BASE_URL)"] --> P["areplay-proxy<br/>HTTP/1.1 + SSE Capture / Replay / Fork"]
    P -->|Record / Fork >= N| U["Upstream LLM / Tool API"]
    P -->|Offline Replay / Prefix < N| S[".areplay SQLite WAL Bundle<br/>steps · exchanges · SHA-256 blobs"]
    P -->|Redacted Steps + SSE Chunks| S
    W["Workspace Directory"] -->|Pre / Post Content-Addressed Snapshots| S
    S --> D["areplay-core Diff Engine<br/>First Divergence · Token Delta · Unified File Diffs"]
    S --> R["areplay-report<br/>OTLP GenAI Spans · Zero-CDN HTML Viewer"]
```

## Quickstart (Zero API Keys Needed)

```bash
# Build and run the built-in counterfactual demo
cargo run --bin agent-replay -- demo --out-dir demo-output
```

That generates a realistic coding-agent failure (`baseline.areplay`) and a Step-3 counterfactual fork (`forked.areplay` — **37% fewer tokens**, `18,965 → 11,948`, passing tests after honoring `Retry-After`), along with:

- `demo-output/diff.html` — side-by-side interactive counterfactual diff viewer (zero external scripts/CDNs, dark/light theme, `j`/`k` step navigation)
- `demo-output/baseline.html` & `demo-output/forked.html` — single-run trajectory & SSE waterfall viewers
- `demo-output/baseline.otlp.json` — OpenTelemetry GenAI OTLP trace export

Checked-in static previews live in [`docs/demo/diff.html`](docs/demo/diff.html) and [`docs/demo/baseline.html`](docs/demo/baseline.html).

## Core Commands

```bash
# 1. Record an agent run (HTTP/SSE LLM traffic + pre/post workspace snapshots)
agent-replay record \
  --out baseline.areplay \
  --upstream https://api.openai.com \
  --workspace ./my-repo \
  -- your-agent-cmd "fix the rounding bug"

# 2. Replay completely offline ($0 upstream calls, strict request fingerprint check)
agent-replay replay baseline.areplay \
  --out offline-check.areplay \
  --workspace ./my-repo \
  --restore-initial --strict --fast \
  -- your-agent-cmd "fix the rounding bug"

# 3. Fork from Step 3 with a swapped model and/or injected fault
agent-replay fork baseline.areplay \
  --at-step 3 \
  --out forked.areplay \
  --upstream https://api.anthropic.com \
  --workspace ./my-repo \
  --restore-initial \
  --model claude-sonnet-4 \
  --inject-fault http:429@step3 \
  -- your-agent-cmd "fix the rounding bug"

# 4. Inspect, diff, and export OTLP / standalone HTML
agent-replay inspect baseline.areplay
agent-replay diff baseline.areplay forked.areplay --html diff.html
agent-replay export-otel baseline.areplay --out trace.otlp.json
agent-replay export-otel baseline.areplay --endpoint http://localhost:4318/v1/traces
agent-replay export-html baseline.areplay --out baseline.html
```

## Counterfactual Fault Grammar

Pass one or more `--inject-fault` specs to `record`, `replay`, or `fork`:

| Spec | Effect |
| :--- | :--- |
| `http:429@step3` | Returns synthetic HTTP `429` JSON error at Step 3 without hitting upstream |
| `http:503@step2..4` | Returns synthetic HTTP `503` across Steps 2 through 4 |
| `latency:500ms@step2` | Injects 500 ms delay before Step 2 responds |
| `timeout:2000ms@step5` | Stalls 2 s and returns HTTP `504 Gateway Timeout` at Step 5 |
| `drop@step4` | Abruptly closes the TCP connection at Step 4 (recorded for deterministic replay) |
| `model:gpt-5-mini@step3..` | Rewrites top-level JSON `"model"` field from Step 3 onward while preserving original client fingerprint |

## Design Guarantees & Honest Boundaries

- **Secret Redaction by Default:** `Authorization`, `Proxy-Authorization`, `x-api-key`, `api-key`, `Cookie`, `Set-Cookie`, `x-auth-token`, and `x-goog-api-key` are redacted at capture time and stripped before SQLite persistence (and redacted in HTML exports).
- **Content-Addressed Workspace Safety:** `.areplay` bundles store files in a deduplicated SHA-256 `blobs` table, skip symlinks during capture, validate all paths against traversal before touching disk on restore, and exclude `.git`, `target`, `node_modules`, `.venv`, and bundle files.
- **OpenTelemetry GenAI Compliance:** Emits standard OTLP `ExportTraceServiceRequest` JSON with `gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.*`, `http.response.status_code`, and `agent_replay.*` span attributes.
- **Determinism Boundary:** `agent-replay` deterministically seals the **agent-visible HTTP/LLM and workspace-snapshot contract** (OpenAI/Anthropic JSON & SSE streams + workspace state). It does *not* claim kernel-level `rr` syscall replay for arbitrary OS nondeterminism (PIDs, `/dev/urandom`, external network side effects outside the proxy).

## Workspace Crates

- `crates/areplay-types` — Shared serde models, bundle schema version, and `FaultRule` parser
- `crates/areplay-core` — SQLite WAL bundle store (`BundleStore`), workspace snapshot/restore, and step/file divergence diff engine
- `crates/areplay-proxy` — Async `hyper`/`tokio` HTTP/1.1 + SSE capture proxy, offline replay server, and counterfactual fault injector
- `crates/areplay-report` — OpenTelemetry OTLP exporter, zero-CDN interactive HTML viewer, and demo generator
- `cli` — `agent-replay` binary and end-to-end CLI tests

## Docker

```bash
docker build -t agent-replay .
docker run --rm agent-replay --help
docker run --rm -v "$PWD/demo-output:/work/demo-output" agent-replay demo --out-dir /work/demo-output
```

## Development & Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo test --workspace --locked
```

## License

MIT — see [LICENSE](LICENSE).
