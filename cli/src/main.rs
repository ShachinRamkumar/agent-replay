use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow, bail};
use areplay_core::{
    BundleStore, SnapshotOptions, capture_workspace, diff_store_runs, restore_workspace,
};
use areplay_proxy::{ExchangeSink, ProxyConfig, ProxyMode, ProxyServer};
use areplay_report::{
    demo_trajectories, export_otlp_json_string, render_diff_html, render_run_html, send_otlp_http,
};
use areplay_types::{
    BUNDLE_SCHEMA_VERSION, FaultRule, HttpExchange, RunMetadata, Step, TrajectoryBundle,
};
use chrono::Utc;
use clap::{Parser, Subcommand};
use tokio::process::Command;
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(
    name = "agent-replay",
    version,
    about = "Deterministic record, offline replay, and counterfactual fault injection for AI agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Record an agent execution (HTTP/SSE LLM calls + workspace snapshots) into a `.areplay` bundle.
    Record {
        /// Output path for the `.areplay` SQLite bundle.
        #[arg(long, short = 'o')]
        out: PathBuf,
        /// Upstream LLM/API base URL to proxy to (e.g. https://api.openai.com or http://127.0.0.1:8080).
        #[arg(long)]
        upstream: String,
        /// Workspace directory to snapshot before and after execution.
        #[arg(long, default_value = ".")]
        workspace: PathBuf,
        /// Skip workspace snapshotting.
        #[arg(long)]
        no_snapshot: bool,
        /// Fault rule(s) to inject during recording (e.g. `http:429@step3`).
        #[arg(long = "inject-fault")]
        faults: Vec<String>,
        /// Optional notes attached to the recorded run.
        #[arg(long)]
        notes: Option<String>,
        /// Exit with the child command's exit code instead of 0 after saving the bundle.
        #[arg(long)]
        propagate_exit_code: bool,
        /// Command and arguments to execute (after `--`).
        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },

    /// Replay a recorded trajectory completely offline ($0 upstream calls).
    Replay {
        /// Baseline `.areplay` bundle to replay from.
        bundle: PathBuf,
        /// Output path for the new replay `.areplay` bundle.
        #[arg(long, short = 'o')]
        out: PathBuf,
        /// Specific run ID inside the source bundle (defaults to latest run).
        #[arg(long)]
        run_id: Option<String>,
        /// Workspace directory for the replayed command.
        #[arg(long, default_value = ".")]
        workspace: PathBuf,
        /// Restore the baseline's initial workspace snapshot before executing.
        #[arg(long)]
        restore_initial: bool,
        /// Skip workspace snapshotting for the new run.
        #[arg(long)]
        no_snapshot: bool,
        /// Replay SSE streams immediately without recorded inter-chunk delays.
        #[arg(long)]
        fast: bool,
        /// Require exact canonical request fingerprint match at every step.
        #[arg(long)]
        strict: bool,
        /// Fault rule(s) to inject during offline replay.
        #[arg(long = "inject-fault")]
        faults: Vec<String>,
        /// Exit with the child command's exit code.
        #[arg(long)]
        propagate_exit_code: bool,
        /// Command and arguments to execute (after `--`).
        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },

    /// Fork a recorded run from step N: replay steps 1..N offline ($0), then switch to live upstream with optional model swap or fault injection.
    Fork {
        /// Baseline `.areplay` bundle to fork from.
        bundle: PathBuf,
        /// 1-based step index where live/counterfactual execution begins.
        #[arg(long)]
        at_step: u32,
        /// Output path for the forked `.areplay` bundle.
        #[arg(long, short = 'o')]
        out: PathBuf,
        /// Live upstream base URL used from `--at-step` onward.
        #[arg(long)]
        upstream: String,
        /// Specific run ID inside the source bundle (defaults to latest run).
        #[arg(long)]
        run_id: Option<String>,
        /// Workspace directory for the forked command.
        #[arg(long, default_value = ".")]
        workspace: PathBuf,
        /// Restore the baseline's initial workspace snapshot before executing.
        #[arg(long)]
        restore_initial: bool,
        /// Skip workspace snapshotting for the forked run.
        #[arg(long)]
        no_snapshot: bool,
        /// Replay prefix SSE streams immediately without recorded delays.
        #[arg(long)]
        fast_prefix: bool,
        /// Rewrite the JSON `model` field on live requests from `--at-step` onward.
        #[arg(long)]
        model: Option<String>,
        /// Counterfactual fault rule(s), e.g. `http:429@step4`, `latency:500ms@step3`, `drop@step5`.
        #[arg(long = "inject-fault")]
        faults: Vec<String>,
        /// Exit with the child command's exit code.
        #[arg(long)]
        propagate_exit_code: bool,
        /// Command and arguments to execute (after `--`).
        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },

    /// Inspect a `.areplay` bundle (steps, tokens, faults, and workspace changes).
    Inspect {
        /// Path to the `.areplay` bundle.
        bundle: PathBuf,
        /// Specific run ID (defaults to latest run).
        #[arg(long)]
        run_id: Option<String>,
        /// Emit machine-readable JSON instead of a table.
        #[arg(long)]
        json: bool,
    },

    /// Compare two `.areplay` runs and pinpoint exact divergence, token/latency deltas, and file diffs.
    Diff {
        /// Baseline `.areplay` bundle.
        baseline: PathBuf,
        /// Candidate / forked `.areplay` bundle.
        candidate: PathBuf,
        /// Optional run ID inside baseline bundle.
        #[arg(long)]
        baseline_run: Option<String>,
        /// Optional run ID inside candidate bundle.
        #[arg(long)]
        candidate_run: Option<String>,
        /// Emit machine-readable JSON diff report.
        #[arg(long)]
        json: bool,
        /// Also export a standalone interactive side-by-side HTML diff viewer.
        #[arg(long)]
        html: Option<PathBuf>,
    },

    /// Export a run as OpenTelemetry GenAI OTLP JSON (and optionally POST to an OTLP/HTTP collector).
    ExportOtel {
        /// Path to the `.areplay` bundle.
        bundle: PathBuf,
        /// Specific run ID (defaults to latest run).
        #[arg(long)]
        run_id: Option<String>,
        /// Write OTLP JSON to this file instead of stdout.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        /// Optional OTLP/HTTP traces endpoint URL (e.g. http://localhost:4318/v1/traces).
        #[arg(long)]
        endpoint: Option<String>,
        /// Extra HTTP header(s) for `--endpoint` in `Key: Value` format.
        #[arg(long = "header")]
        headers: Vec<String>,
    },

    /// Export a standalone, zero-backend interactive HTML trajectory viewer.
    ExportHtml {
        /// Path to the `.areplay` bundle.
        bundle: PathBuf,
        /// Output `.html` file path.
        #[arg(long, short = 'o')]
        out: PathBuf,
        /// Specific run ID (defaults to latest run).
        #[arg(long)]
        run_id: Option<String>,
    },

    /// Generate realistic baseline + counterfactual fork demo bundles, OTLP JSON, and interactive HTML viewers (zero API keys needed).
    Demo {
        /// Output directory for demo artifacts.
        #[arg(long, short = 'o', default_value = "demo-output")]
        out_dir: PathBuf,
    },
}

struct StoreExchangeSink {
    store: Arc<Mutex<BundleStore>>,
    run_id: String,
}

impl ExchangeSink for StoreExchangeSink {
    fn on_exchange(&self, step: Step, exchange: HttpExchange) -> Result<()> {
        let store = self
            .store
            .lock()
            .map_err(|_| anyhow!("bundle store mutex poisoned"))?;
        store.record_step(&self.run_id, &step)?;
        store.record_exchange(&self.run_id, &exchange)?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<ExitCode> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Record {
            out,
            upstream,
            workspace,
            no_snapshot,
            faults,
            notes,
            propagate_exit_code,
            cmd,
        } => {
            let parsed_faults = parse_faults(&faults)?;
            execute_proxied_run(ProxiedRunRequest {
                out,
                workspace,
                no_snapshot,
                restore_from: None,
                parent_run_id: None,
                forked_from_step: None,
                model_override: None,
                notes,
                propagate_exit_code,
                cmd,
                mode: ProxyMode::Record {
                    upstream_base_url: upstream,
                },
                faults: parsed_faults,
            })
            .await
        }

        Commands::Replay {
            bundle,
            out,
            run_id,
            workspace,
            restore_initial,
            no_snapshot,
            fast,
            strict,
            faults,
            propagate_exit_code,
            cmd,
        } => {
            let parsed_faults = parse_faults(&faults)?;
            let src_store = BundleStore::open(&bundle)?;
            let src_run = resolve_run(&src_store, run_id.as_deref())?;
            let recorded = src_store.get_exchanges(&src_run.run_id)?;
            let restore_from = if restore_initial {
                Some((bundle.clone(), src_run.run_id.clone()))
            } else {
                None
            };
            drop(src_store);

            let code = execute_proxied_run(ProxiedRunRequest {
                out: out.clone(),
                workspace,
                no_snapshot,
                restore_from,
                parent_run_id: Some(src_run.run_id.clone()),
                forked_from_step: None,
                model_override: None,
                notes: Some(format!("Offline replay of {}", src_run.run_id)),
                propagate_exit_code,
                cmd,
                mode: ProxyMode::OfflineReplay {
                    recorded,
                    fast,
                    strict_fingerprint: strict,
                },
                faults: parsed_faults,
            })
            .await?;

            let base_store = BundleStore::open(&bundle)?;
            let replay_store = BundleStore::open(&out)?;
            let replay_run = resolve_run(&replay_store, None)?;
            let report = diff_store_runs(
                &base_store,
                &src_run.run_id,
                &replay_store,
                &replay_run.run_id,
            )?;
            println!(
                "Replay diff vs baseline: first_divergence={:?}, token_delta={:+}, workspace_changes={}",
                report.first_divergence_step,
                report.token_delta,
                report.workspace_diffs.len()
            );
            Ok(code)
        }

        Commands::Fork {
            bundle,
            at_step,
            out,
            upstream,
            run_id,
            workspace,
            restore_initial,
            no_snapshot,
            fast_prefix,
            model,
            faults,
            propagate_exit_code,
            cmd,
        } => {
            if at_step == 0 {
                bail!("--at-step must be >= 1");
            }
            let parsed_faults = parse_faults(&faults)?;
            let src_store = BundleStore::open(&bundle)?;
            let src_run = resolve_run(&src_store, run_id.as_deref())?;
            let recorded = src_store.get_exchanges(&src_run.run_id)?;
            let restore_from = if restore_initial {
                Some((bundle.clone(), src_run.run_id.clone()))
            } else {
                None
            };
            drop(src_store);

            let code = execute_proxied_run(ProxiedRunRequest {
                out: out.clone(),
                workspace,
                no_snapshot,
                restore_from,
                parent_run_id: Some(src_run.run_id.clone()),
                forked_from_step: Some(at_step),
                model_override: model.clone(),
                notes: Some(format!(
                    "Counterfactual fork of {} at step {}",
                    src_run.run_id, at_step
                )),
                propagate_exit_code,
                cmd,
                mode: ProxyMode::CounterfactualFork {
                    upstream_base_url: upstream,
                    recorded,
                    fork_at_step: at_step,
                    fast_prefix,
                    model_override: model,
                    faults: parsed_faults.clone(),
                },
                faults: Vec::new(),
            })
            .await?;

            let base_store = BundleStore::open(&bundle)?;
            let fork_store = BundleStore::open(&out)?;
            let fork_run = resolve_run(&fork_store, None)?;
            let report =
                diff_store_runs(&base_store, &src_run.run_id, &fork_store, &fork_run.run_id)?;
            println!(
                "Fork diff vs baseline: first_divergence={:?}, token_delta={:+}, duration_delta_ms={:+}",
                report.first_divergence_step, report.token_delta, report.duration_delta_ms
            );
            Ok(code)
        }

        Commands::Inspect {
            bundle,
            run_id,
            json,
        } => {
            let store = BundleStore::open(&bundle)?;
            let run = resolve_run(&store, run_id.as_deref())?;
            let exported = store.export_bundle(&run.run_id)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&exported)?);
            } else {
                print_inspect(&exported);
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::Diff {
            baseline,
            candidate,
            baseline_run,
            candidate_run,
            json,
            html,
        } => {
            let store_a = BundleStore::open(&baseline)?;
            let store_b = BundleStore::open(&candidate)?;
            let run_a = resolve_run(&store_a, baseline_run.as_deref())?;
            let run_b = resolve_run(&store_b, candidate_run.as_deref())?;
            let report = diff_store_runs(&store_a, &run_a.run_id, &store_b, &run_b.run_id)?;

            if let Some(html_path) = html {
                let bundle_a = store_a.export_bundle(&run_a.run_id)?;
                let bundle_b = store_b.export_bundle(&run_b.run_id)?;
                let rendered = render_diff_html(&bundle_a, &bundle_b, &report)?;
                write_file_with_parents(&html_path, rendered.as_bytes())?;
                eprintln!("Wrote interactive diff viewer to {}", html_path.display());
            }

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Diff: {} (baseline) -> {} (candidate)",
                    report.baseline_run_id, report.candidate_run_id
                );
                println!("  First divergence : {:?}", report.first_divergence_step);
                println!(
                    "  Steps            : {} -> {}",
                    report.baseline_total_steps, report.candidate_total_steps
                );
                println!(
                    "  Tokens           : {} -> {} ({:+})",
                    report.baseline_total_tokens, report.candidate_total_tokens, report.token_delta
                );
                println!(
                    "  Duration (ms)    : {} -> {} ({:+})",
                    report.baseline_duration_ms,
                    report.candidate_duration_ms,
                    report.duration_delta_ms
                );
                println!("  Workspace diffs  : {}", report.workspace_diffs.len());
                for step in &report.step_diffs {
                    let marker = if step.diverged { "!" } else { "=" };
                    let reason = step.divergence_reason.as_deref().unwrap_or("identical");
                    println!(
                        "  [{marker}] step {:>2} | status {:?} -> {:?} | tokens {} -> {} | {}",
                        step.step_index,
                        step.baseline_status,
                        step.candidate_status,
                        step.baseline_tokens,
                        step.candidate_tokens,
                        reason
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::ExportOtel {
            bundle,
            run_id,
            out,
            endpoint,
            headers,
        } => {
            let store = BundleStore::open(&bundle)?;
            let run = resolve_run(&store, run_id.as_deref())?;
            let exported = store.export_bundle(&run.run_id)?;
            let otlp_json = export_otlp_json_string(&exported)?;

            if let Some(out_path) = out {
                write_file_with_parents(&out_path, otlp_json.as_bytes())?;
                eprintln!("Wrote OTLP trace JSON to {}", out_path.display());
            } else if endpoint.is_none() {
                println!("{otlp_json}");
            }

            if let Some(url) = endpoint {
                let parsed_headers = parse_headers(&headers)?;
                let status = send_otlp_http(&exported, &url, &parsed_headers).await?;
                println!("POST {url} -> HTTP {status}");
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::ExportHtml {
            bundle,
            out,
            run_id,
        } => {
            let store = BundleStore::open(&bundle)?;
            let run = resolve_run(&store, run_id.as_deref())?;
            let exported = store.export_bundle(&run.run_id)?;
            let rendered = render_run_html(&exported)?;
            write_file_with_parents(&out, rendered.as_bytes())?;
            println!("Wrote interactive run viewer to {}", out.display());
            Ok(ExitCode::SUCCESS)
        }

        Commands::Demo { out_dir } => {
            fs::create_dir_all(&out_dir)
                .with_context(|| format!("create demo directory {}", out_dir.display()))?;
            let demo = demo_trajectories();

            let baseline_bundle = out_dir.join("baseline.areplay");
            let forked_bundle = out_dir.join("forked.areplay");
            remove_bundle_files(&baseline_bundle)?;
            remove_bundle_files(&forked_bundle)?;

            let store_a = BundleStore::create(&baseline_bundle)?;
            store_a.import_bundle(&demo.baseline)?;
            let store_b = BundleStore::create(&forked_bundle)?;
            store_b.import_bundle(&demo.forked)?;

            let baseline_html = out_dir.join("baseline.html");
            let forked_html = out_dir.join("forked.html");
            let diff_html = out_dir.join("diff.html");
            let otlp_path = out_dir.join("baseline.otlp.json");

            fs::write(&baseline_html, render_run_html(&demo.baseline)?)?;
            fs::write(&forked_html, render_run_html(&demo.forked)?)?;
            fs::write(
                &diff_html,
                render_diff_html(&demo.baseline, &demo.forked, &demo.diff)?,
            )?;
            fs::write(&otlp_path, export_otlp_json_string(&demo.baseline)?)?;

            println!("Generated demo artifacts in {}:", out_dir.display());
            println!("  Baseline bundle : {}", baseline_bundle.display());
            println!("  Forked bundle   : {}", forked_bundle.display());
            println!("  Diff viewer     : {}", diff_html.display());
            println!("  Baseline viewer : {}", baseline_html.display());
            println!("  Forked viewer   : {}", forked_html.display());
            println!("  OTLP JSON       : {}", otlp_path.display());
            println!(
                "  Summary         : first_divergence=step {:?}, tokens {} -> {} ({:+})",
                demo.diff.first_divergence_step,
                demo.diff.baseline_total_tokens,
                demo.diff.candidate_total_tokens,
                demo.diff.token_delta
            );
            Ok(ExitCode::SUCCESS)
        }
    }
}

struct ProxiedRunRequest {
    out: PathBuf,
    workspace: PathBuf,
    no_snapshot: bool,
    restore_from: Option<(PathBuf, String)>,
    parent_run_id: Option<String>,
    forked_from_step: Option<u32>,
    model_override: Option<String>,
    notes: Option<String>,
    propagate_exit_code: bool,
    cmd: Vec<String>,
    mode: ProxyMode,
    faults: Vec<FaultRule>,
}

async fn execute_proxied_run(req: ProxiedRunRequest) -> Result<ExitCode> {
    if let Some(parent) = req.out.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("create parent directory {}", parent.display()))?;
    }
    remove_bundle_files(&req.out)?;

    let workspace_abs = req
        .workspace
        .canonicalize()
        .with_context(|| format!("resolve workspace {}", req.workspace.display()))?;

    let snapshot_opts = SnapshotOptions::default();

    if let Some((src_bundle, src_run_id)) = &req.restore_from {
        let src_store = BundleStore::open(src_bundle)?;
        let snapshots = src_store.list_snapshots(src_run_id)?;
        let initial = snapshots
            .first()
            .ok_or_else(|| anyhow!("source run {src_run_id} has no initial snapshot to restore"))?;
        restore_workspace(
            &src_store,
            &initial.snapshot_id,
            &workspace_abs,
            &snapshot_opts,
        )?;
    }

    let run_id = format!("run-{}", Uuid::new_v4().simple());
    let created_at_ms = Utc::now().timestamp_millis();

    let mut env_pins = BTreeMap::new();
    env_pins.insert("TZ".to_string(), "UTC".to_string());
    env_pins.insert("LC_ALL".to_string(), "C".to_string());

    let metadata = RunMetadata {
        run_id: run_id.clone(),
        schema_version: BUNDLE_SCHEMA_VERSION,
        created_at_ms,
        finished_at_ms: None,
        command: req.cmd.clone(),
        workspace_root: workspace_abs.display().to_string(),
        exit_code: None,
        parent_run_id: req.parent_run_id,
        forked_from_step: req.forked_from_step,
        model_override: req.model_override,
        notes: req.notes,
        env_pins: env_pins.clone(),
    };

    let store = Arc::new(Mutex::new(BundleStore::create(&req.out)?));
    {
        let guard = store
            .lock()
            .map_err(|_| anyhow!("bundle store mutex poisoned"))?;
        guard.insert_run(&metadata)?;
        if !req.no_snapshot {
            capture_workspace(&guard, &run_id, &workspace_abs, &snapshot_opts)?;
        }
    }

    let sink = Arc::new(StoreExchangeSink {
        store: Arc::clone(&store),
        run_id: run_id.clone(),
    });
    let bind_addr: SocketAddr = "127.0.0.1:0".parse()?;
    let proxy = ProxyServer::start(
        ProxyConfig {
            bind_addr,
            mode: req.mode,
            faults: req.faults,
        },
        sink,
    )
    .await?;

    let proxy_url = proxy.base_url();
    let program = &req.cmd[0];
    let args = &req.cmd[1..];

    let mut child = Command::new(program);
    child
        .args(args)
        .current_dir(&workspace_abs)
        .env("OPENAI_BASE_URL", &proxy_url)
        .env("ANTHROPIC_BASE_URL", &proxy_url)
        .env("AGENT_REPLAY_PROXY_URL", &proxy_url)
        .env("AGENT_REPLAY_RUN_ID", &run_id);
    for (k, v) in &env_pins {
        child.env(k, v);
    }

    let status = child
        .status()
        .await
        .with_context(|| format!("spawn command '{program}'"))?;
    let exit_code = status.code();

    proxy.shutdown().await?;

    let finished_at_ms = Utc::now().timestamp_millis();
    let exported = {
        let guard = store
            .lock()
            .map_err(|_| anyhow!("bundle store mutex poisoned"))?;
        if !req.no_snapshot {
            capture_workspace(&guard, &run_id, &workspace_abs, &snapshot_opts)?;
        }
        guard.finish_run(&run_id, finished_at_ms, exit_code)?;
        guard.export_bundle(&run_id)?
    };

    let total_tokens: u64 = exported.steps.iter().map(|s| s.usage.total()).sum();
    println!(
        "Saved {} | run_id={} | steps={} | tokens={} | exit_code={:?} | workspace_changes={}",
        req.out.display(),
        exported.run.run_id,
        exported.steps.len(),
        total_tokens,
        exported.run.exit_code,
        exported.final_workspace_diffs.len()
    );

    if req.propagate_exit_code
        && let Some(code) = exit_code
        && code != 0
    {
        return Ok(ExitCode::from(u8::try_from(code).unwrap_or(1)));
    }
    Ok(ExitCode::SUCCESS)
}

fn resolve_run(store: &BundleStore, run_id: Option<&str>) -> Result<RunMetadata> {
    match run_id {
        Some(id) => store
            .get_run(id)?
            .ok_or_else(|| anyhow!("run '{id}' not found in bundle")),
        None => store
            .latest_run()?
            .ok_or_else(|| anyhow!("bundle contains no recorded runs")),
    }
}

fn parse_faults(raw: &[String]) -> Result<Vec<FaultRule>> {
    raw.iter()
        .map(|s| FaultRule::parse(s).map_err(|e| anyhow!("{e}")))
        .collect()
}

fn parse_headers(raw: &[String]) -> Result<Vec<(String, String)>> {
    let mut out = Vec::with_capacity(raw.len());
    for item in raw {
        let (k, v) = item
            .split_once(':')
            .ok_or_else(|| anyhow!("invalid header '{item}': expected 'Key: Value'"))?;
        out.push((k.trim().to_string(), v.trim().to_string()));
    }
    Ok(out)
}

fn remove_bundle_files(path: &Path) -> Result<()> {
    for suffix in ["", "-wal", "-shm"] {
        let candidate = if suffix.is_empty() {
            path.to_path_buf()
        } else {
            let mut os = path.as_os_str().to_os_string();
            os.push(suffix);
            PathBuf::from(os)
        };
        if candidate.exists() {
            fs::remove_file(&candidate)
                .with_context(|| format!("remove existing file {}", candidate.display()))?;
        }
    }
    Ok(())
}

fn write_file_with_parents(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("create directory {}", parent.display()))?;
    }
    fs::write(path, bytes).with_context(|| format!("write {}", path.display()))
}

fn print_inspect(bundle: &TrajectoryBundle) {
    let total_tokens: u64 = bundle.steps.iter().map(|s| s.usage.total()).sum();
    let total_duration_ms: u64 = bundle.steps.iter().map(|s| s.duration_ms).sum();
    println!("Run ID      : {}", bundle.run.run_id);
    println!("Command     : {}", bundle.run.command.join(" "));
    println!("Exit Code   : {:?}", bundle.run.exit_code);
    if let Some(parent) = &bundle.run.parent_run_id {
        println!(
            "Forked From : {} (step {:?})",
            parent, bundle.run.forked_from_step
        );
    }
    println!(
        "Totals      : {} steps | {} tokens | {} ms | {} snapshots | {} file diffs",
        bundle.steps.len(),
        total_tokens,
        total_duration_ms,
        bundle.snapshots.len(),
        bundle.final_workspace_diffs.len()
    );
    for step in &bundle.steps {
        let status = step
            .status_code
            .map(|c| c.to_string())
            .unwrap_or_else(|| "-".to_string());
        let model = step.model.as_deref().unwrap_or("-");
        let fault = step.injected_fault.as_deref().unwrap_or("");
        println!(
            "  #{:<2} {:<14} status={:<4} {:>5}ms {:>6}tok model={} {} {}",
            step.step_index,
            format!("{:?}", step.kind),
            status,
            step.duration_ms,
            step.usage.total(),
            model,
            step.label,
            if fault.is_empty() {
                String::new()
            } else {
                format!("[FAULT: {fault}]")
            }
        );
    }
}
