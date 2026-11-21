use std::fs;
use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use http::{Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_agent-replay")
}

async fn start_mock_upstream() -> (SocketAddr, Arc<AtomicUsize>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let hits_req = Arc::clone(&hits_clone);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: http::Request<Incoming>| {
                            let hits_inner = Arc::clone(&hits_req);
                            async move {
                                let step_n = hits_inner.fetch_add(1, Ordering::SeqCst) + 1;
                                let body_bytes = req.into_body().collect().await.unwrap().to_bytes();
                                let parsed: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                                let model = parsed.get("model").and_then(|v| v.as_str()).unwrap_or("gpt-5");
                                let payload = serde_json::json!({
                                    "id": format!("chatcmpl-{step_n}"),
                                    "model": model,
                                    "choices": [{"message": {"role": "assistant", "content": format!("ok-step-{step_n}-model-{model}")}}],
                                    "usage": {"prompt_tokens": 120, "completion_tokens": 30}
                                });
                                let resp = Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(payload.to_string())))
                                    .unwrap();
                                Ok::<_, hyper::Error>(resp)
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(io, svc).await;
                    });
                }
            }
        }
    });

    (addr, hits, shutdown_tx)
}

#[test]
fn demo_generates_bundles_otlp_and_html_viewers() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().join("demo");

    let output = Command::new(bin_path())
        .args(["demo", "--out-dir", out_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "demo failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(out_dir.join("baseline.areplay").exists());
    assert!(out_dir.join("forked.areplay").exists());
    assert!(out_dir.join("baseline.html").exists());
    assert!(out_dir.join("forked.html").exists());
    assert!(out_dir.join("diff.html").exists());
    assert!(out_dir.join("baseline.otlp.json").exists());

    let diff_out = Command::new(bin_path())
        .args([
            "diff",
            out_dir.join("baseline.areplay").to_str().unwrap(),
            out_dir.join("forked.areplay").to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    let diff_json: Value = serde_json::from_slice(&diff_out.stdout).unwrap();
    assert_eq!(diff_json["first_divergence_step"], 3);
    assert!(diff_json["token_delta"].as_i64().unwrap() < 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_offline_replay_fork_fault_and_export_e2e() {
    let tmp = TempDir::new().unwrap();
    let workspace = tmp.path().join("workspace");
    fs::create_dir_all(&workspace).unwrap();
    fs::write(workspace.join("notes.txt"), "initial\n").unwrap();

    // Small self-contained Python agent script that makes 2 LLM requests through OPENAI_BASE_URL
    // and writes the second response status into `result.txt`.
    let agent_script = tmp.path().join("agent.py");
    fs::write(
        &agent_script,
        r#"
import json, os, urllib.request, urllib.error

base = os.environ["OPENAI_BASE_URL"].rstrip("/")
def call(step, prompt):
    req = urllib.request.Request(
        f"{base}/v1/chat/completions",
        data=json.dumps({"model": "gpt-5", "messages": [{"role": "user", "content": prompt}]}).encode(),
        headers={"Content-Type": "application/json", "x-api-key": "sk-secret-test-key"},
        method="POST",
    )
    req.add_unredirected_header("Authorization", "Bearer sk-secret-test-key")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())

s1, b1 = call(1, "plan the edit")
s2, b2 = call(2, "apply the edit")
with open("result.txt", "w") as f:
    f.write(f"s1={s1} s2={s2} m2={b2.get('model', 'err')}\n")
"#,
    )
    .unwrap();

    let (upstream_addr, hits, shutdown_tx) = start_mock_upstream().await;
    let upstream_url = format!("http://{upstream_addr}");
    let recorded_bundle = tmp.path().join("recorded.areplay");

    // 1. RECORD
    let rec = Command::new(bin_path())
        .args([
            "record",
            "--out",
            recorded_bundle.to_str().unwrap(),
            "--upstream",
            &upstream_url,
            "--workspace",
            workspace.to_str().unwrap(),
            "--",
            "python3",
            agent_script.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        rec.status.success(),
        "record failed: {}",
        String::from_utf8_lossy(&rec.stderr)
    );
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert_eq!(
        fs::read_to_string(workspace.join("result.txt")).unwrap(),
        "s1=200 s2=200 m2=gpt-5\n"
    );

    // Verify redaction via `inspect --json`
    let inspect_out = Command::new(bin_path())
        .args(["inspect", recorded_bundle.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(inspect_out.status.success());
    let inspect_str = String::from_utf8(inspect_out.stdout).unwrap();
    assert!(!inspect_str.contains("sk-secret-test-key"));
    let inspect_json: Value = serde_json::from_str(&inspect_str).unwrap();
    let req_headers = inspect_json["exchanges"][0]["request_headers"]
        .as_object()
        .unwrap();
    assert!(!req_headers.contains_key("authorization"));
    assert!(!req_headers.contains_key("x-api-key"));

    // 2. FORK AT STEP 2 WITH FAULT INJECTION (step 1 replays offline = 0 upstream hits, step 2 returns synthetic 429)
    let hits_before_fork = hits.load(Ordering::SeqCst);
    let forked_bundle = tmp.path().join("forked.areplay");
    let fork = Command::new(bin_path())
        .args([
            "fork",
            recorded_bundle.to_str().unwrap(),
            "--at-step",
            "2",
            "--out",
            forked_bundle.to_str().unwrap(),
            "--upstream",
            &upstream_url,
            "--workspace",
            workspace.to_str().unwrap(),
            "--restore-initial",
            "--inject-fault",
            "http:429@step2",
            "--",
            "python3",
            agent_script.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        fork.status.success(),
        "fork failed: {}",
        String::from_utf8_lossy(&fork.stderr)
    );
    // Step 1 served offline, step 2 intercepted by synthetic 429 -> ZERO upstream calls!
    assert_eq!(hits.load(Ordering::SeqCst), hits_before_fork);
    assert_eq!(
        fs::read_to_string(workspace.join("result.txt")).unwrap(),
        "s1=200 s2=429 m2=err\n"
    );

    // 3. SHUT DOWN UPSTREAM COMPLETELY AND VERIFY OFFLINE REPLAY ($0)
    let _ = shutdown_tx.send(());
    let replay_bundle = tmp.path().join("replay.areplay");
    let replay = Command::new(bin_path())
        .args([
            "replay",
            recorded_bundle.to_str().unwrap(),
            "--out",
            replay_bundle.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
            "--restore-initial",
            "--strict",
            "--fast",
            "--",
            "python3",
            agent_script.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        replay.status.success(),
        "offline replay failed: {}",
        String::from_utf8_lossy(&replay.stderr)
    );
    assert_eq!(
        fs::read_to_string(workspace.join("result.txt")).unwrap(),
        "s1=200 s2=200 m2=gpt-5\n"
    );

    // 4. DIFF + HTML + OTEL EXPORT
    let diff_html = tmp.path().join("diff.html");
    let diff = Command::new(bin_path())
        .args([
            "diff",
            recorded_bundle.to_str().unwrap(),
            forked_bundle.to_str().unwrap(),
            "--json",
            "--html",
            diff_html.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(diff.status.success());
    let diff_json: Value = serde_json::from_slice(&diff.stdout).unwrap();
    assert_eq!(diff_json["first_divergence_step"], 2);
    assert!(diff_html.exists());

    let otel_path = tmp.path().join("trace.otlp.json");
    let otel = Command::new(bin_path())
        .args([
            "export-otel",
            recorded_bundle.to_str().unwrap(),
            "--out",
            otel_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(otel.status.success());
    let otel_json: Value = serde_json::from_str(&fs::read_to_string(&otel_path).unwrap()).unwrap();
    assert!(otel_json["resourceSpans"].is_array());
}
