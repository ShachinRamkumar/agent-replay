"use strict";

const byId = (id) => document.getElementById(id);
const report = JSON.parse(byId("report-data").textContent);
const comparison = Boolean(report.diff);
const timeline = byId("timeline");
const inspector = byId("inspector");
const prev = byId("step-prev");
const next = byId("step-next");
const tabInspector = byId("tab-inspector");
const tabFiles = byId("tab-files");
const panelInspector = byId("panel-inspector");
const panelFiles = byId("panel-files");
const stepButtons = [];
let selected = -1;

function el(tag, className, ...children) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...children.filter((child) => child != null && child !== false));
  return node;
}

const count = new Intl.NumberFormat();
const number = (value) => count.format(value);
const signed = (value) => value < 0 ? `−${number(-value)}` : value > 0 ? `+${number(value)}` : "0";
const time = (ms) => ms < 1000 ? `${number(ms)} ms` : `${(ms / 1000).toLocaleString(undefined, { maximumFractionDigits: 2 })} s`;
const signedTime = (ms) => ms < 0 ? `−${time(-ms)}` : ms > 0 ? `+${time(ms)}` : time(0);
const badge = (text, tone = "") => el("span", `badge ${tone}`.trim(), text);
const empty = (text) => el("p", "empty", text);
const exitBadge = (code) => code == null ? badge("Unknown") : badge(`Exit ${code}`, code ? "error" : "ok");
const kinds = {
  llm_call: "LLM call",
  tool_http_call: "HTTP tool",
  shell_command: "Shell",
  workspace_snapshot: "Snapshot",
  fault_injected: "Fault",
};
const kindName = (step) => kinds[step.kind] ?? step.kind;
const label = (step) => step.label || kindName(step);
const failed = (step) => step.is_error || step.status_code >= 400;
const faulted = (step) => Boolean(step.injected_fault) || step.kind === "fault_injected";
const tokenCount = (step) => step.usage.input_tokens + step.usage.output_tokens;
const stepTone = (step) => faulted(step) ? "fault" : failed(step) ? "error" : "";
const faultBadge = (step) => faulted(step) ? badge(step.injected_fault || "Injected fault", "fault") : null;

function command(run) {
  if (!run.command.length) return null;
  const commandLine = run.command.map((arg) => /[^a-zA-Z0-9_/.=:-]|^$/.test(arg) ? JSON.stringify(arg) : arg);
  const prompt = el("span", "prompt", "$");
  prompt.setAttribute("aria-hidden", "true");
  return el("div", "command-strip", prompt, el("code", "", commandLine.join(" ")));
}

function metric(name, value, detail) {
  return el("dl", "metric", el("dt", "", name), el("dd", "", value), detail && el("dd", "metric-detail", detail));
}

function deltaBadge(delta, base, unit) {
  const percent = base > 0 ? Math.round(delta / base * 100) : null;
  const text = percent == null
    ? unit === "time" ? signedTime(delta) : signed(delta)
    : `${signed(percent)}%`;
  return badge(text, delta < 0 ? "ok" : delta > 0 ? "error" : "");
}

function runSummary(run) {
  byId("page-title").textContent = "Trajectory";
  const detailsWrap = byId("run-details");
  detailsWrap.append(el("code", "run-id", run.run_id));
  if (run.parent_run_id != null || run.forked_from_step != null) {
    const at = run.forked_from_step == null ? "" : ` @ step ${run.forked_from_step}`;
    detailsWrap.append(badge(`fork${at}`, "fork"));
  }
  if (run.model_override) detailsWrap.append(badge(run.model_override, "fork"));
  const cmd = command(run);
  if (cmd) byId("command-bar").append(cmd);

  const usage = run.steps.reduce((sum, step) => {
    sum.input += step.usage.input_tokens;
    sum.output += step.usage.output_tokens;
    sum.cached += step.usage.cached_input_tokens;
    return sum;
  }, { input: 0, output: 0, cached: 0 });
  byId("metrics").append(
    metric("Exit code", exitBadge(run.exit_code)),
    metric("Steps", number(run.steps.length)),
    metric("Tokens", number(usage.input + usage.output), `${number(usage.input)} in · ${number(usage.output)} out · ${number(usage.cached)} cached`),
    metric("Duration", time(run.duration_ms)),
    metric("Faults", number(run.steps.filter(faulted).length)),
  );
}

function diffSummary({ baseline, candidate, diff }) {
  byId("page-title").textContent = "Run comparison";
  const detailsWrap = byId("run-details");
  detailsWrap.append(
    el("code", "run-id", baseline.run_id),
    el("span", "muted", "→"),
    el("code", "run-id", candidate.run_id),
    candidate.model_override && badge(candidate.model_override, "fork"),
  );

  const cmd = command(baseline);
  if (cmd) byId("command-bar").append(cmd);

  const divergence = diff.step_diffs.find((row) => row.step_index === diff.first_divergence_step);
  const title = diff.first_divergence_step == null ? "No divergence recorded" : `First divergence · Step ${diff.first_divergence_step}`;
  byId("divergence-slot").append(
    el("div", "divergence", el("span", "dot amber"), el("strong", "", title), divergence?.divergence_reason && el("span", "divergence-reason", divergence.divergence_reason)),
  );

  byId("metrics").append(
    metric("Token delta", deltaBadge(diff.token_delta, diff.baseline_total_tokens, "tokens"),
      `${number(diff.baseline_total_tokens)} → ${number(diff.candidate_total_tokens)}`),
    metric("Latency delta", deltaBadge(diff.duration_delta_ms, diff.baseline_duration_ms, "time"),
      `${time(diff.baseline_duration_ms)} → ${time(diff.candidate_duration_ms)}`),
    metric("Baseline → fork exit code",
      el("span", "exit-pair", exitBadge(baseline.exit_code), "→", exitBadge(candidate.exit_code))),
    metric("Steps", `${number(diff.baseline_total_steps)} → ${number(diff.candidate_total_steps)}`),
  );
}

function makeStepButton(position, className) {
  const button = el("button", className);
  button.type = "button";
  button.setAttribute("aria-pressed", "false");
  button.addEventListener("click", () => select(position));
  stepButtons.push(button);
  return button;
}

function waterfallRail(run) {
  if (!run.steps.length) {
    timeline.append(empty("No steps were recorded."));
    return;
  }
  const total = Math.max(1, run.duration_ms);
  run.steps.forEach((step, position) => {
    const elapsed = step.started_at_ms - run.start_ms;
    const tone = stepTone(step);
    const button = makeStepButton(position, `rail-row ${tone}`.trim());
    const bar = el("span", `mini-bar ${step.kind} ${tone}`.trim());
    bar.style.setProperty("--start", `${elapsed / total * 100}%`);
    bar.style.setProperty("--width", `${Math.max(1.5, step.duration_ms / total * 100)}%`);
    const meta = [
      step.model ?? kindName(step),
      step.status_code == null ? null : `HTTP ${step.status_code}`,
      tokenCount(step) ? `${number(tokenCount(step))} tok` : null,
    ].filter(Boolean).join(" · ");

    button.append(
      el("div", "rail-row-top",
        el("span", "step-num mono", `#${step.step_index}`),
        el("span", "rail-row-title", label(step)),
        el("span", "rail-row-time mono", time(step.duration_ms)),
      ),
      el("div", "rail-row-meta",
        el("span", "muted mono", meta),
        faultBadge(step),
      ),
      el("div", "mini-track", bar),
    );
    timeline.append(button);
  });
}

function comparisonRows({ baseline, candidate, diff }) {
  const baseSteps = new Map(baseline.steps.map((step) => [step.step_index, step]));
  const forkSteps = new Map(candidate.steps.map((step) => [step.step_index, step]));
  const stepDiffs = new Map(diff.step_diffs.map((step) => [step.step_index, step]));
  const indices = new Set([...baseSteps.keys(), ...forkSteps.keys(), ...stepDiffs.keys()]);
  return [...indices].sort((a, b) => a - b).map((index) => ({
    index, baseline: baseSteps.get(index), candidate: forkSteps.get(index),
    change: stepDiffs.get(index), first: index === diff.first_divergence_step,
  }));
}

function comparisonRail(rows) {
  if (!rows.length) {
    timeline.append(empty("No steps were recorded."));
    return;
  }
  rows.forEach((entry, position) => {
    const change = entry.change;
    const cls = `rail-row${entry.first ? " first" : change?.diverged ? " diverged" : ""}`;
    const button = makeStepButton(position, cls);
    button.setAttribute("aria-label", `Inspect step ${entry.index}`);

    const primaryStep = entry.candidate ?? entry.baseline;
    const titleText = primaryStep ? label(primaryStep) : `Step ${entry.index}`;
    const statusTag = entry.first
      ? badge("Divergence", "first")
      : !entry.candidate
        ? badge("Removed", "error")
        : !entry.baseline
          ? badge("Added", "ok")
          : change?.diverged
            ? badge("Changed")
            : el("span", "rail-same", "Same");

    const baseMeta = entry.baseline
      ? `${entry.baseline.model ?? kindName(entry.baseline)} · ${time(entry.baseline.duration_ms)}`
      : "—";
    const forkMeta = entry.candidate
      ? `${entry.candidate.model ?? kindName(entry.candidate)} · ${time(entry.candidate.duration_ms)}`
      : "—";
    const subline = change?.diverged
      ? `${baseMeta} → ${forkMeta}`
      : baseMeta;

    button.append(
      el("div", "rail-row-top",
        el("span", "step-num mono", `#${entry.index}`),
        el("span", "rail-row-title", titleText),
        statusTag,
      ),
      el("div", "rail-row-meta",
        el("span", "muted mono", subline),
        entry.candidate && faultBadge(entry.candidate),
      ),
    );
    timeline.append(button);
  });
}

function details(title, content, open = false, className = "") {
  const block = el("details", className, el("summary", "", title), content);
  block.open = open;
  return block;
}

function payload(text) {
  return text ? el("pre", "payload", text) : empty("Empty");
}

function headers(values) {
  return payload(Object.entries(values).map(([key, value]) => `${key}: ${value}`).join("\n"));
}

function metadataList(entries) {
  const list = el("dl", "metadata");
  for (const [key, value] of entries) {
    if (value != null) list.append(el("dt", "", key), el("dd", "mono", String(value)));
  }
  return list;
}

function inspectExchange(exchange, position, multiple) {
  const status = exchange.response_status;
  const heading = el("div", "exchange-heading",
    multiple && el("span", "step-num mono", `#${position + 1}`),
    el("code", "exchange-route", `${exchange.method} ${exchange.path_and_query}`),
    badge(`HTTP ${status}`, status >= 400 ? "error" : "ok"),
    exchange.is_sse ? badge("SSE") : null,
    el("span", "muted mono exchange-dur", time(exchange.duration_ms)),
  );
  const panel = el("div", "exchange", heading,
    el("div", "exchange-url mono muted", exchange.upstream_url),
  );

  if (exchange.is_sse && exchange.sse_chunks.length) {
    const chunks = el("div", "chunks panel");
    for (const chunk of exchange.sse_chunks) {
      const when = el("span", "chunk-time", `+${number(chunk.offset_ms)} ms`);
      chunks.append(el("div", "chunk", when, chunk.data == null ? null : payload(chunk.data)));
    }
    const showBody = exchange.sse_chunks.some((chunk) => chunk.data == null);
    if (showBody) chunks.prepend(el("p", "chunk-note", "Chunk text is shown in the reassembled response."));
    panel.append(details(`SSE chunk timeline · ${exchange.sse_chunks.length} chunks`, chunks, true));
    panel.append(details("Reassembled SSE body", payload(exchange.response_body), showBody));
  } else {
    panel.append(details("Response body", payload(exchange.response_body), true));
  }

  panel.append(
    details("Request body", payload(exchange.request_body), false),
    details("Headers & fingerprint", el("div", "headers-stack",
      el("h4", "", "Request headers"),
      headers(exchange.request_headers),
      el("h4", "", "Response headers"),
      headers(exchange.response_headers),
      el("div", "fp-line mono muted", `sha256: ${exchange.request_fingerprint}`),
    ), false),
  );
  return panel;
}

function inspectStep(step, run, paneTitle) {
  const pane = el("div", "inspect-pane");
  if (paneTitle) pane.append(el("div", "pane-eyebrow", paneTitle));
  if (!step) {
    pane.append(empty("No step at this index."));
    return pane;
  }

  const status = step.status_code == null ? null : badge(`HTTP ${step.status_code}`, failed(step) ? "error" : "ok");
  const totalTok = tokenCount(step);
  const quickStats = [
    kindName(step),
    step.model,
    time(step.duration_ms),
    `+${time(step.started_at_ms - run.start_ms)}`,
    totalTok ? `${number(totalTok)} tok (${number(step.usage.input_tokens)} in / ${number(step.usage.output_tokens)} out${step.usage.cached_input_tokens ? ` / ${number(step.usage.cached_input_tokens)} cached` : ""})` : null,
  ].filter(Boolean).join(" · ");

  pane.append(
    el("div", "inspect-title", el("h3", "", label(step)), status, faultBadge(step)),
    el("div", "quick-stats mono", quickStats),
  );

  if (step.error_message) pane.append(el("p", "error-text", step.error_message));

  const date = new Date(step.started_at_ms);
  pane.append(details("Step metadata", metadataList([
    ["Started", Number.isNaN(date.getTime()) ? step.started_at_ms : date.toISOString()],
    ["Provider", step.provider],
    ["Result", failed(step) ? "Error recorded" : "OK"],
    ["Pre snapshot", step.pre_snapshot_id],
    ["Post snapshot", step.post_snapshot_id],
    ["Fingerprint", step.request_fingerprint],
  ]), false, "meta-details"));

  const exchanges = run.exchanges[step.step_index] ?? [];
  if (exchanges.length) {
    for (const [index, exchange] of exchanges.entries()) {
      pane.append(inspectExchange(exchange, index, exchanges.length > 1));
    }
  } else {
    pane.append(empty("No HTTP exchange recorded for this step."));
  }
  return pane;
}

function fileList(title, files) {
  const group = el("div", "file-group");
  if (title) group.append(el("h3", "file-group-heading", title));
  if (!files.length) group.append(empty("No workspace changes recorded."));
  for (const [index, file] of files.entries()) {
    const kind = file.kind[0].toUpperCase() + file.kind.slice(1);
    const tone = file.kind === "added" ? "ok" : file.kind === "deleted" ? "error" : "";
    const heading = el("span", "", badge(kind, tone), el("code", "file-path", file.rel_path));
    let body;
    if (file.unified_diff) {
      body = el("pre", "diff-code");
      let inHunk = false;
      for (const line of file.unified_diff.replace(/\r?\n$/, "").split(/\r?\n/)) {
        let lineTone = "";
        if (line.startsWith("@@")) {
          lineTone = "diff-hunk";
          inHunk = true;
        } else if (!inHunk && /^(diff |index |--- |\+\+\+ )/.test(line)) {
          lineTone = "diff-header";
        } else if (line.startsWith("+")) {
          lineTone = "diff-add";
        } else if (line.startsWith("-")) {
          lineTone = "diff-delete";
        }
        body.append(el("span", `diff-line ${lineTone}`.trim(), line));
      }
    } else {
      body = empty(file.is_binary ? "Binary file" : "No textual diff recorded.");
    }
    group.append(details(heading, body, index === 0, "file"));
  }
  return group;
}

function renderFiles() {
  const target = byId("workspace-files");
  const fileTotal = comparison ? report.diff.workspace_diffs.length : report.files.length;
  byId("files-count").textContent = String(fileTotal);
  if (comparison) {
    target.append(
      fileList("Baseline → fork", report.diff.workspace_diffs),
      el("div", "workspace-pair", fileList("Baseline changes", report.baseline.files), fileList("Fork changes", report.candidate.files)),
    );
  } else {
    target.append(fileList(null, report.files));
  }
}

function setActiveTab(mode) {
  const showFiles = mode === "files";
  tabInspector.setAttribute("aria-selected", String(!showFiles));
  tabFiles.setAttribute("aria-selected", String(showFiles));
  panelInspector.hidden = showFiles;
  panelFiles.hidden = !showFiles;
}

tabInspector.addEventListener("click", () => setActiveTab("inspector"));
tabFiles.addEventListener("click", () => setActiveTab("files"));

const rows = comparison ? comparisonRows(report) : report.steps;
function select(position, reveal = false) {
  if (position < 0 || position >= rows.length) return;
  const oldButton = stepButtons[selected];
  if (oldButton) oldButton.setAttribute("aria-pressed", "false");
  selected = position;
  const button = stepButtons[position];
  button.setAttribute("aria-pressed", "true");
  if (reveal) {
    button.scrollIntoView({ block: "nearest", inline: "nearest" });
    if (document.activeElement === oldButton) button.focus({ preventScroll: true });
  }
  prev.disabled = position === 0;
  next.disabled = position === rows.length - 1;
  byId("position").textContent = `${position + 1}/${rows.length}`;
  const row = rows[position];
  byId("selected-index").textContent = `Step ${comparison ? row.index : row.step_index}`;
  byId("selected-reason").textContent = comparison
    ? (row.change?.divergence_reason ?? (row.change?.diverged ? "Diverged" : "Identical prefix"))
    : kindName(row);
  inspector.replaceChildren(comparison
    ? el("div", "inspector-body", inspectStep(row.baseline, report.baseline, "Baseline"), inspectStep(row.candidate, report.candidate, "Fork"))
    : inspectStep(row, report, null));
}

const theme = byId("theme-toggle");
function setTheme(value) {
  document.documentElement.dataset.theme = value;
  theme.textContent = value === "light" ? "Dark" : "Light";
}
let savedTheme;
try { savedTheme = localStorage.getItem("agent-replay-theme"); } catch {}
setTheme(savedTheme === "light" ? "light" : "dark");
theme.addEventListener("click", () => {
  const value = document.documentElement.dataset.theme === "light" ? "dark" : "light";
  setTheme(value);
  try { localStorage.setItem("agent-replay-theme", value); } catch {}
});

prev.addEventListener("click", () => select(selected - 1, true));
next.addEventListener("click", () => select(selected + 1, true));
document.addEventListener("keydown", (event) => {
  if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey
    || event.target.closest?.("input, textarea, select, [contenteditable]")) return;
  const key = event.key.toLowerCase();
  if (key === "1") { setActiveTab("inspector"); return; }
  if (key === "2") { setActiveTab("files"); return; }
  const movement = key === "j" || key === "arrowdown" ? 1 : key === "k" || key === "arrowup" ? -1 : 0;
  if (movement && rows.length) {
    event.preventDefault();
    setActiveTab("inspector");
    select(selected + movement, true);
  }
});

if (comparison) {
  byId("steps-title").textContent = "Step comparison";
  diffSummary(report);
  comparisonRail(rows);
} else {
  runSummary(report);
  waterfallRail(report);
}
if (rows.length) {
  const first = comparison ? rows.findIndex((row) => row.first) : -1;
  select(Math.max(first, 0));
} else {
  prev.disabled = next.disabled = true;
  inspector.append(empty("No step to inspect."));
}
renderFiles();
