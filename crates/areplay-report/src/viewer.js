"use strict";

const byId = (id) => document.getElementById(id);
const report = JSON.parse(byId("report-data").textContent);
const comparison = Boolean(report.diff);
const timeline = byId("timeline");
const inspector = byId("inspector");
const prev = byId("step-prev");
const next = byId("step-next");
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
const badge = (text, tone = "") => el("span", `badge ${tone}`, text);
const empty = (text) => el("p", "empty", text);
const exitBadge = (code) => code == null ? badge("Unknown") : badge(`Exit ${code}`, code ? "error" : "ok");
const kinds = {
  llm_call: "LLM call",
  tool_http_call: "HTTP tool",
  shell_command: "Shell command",
  workspace_snapshot: "Workspace snapshot",
  fault_injected: "Fault injection",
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
  return el("p", "command", prompt, el("code", "", commandLine.join(" ")));
}

function metric(name, value, detail) {
  return el("dl", "metric", el("dt", "", name), el("dd", "", value), detail && el("dd", "metric-detail", detail));
}

function runSummary(run) {
  byId("page-title").textContent = "Trajectory";
  const context = el("div", "run-context", el("code", "", run.run_id));
  if (run.parent_run_id != null || run.forked_from_step != null) {
    const from = run.parent_run_id == null ? "" : ` of ${run.parent_run_id}`;
    const at = run.forked_from_step == null ? "" : ` at step ${run.forked_from_step}`;
    context.append(badge(`Fork${from}${at}`, "fork"));
  }
  if (run.model_override) context.append(badge(run.model_override, "fork"));
  byId("run-details").append(context);
  const args = command(run);
  if (args) byId("run-details").append(args);

  const usage = run.steps.reduce((sum, step) => {
    sum.input += step.usage.input_tokens;
    sum.output += step.usage.output_tokens;
    sum.cached += step.usage.cached_input_tokens;
    return sum;
  }, { input: 0, output: 0, cached: 0 });
  byId("metrics").append(
    metric("Exit code", exitBadge(run.exit_code)),
    metric("Total steps", number(run.steps.length)),
    metric("Total tokens", number(usage.input + usage.output), `${number(usage.input)} in · ${number(usage.output)} out · ${number(usage.cached)} cached`),
    metric("Duration", time(run.duration_ms)),
    metric("Injected faults", number(run.steps.filter(faulted).length)),
  );
}

function deltaBadge(delta, base, unit) {
  const percent = base > 0 ? Math.round(delta / base * 100) : null;
  const text = percent == null
    ? unit === "time" ? signedTime(delta) : signed(delta)
    : `${signed(percent)}%`;
  return badge(text, delta < 0 ? "ok" : delta > 0 ? "error" : "");
}

function diffSummary({ baseline, candidate, diff }) {
  byId("page-title").textContent = "Run comparison";
  const runDetails = byId("run-details");
  runDetails.append(
    el("div", "run-context", "Baseline", el("code", "", baseline.run_id)),
    el("div", "run-context", "Fork", el("code", "", candidate.run_id), candidate.model_override && badge(candidate.model_override, "fork")),
  );

  const divergence = diff.step_diffs.find((row) => row.step_index === diff.first_divergence_step);
  const title = diff.first_divergence_step == null ? "No divergence recorded" : `First divergence · Step ${diff.first_divergence_step}`;
  runDetails.append(el("div", "divergence", el("strong", "", title), divergence?.divergence_reason));
  byId("metrics").append(
    metric("Token delta", deltaBadge(diff.token_delta, diff.baseline_total_tokens, "tokens"),
      `${number(diff.baseline_total_tokens)} → ${number(diff.candidate_total_tokens)} tokens`),
    metric("Latency delta", deltaBadge(diff.duration_delta_ms, diff.baseline_duration_ms, "time"),
      `${time(diff.baseline_duration_ms)} → ${time(diff.candidate_duration_ms)}`),
    metric("Baseline → fork exit code",
      el("span", "exit-pair", exitBadge(baseline.exit_code), " → ", exitBadge(candidate.exit_code))),
    metric("Total steps", `${number(diff.baseline_total_steps)} → ${number(diff.candidate_total_steps)}`),
  );
}

function makeStepButton(text, position, className) {
  const button = el("button", className, text);
  button.type = "button";
  button.setAttribute("aria-pressed", "false");
  button.addEventListener("click", () => select(position));
  stepButtons.push(button);
  return button;
}

function waterfall(run) {
  const axisLabels = el("div", "axis-labels",
    el("span", "", "0"), el("span", "", time(run.duration_ms / 2)), el("span", "", time(run.duration_ms)));
  const axis = el("div", "axis", el("span", "", "Step"), axisLabels, el("span", "elapsed", "Duration"));
  const chart = el("div", "waterfall", axis);
  const total = Math.max(1, run.duration_ms);
  run.steps.forEach((step, position) => {
    const elapsed = step.started_at_ms - run.start_ms;
    const tone = stepTone(step);
    const state = tone === "fault" ? " · Fault injected" : tone === "error" ? " · Error" : "";
    const button = makeStepButton("", position, "waterfall-row");
    const bar = el("span", `bar ${step.kind} ${tone}`);
    bar.style.setProperty("--start", `${elapsed / total * 100}%`);
    bar.style.setProperty("--width", `${step.duration_ms / total * 100}%`);
    button.title = `+${time(elapsed)} · ${time(step.duration_ms)}`;
    button.append(
      el("span", "step-label", el("span", "step-number", `#${step.step_index}`),
        el("span", "step-copy", el("strong", "", label(step)), el("small", tone, kindName(step) + state))),
      el("span", "track", bar),
      el("span", "elapsed", time(step.duration_ms)),
    );
    chart.append(button);
  });
  timeline.append(run.steps.length ? chart : empty("No steps were recorded."));
}

function compareCell(step) {
  if (!step) return el("td", "muted", "—");
  const summary = [
    step.model ?? kindName(step),
    step.status_code == null ? null : `HTTP ${step.status_code}`,
    failed(step) && step.status_code == null ? "Error" : null,
    time(step.duration_ms),
    tokenCount(step) ? `${number(tokenCount(step))} tokens` : null,
  ].filter(Boolean).join(" · ");
  return el("td", "", el("span", "compare-title", label(step)), el("div", "compare-meta", summary), faultBadge(step));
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

function comparisonTable(rows) {
  const heading = el("tr", "", ...["Step", "Baseline", "Fork", "Change"].map((title) => {
    const th = el("th", "", title);
    th.scope = "col";
    return th;
  }));
  const body = el("tbody", "");
  rows.forEach((entry, position) => {
    const button = makeStepButton(`#${entry.index}`, position, "control row-button");
    button.setAttribute("aria-label", `Inspect step ${entry.index}`);
    const change = entry.change;
    const changeLabel = entry.first ? badge("First divergence", "first") : change?.diverged ? badge("Changed") : null;
    const status = change?.divergence_reason ?? (change?.diverged || entry.first ? "" : "Unchanged");
    const row = el("tr", `compare-row${entry.first ? " first" : ""}`,
      el("td", "", button), compareCell(entry.baseline), compareCell(entry.candidate),
      el("td", "compare-change", changeLabel, el("div", "", status)),
    );
    row.addEventListener("click", (event) => {
      if (event.target !== button) select(position);
    });
    body.append(row);
  });
  timeline.append(rows.length ? el("table", "compare-table", el("thead", "", heading), body) : empty("No steps were recorded."));
}

function metadata(entries) {
  const list = el("dl", "metadata");
  for (const [key, value] of entries) {
    if (value != null) list.append(el("dt", "", key), el("dd", "mono", String(value)));
  }
  return list;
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

function inspectExchange(exchange, position, multiple) {
  const status = exchange.response_status;
  const title = el("div", "exchange-heading",
    multiple && el("span", "step-number", `#${position + 1}`),
    el("code", "", `${exchange.method} ${exchange.path_and_query}`),
    badge(`HTTP ${status}`, status >= 400 ? "error" : "ok"),
    exchange.is_sse ? badge("SSE") : null,
  );
  const panel = el("div", "exchange", title,
    metadata([["Upstream", exchange.upstream_url], ["Exchange duration", time(exchange.duration_ms)], ["Fingerprint", exchange.request_fingerprint]]),
    details("Request headers", headers(exchange.request_headers)),
    details("Request body", payload(exchange.request_body)),
    details("Response headers", headers(exchange.response_headers)),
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
    panel.append(details("Response body · reassembled SSE", payload(exchange.response_body), showBody));
  } else {
    panel.append(details("Response body", payload(exchange.response_body), status >= 400));
  }
  return panel;
}

function inspectStep(step, run, paneTitle) {
  const pane = el("div", "inspect-pane");
  if (paneTitle) pane.append(el("h3", "pane-heading", paneTitle));
  if (!step) {
    pane.append(empty("No step at this index."));
    return pane;
  }
  const status = step.status_code == null ? null : badge(`HTTP ${step.status_code}`, failed(step) ? "error" : "ok");
  const date = new Date(step.started_at_ms);
  pane.append(
    el("div", "inspect-title", el(paneTitle ? "h4" : "h3", "", label(step)), status, faultBadge(step)),
    metadata([
      ["Kind", kindName(step)], ["Started", Number.isNaN(date.getTime()) ? step.started_at_ms : date.toISOString()],
      ["Offset", `+${time(step.started_at_ms - run.start_ms)}`], ["Duration", time(step.duration_ms)],
      ["Provider", step.provider], ["Model", step.model], ["Result", failed(step) ? "Error recorded" : "OK"],
      ["Tokens", `${number(step.usage.input_tokens)} in · ${number(step.usage.output_tokens)} out · ${number(step.usage.cached_input_tokens)} cached`],
      ["Pre snapshot", step.pre_snapshot_id], ["Post snapshot", step.post_snapshot_id],
      ["Fingerprint", step.request_fingerprint],
    ]),
  );
  if (step.error_message) pane.append(el("p", "error-text", step.error_message));
  const exchanges = run.exchanges[step.step_index] ?? [];
  pane.append(el("h4", "", "HTTP exchanges"));
  if (!exchanges.length) pane.append(empty("No HTTP exchange recorded for this step."));
  for (const [index, exchange] of exchanges.entries()) {
    pane.append(inspectExchange(exchange, index, exchanges.length > 1));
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
    const title = el("span", "", badge(kind, tone), el("code", "file-path", file.rel_path));
    let body;
    if (file.unified_diff) {
      body = el("pre", "diff-code");
      let inHunk = false;
      for (const line of file.unified_diff.replace(/\r?\n$/, "").split(/\r?\n/)) {
        let tone = "";
        if (line.startsWith("@@")) {
          tone = "diff-hunk";
          inHunk = true;
        } else if (!inHunk && /^(diff |index |--- |\+\+\+ )/.test(line)) {
          tone = "diff-header";
        } else if (line.startsWith("+")) {
          tone = "diff-add";
        } else if (line.startsWith("-")) {
          tone = "diff-delete";
        }
        body.append(el("span", `diff-line ${tone}`, line));
      }
    } else {
      body = empty(file.is_binary ? "Binary file" : "No textual diff recorded.");
    }
    group.append(details(title, body, index === 0, "file"));
  }
  return group;
}

function renderFiles() {
  const target = byId("workspace-files");
  if (comparison) {
    target.append(
      fileList("Baseline → fork", report.diff.workspace_diffs),
      el("div", "workspace-pair", fileList("Baseline changes", report.baseline.files), fileList("Fork changes", report.candidate.files)),
    );
  } else {
    target.append(fileList(null, report.files));
  }
}

const rows = comparison ? comparisonRows(report) : report.steps;
function select(position, reveal = false) {
  if (position < 0 || position >= rows.length) return;
  const oldButton = stepButtons[selected];
  if (oldButton) {
    oldButton.setAttribute("aria-pressed", "false");
    oldButton.closest("tr")?.classList.remove("selected");
  }
  selected = position;
  const button = stepButtons[position];
  button.setAttribute("aria-pressed", "true");
  button.closest("tr")?.classList.add("selected");
  if (reveal) {
    const target = button.closest("tr") ?? button;
    target.scrollIntoView({ block: "nearest", inline: "nearest" });
    if (document.activeElement === oldButton) button.focus({ preventScroll: true });
  }
  prev.disabled = position === 0;
  next.disabled = position === rows.length - 1;
  byId("position").textContent = `${position + 1} / ${rows.length}`;
  const row = rows[position];
  byId("selected-index").textContent = `Step ${comparison ? row.index : row.step_index}`;
  inspector.replaceChildren(comparison
    ? el("div", "inspector-body", inspectStep(row.baseline, report.baseline, "Baseline"), inspectStep(row.candidate, report.candidate, "Fork"))
    : inspectStep(row, report, null));
}

const theme = byId("theme-toggle");
function setTheme(value) {
  document.documentElement.dataset.theme = value;
  theme.textContent = value === "light" ? "Dark theme" : "Light theme";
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
  const movement = key === "j" || key === "arrowdown" ? 1 : key === "k" || key === "arrowup" ? -1 : 0;
  if (movement && rows.length) {
    event.preventDefault();
    select(selected + movement, true);
  }
});

if (comparison) {
  document.querySelector(".workbench").classList.add("comparison");
  byId("steps-title").textContent = "Step comparison";
  diffSummary(report);
  comparisonTable(rows);
} else {
  runSummary(report);
  waterfall(report);
}
if (rows.length) {
  const first = comparison ? rows.findIndex((row) => row.first) : -1;
  select(Math.max(first, 0));
} else {
  prev.disabled = next.disabled = true;
  inspector.append(empty("No step to inspect."));
}
renderFiles();
