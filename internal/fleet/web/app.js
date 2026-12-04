"use strict";

const byId = (id) => document.getElementById(id);
const pageSize = 50;
const formatter = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 2 });
const dates = new Intl.DateTimeFormat("zh-CN", { dateStyle: "short", timeStyle: "medium" });
const statuses = {
  online: "在线", busy: "忙碌", offline: "离线", preparing: "准备中", ready: "已就绪",
  running: "运行中", canceling: "取消中", completed: "已完成", failed: "失败",
  canceled: "已取消", incomplete: "数据不完整", interrupted: "已中断",
  passed: "通过", not_evaluated: "未评估",
};
const liveStates = new Set(["preparing", "running", "canceling"]);
const loadModels = { "shared-iterations": "共享迭代", "constant-vus": "固定并发", "constant-arrival-rate": "固定到达率" };
let session = null;
let page = 0;
let nodes = [];
let runs = [];
let selected = "";
let current = null;
let pollTimer;
let overviewVersion = 0;
let detailVersion = 0;
let previewURL = "";
let reportVersion = 0;
let submittingSession = null;

function el(tag, text, css) {
  const element = document.createElement(tag);
  if (text != null) element.textContent = text;
  if (css) element.className = css;
  return element;
}

function message(id, text = "") {
  const element = byId(id);
  element.textContent = text;
  element.hidden = !text;
}

function badge(status) {
  let color = "";
  if (["completed", "passed", "online", "ready"].includes(status)) color = "good";
  if (["running", "preparing"].includes(status)) color = "live";
  if (["canceling", "incomplete", "interrupted", "busy"].includes(status)) color = "warn";
  if (status === "failed") color = "bad";
  return el("span", statuses[status] || status || "—", "badge " + color);
}

function formatDate(value) {
  const date = new Date(value);
  return value && Number.isFinite(date.getTime()) ? dates.format(date) : "—";
}

function formatNumber(value, suffix = "") {
  return typeof value === "number" && Number.isFinite(value) ? formatter.format(value) + suffix : "—";
}

function sessionToken(value) {
  try {
    if (value === undefined) return sessionStorage.getItem("mini-k6.admin");
    if (value) sessionStorage.setItem("mini-k6.admin", value);
    else sessionStorage.removeItem("mini-k6.admin");
  } catch { /* A memory-only session also works. */ }
  return null;
}

function closePreview() {
  byId("preview").removeAttribute("src");
  if (previewURL) URL.revokeObjectURL(previewURL);
  previewURL = "";
}

function signOut(reason = "") {
  clearTimeout(pollTimer);
  session?.abort.abort();
  session = null;
  sessionToken("");
  for (const dialog of document.querySelectorAll("dialog[open]")) dialog.close();
  closePreview();
  overviewVersion++;
  detailVersion++;
  reportVersion++;
  page = 0;
  nodes = [];
  runs = [];
  selected = "";
  current = null;
  byId("gate").hidden = false;
  byId("console").hidden = true;
  byId("logout").hidden = true;
  byId("token").value = "";
  byId("runs").replaceChildren();
  byId("nodes").replaceChildren();
  byId("detail").hidden = true;
  byId("empty-detail").hidden = false;
  byId("run-status").replaceChildren();
  message("notice");
  message("login-error", reason);
}

async function api(path, method = "GET", payload, html = false) {
  const active = session;
  if (!active) throw new Error("请先连接控制台");
  const headers = { Authorization: "Bearer " + active.token };
  if (payload !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(path, {
    headers, method, body: payload === undefined ? undefined : JSON.stringify(payload),
    signal: active.abort.signal, cache: "no-store", redirect: "error",
  });
  if (!response.ok) {
    if (response.status === 401 || response.status === 403) {
      if (session === active) signOut("令牌无效或权限不足，请重新连接。");
      throw new Error("管理员认证失败");
    }
    const detail = (await response.text()).trim().slice(0, 280);
    throw new Error(detail || "请求失败（HTTP " + response.status + "）");
  }
  return html ? response.blob() : response.status === 204 ? null : response.json();
}

function displayNodes() {
  const wrap = byId("nodes");
  wrap.replaceChildren();
  if (!nodes.length) wrap.append(el("span", "暂无节点", "muted"));
  for (const node of nodes) {
    const chip = el("span", null, "chip");
    const state = ["online", "busy", "offline"].includes(node.status) ? node.status : "offline";
    chip.append(el("i", null, "dot " + state), document.createTextNode(node.node + " · " + statuses[state]));
    wrap.append(chip);
  }
}

function displayOptions() {
  const wrap = byId("node-options");
  const checked = new Set([...wrap.querySelectorAll("input:checked")].map((input) => input.value));
  const focused = document.activeElement?.value;
  wrap.replaceChildren();
  if (!nodes.length) wrap.append(el("p", "暂无可用节点", "muted"));
  for (const node of nodes) {
    const label = el("label", null, "chip");
    const input = el("input");
    input.type = "checkbox";
    input.value = node.node;
    input.disabled = node.status !== "online";
    input.checked = !input.disabled && checked.has(node.node);
    label.append(input, document.createTextNode(node.node + " · " + (statuses[node.status] || node.status)));
    wrap.append(label);
    if (focused === node.node && byId("new-dialog").open) input.focus({ preventScroll: true });
  }
  updateCapabilities();
}

function selectedNodes() {
  const choices = new Set([...byId("node-options").querySelectorAll("input:checked:not(:disabled)")].map((input) => input.value));
  return nodes.filter((node) => choices.has(node.node));
}

function setChoices(select, options) {
  const previous = select.value;
  select.replaceChildren(...options);
  if (options.some((option) => option.value === previous)) select.value = previous;
  select.disabled = !options.length;
}

function updateCapabilities() {
  const chosen = selectedNodes();
  const scenarios = Object.entries(chosen[0]?.scenarios || {})
    .filter(([name, item]) => chosen.every((node) => {
      const other = node.scenarios?.[name];
      return other && other.version === item.version && other.fingerprint === item.fingerprint;
    }))
    .sort(([a], [b]) => a === b ? 0 : a === "default" ? -1 : b === "default" ? 1 : a.localeCompare(b))
    .map(([name, item]) => {
      const label = name === "default" ? "默认 GET" : name;
      const option = new Option(item.version ? label + " · " + item.version : label, name);
      option.dataset.version = item.version || "";
      return option;
    });
  const executors = Object.entries(loadModels)
    .filter(([model]) => chosen.length && chosen.every((node) => (node.executors || ["shared-iterations"]).includes(model)))
    .map(([model, label]) => new Option(label, model));
  setChoices(byId("scenario"), scenarios);
  setChoices(byId("executor"), executors);
  updateModelFields();
  let hint = "";
  if (!chosen.length) hint = "选择在线节点后可查看共同支持的场景与执行模型。";
  else if (!scenarios.length) hint = "所选节点没有版本和请求配置一致的 HTTP 场景。";
  else if (!executors.length) hint = "所选节点没有共同支持的执行模型。";
  byId("capability-hint").textContent = hint;
  byId("new-form").querySelector("[type=submit]").disabled = !!hint || submittingSession === session;
}

function updateModelFields() {
  const executor = byId("executor").value;
  const arrival = executor === "constant-arrival-rate";
  const timed = arrival || executor === "constant-vus";
  const fields = {
    iterations: !timed, vus: !arrival, duration: timed, "max-iterations": timed,
    rate: arrival, "time-unit": arrival, "pre-allocated-vus": arrival, "max-vus": arrival,
  };
  for (const [id, visible] of Object.entries(fields)) {
    const input = byId(id);
    input.disabled = input.closest("label").hidden = !visible;
  }
  const drops = byId("drops-threshold");
  drops.disabled = drops.hidden = drops.labels[0].hidden = !arrival;
}

function displayHistory() {
  const wrap = byId("runs");
  const oldFocus = document.activeElement?.dataset.run;
  const items = document.createDocumentFragment();
  if (!runs.length) items.append(el("p", "暂无运行记录", "empty"));
  for (const run of runs) {
    const button = el("button", null, "run-row");
    button.type = "button";
    button.dataset.run = run.id;
    button.setAttribute("aria-current", String(run.id === selected));
    const line = el("span", null, "run-line");
    line.append(el("span", run.id, "run-id"), badge(run.status));
    button.append(line, el("span", formatDate(run.created_at), "muted"));
    items.append(button);
  }
  wrap.replaceChildren(items);
  if (oldFocus) [...wrap.children].find((b) => b.dataset.run === oldFocus)?.focus({ preventScroll: true });
  byId("previous").disabled = page === 0;
  byId("next").disabled = runs.length < pageSize;
  byId("page").textContent = "第 " + (page + 1) + " 页";
}

function displayDetail(run) {
  current = run;
  byId("detail").hidden = !run;
  byId("empty-detail").hidden = !!run;
  byId("run-status").replaceChildren();
  if (!run) return;
  byId("run-status").append(badge(run.status));
  byId("run-id").textContent = run.id;
  const info = ["创建于 " + formatDate(run.created_at)];
  const plan = run.plan;
  const arrival = plan?.executor === "constant-arrival-rate";
  const timed = arrival || plan?.executor === "constant-vus";
  if (plan) {
    info.push(loadModels[plan.executor || "shared-iterations"]);
    if (arrival) {
      info.push("目标 " + formatNumber(plan.rate) + " 次迭代 / " + plan.time_unit,
        "预分配 " + formatNumber(plan.pre_allocated_vus) + " VU", "最大 " + formatNumber(plan.max_vus) + " VU");
    } else {
      info.push(formatNumber(plan.vus) + " VU");
    }
    info.push(timed ? "持续 " + plan.duration : "计划 " + formatNumber(plan.iterations) + " 轮");
    if (timed && plan.max_iterations) info.push("迭代上限 " + formatNumber(plan.max_iterations));
    if (plan.scenario) info.push("场景 " + [plan.scenario, plan.scenario_version].filter(Boolean).join(" · "));
  }
  info.push(run.complete ? "样本已收齐" : liveStates.has(run.status) ? "正在收集样本" : "样本未收齐");
  byId("run-meta").textContent = info.join(" · ");
  const t = run.totals || {};
  const rate = t.http_req_failed;
  const metrics = [
    ["完成迭代", formatNumber(t.iterations)], ["HTTP 请求", formatNumber(t.http_reqs)],
    ["请求失败率", typeof rate === "number" ? formatNumber(rate * 100, "%") : "—"],
    ["请求耗时 p95", formatNumber(t.http_req_duration_p95_ms, " ms")],
  ];
  if (arrival) metrics.push(["丢弃迭代", formatNumber(t.dropped_iterations)]);
  byId("metrics").replaceChildren(...metrics.map(([name, value]) => {
    const box = el("div", null, "metric");
    box.append(el("span", name), el("strong", value));
    return box;
  }));
  byId("allocation-heading").textContent = timed ? "分配 VU / 完成迭代" : "完成 / 分配迭代";
  if (arrival) byId("allocation-heading").textContent = "VU 上限 / 完成迭代";
  byId("drops-heading").hidden = !arrival;
  byId("shards").replaceChildren(...(run.nodes || []).map((node) => {
    const tr = el("tr");
    const state = el("td");
    state.append(badge(node.status));
    const allocation = timed ? formatNumber(node.allocated_vus) + " VU / " + formatNumber(node.iterations) : formatNumber(node.iterations) + " / " + formatNumber(node.expected_iterations);
    tr.append(el("td", node.node), state, el("td", allocation));
    if (arrival) tr.append(el("td", formatNumber(node.dropped_iterations)));
    tr.append(el("td", node.error || (node.complete ? "已收齐" : "未收齐")));
    return tr;
  }));
  const rules = run.thresholds || [];
  const wrap = byId("thresholds");
  wrap.replaceChildren();
  if (!rules.length) wrap.append(el("p", "未设置阈值", "muted"));
  for (const rule of rules) {
    const row = el("div", null, "rule");
    row.append(el("span", rule.metric, "metric-unit"), el("span", rule.expression, "threshold-expression"), badge(rule.status));
    wrap.append(row);
  }
  byId("cancel-run").hidden = !["preparing", "running"].includes(run.status);
}

function runPath(id) { return "/v1/runs/" + encodeURIComponent(id); }

async function loadDetail(id) {
  const request = ++detailVersion;
  if (!id) { displayDetail(null); return; }
  const data = await api(runPath(id));
  if (request === detailVersion && id === selected) displayDetail(data);
}

async function refresh(first = false) {
  const active = session;
  if (!active) return;
  const request = ++overviewVersion;
  const offset = page * pageSize;
  clearTimeout(pollTimer);
  try {
    const [members, reports] = await Promise.all([
      api("/v1/nodes"), api("/v1/runs?limit=" + pageSize + "&offset=" + offset),
    ]);
    if (session !== active || request !== overviewVersion) return;
    byId("gate").hidden = true;
    byId("console").hidden = false;
    byId("logout").hidden = false;
    if (first) { sessionToken(active.token); byId("token").value = ""; }
    const previousNodes = JSON.stringify(nodes);
    nodes = members || [];
    runs = reports || [];
    if (!selected && runs.length) selected = runs[0].id;
    displayNodes();
    if (byId("new-dialog").open && previousNodes !== JSON.stringify(nodes)) displayOptions();
    displayHistory();
    await loadDetail(selected);
    if (session === active && request === overviewVersion) {
      byId("sync").textContent = "更新于 " + new Date().toLocaleTimeString("zh-CN", { hour12: false });
      message("notice");
    }
  } catch (error) {
    if (session === active && request === overviewVersion) {
      if (first) signOut(error.message);
      else message("notice", error.message);
    }
  } finally {
    if (session === active && request === overviewVersion) pollTimer = setTimeout(refresh, 4500);
  }
}

byId("login").addEventListener("submit", (event) => {
  event.preventDefault();
  connect(byId("token").value);
});
function connect(token) {
  signOut();
  session = { token, abort: new AbortController() };
  refresh(true);
}
byId("logout").addEventListener("click", () => signOut());
byId("refresh").addEventListener("click", () => refresh());
byId("runs").addEventListener("click", async (event) => {
  const id = event.target.closest("button[data-run]")?.dataset.run;
  if (!id || id === selected) return;
  selected = id;
  displayHistory();
  displayDetail(runs.find((r) => r.id === id) || null);
  try { await loadDetail(id); } catch (err) { if (session && selected === id) message("notice", err.message); }
});
function changePage(delta) {
  page += delta;
  selected = "";
  displayDetail(null);
  refresh();
}
byId("previous").addEventListener("click", () => changePage(-1));
byId("next").addEventListener("click", () => changePage(1));
byId("open-new").addEventListener("click", () => {
  byId("new-form").reset();
  byId("node-options").replaceChildren();
  displayOptions();
  message("form-error");
  byId("new-dialog").showModal();
});
byId("node-options").addEventListener("change", updateCapabilities);
byId("executor").addEventListener("change", updateModelFields);
for (const button of document.querySelectorAll("[data-close]")) {
  button.addEventListener("click", () => byId(button.dataset.close).close());
}
byId("new-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (submittingSession === session) return;
  const chosen = selectedNodes().map((node) => node.node);
  const executor = byId("executor").value;
  const scenario = byId("scenario").selectedOptions[0];
  if (!chosen.length || !executor || !scenario) return;
  const plan = { nodes: chosen, executor };
  if (executor === "constant-arrival-rate") {
    plan.rate = byId("rate").valueAsNumber;
    plan.time_unit = byId("time-unit").value.trim();
    plan.pre_allocated_vus = byId("pre-allocated-vus").valueAsNumber;
    plan.max_vus = byId("max-vus").valueAsNumber;
    if (plan.max_vus < plan.pre_allocated_vus) {
      message("form-error", "最大 VU 应大于或等于预分配 VU。");
      return;
    }
  } else {
    plan.vus = byId("vus").valueAsNumber;
  }
  if (scenario.value !== "default") {
    plan.scenario = scenario.value;
    plan.scenario_version = scenario.dataset.version;
  }
  if (executor !== "shared-iterations") {
    plan.duration = byId("duration").value.trim();
    if (byId("max-iterations").value) plan.max_iterations = byId("max-iterations").valueAsNumber;
  } else {
    plan.iterations = byId("iterations").valueAsNumber;
    if (plan.iterations < plan.vus) {
      message("form-error", "总迭代数应大于或等于虚拟用户数。");
      return;
    }
  }
  const thresholds = {};
  for (const [input, name] of [["rate-threshold", "http_req_failed"], ["p95-threshold", "http_req_duration"], ["drops-threshold", "dropped_iterations"]]) {
    const value = byId(input).value.trim();
    if (!byId(input).disabled && value) thresholds[name] = [value];
  }
  if (Object.keys(thresholds).length) plan.thresholds = thresholds;
  const active = session;
  const submit = event.submitter || byId("new-form").querySelector("[type=submit]");
  submittingSession = active;
  submit.disabled = true;
  try {
    const run = await api("/v1/runs", "POST", plan);
    if (active !== session) return;
    byId("new-dialog").close();
    page = 0;
    selected = run.id;
    displayDetail(run);
    await refresh();
  } catch (error) {
    if (active === session) message("form-error", error.message);
  } finally {
    if (submittingSession === active) {
      submittingSession = null;
      if (active === session && byId("new-dialog").open) updateCapabilities();
    }
  }
});
byId("cancel-run").addEventListener("click", async () => {
  const id = selected;
  if (!id || !current || !window.confirm("确认取消运行 " + id + "？已收到的样本将保留。")) return;
  const button = byId("cancel-run");
  button.disabled = true;
  try { await api(runPath(id) + "/cancel", "POST"); await refresh(); }
  catch (err) { if (session) message("notice", err.message); }
  finally { button.disabled = false; }
});

async function openReport(view) {
  const active = session;
  const id = selected;
  if (!id) return;
  const request = ++reportVersion;
  const button = byId(view ? "view-report" : "download-report");
  button.disabled = true;
  try {
    const blob = await api(runPath(id) + "/report.html", "GET", undefined, true);
    if (active !== session || request !== reportVersion || selected !== id) return;
    const url = URL.createObjectURL(new Blob([blob], { type: "text/html;charset=utf-8" }));
    if (view) {
      closePreview();
      previewURL = url;
      byId("preview").src = url;
      byId("report-dialog").showModal();
    } else {
      const link = el("a");
      link.href = url;
      link.download = "mini-k6-" + id + ".html";
      document.body.append(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 60000);
    }
  } catch (err) {
    if (active === session) message("notice", err.message);
  } finally { button.disabled = false; }
}
byId("view-report").addEventListener("click", () => openReport(true));
byId("download-report").addEventListener("click", () => openReport(false));
byId("report-dialog").addEventListener("close", closePreview);
const remembered = sessionToken();
if (remembered) connect(remembered);
