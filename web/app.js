// 进度网页前端逻辑。纯原生 JS + 手绘 SVG，无外部依赖。
// 查询频率（QueryInterval）与作业上报频率相互独立：这里只读 /api/snapshot 快照，
// 无论刷新多频繁都不会让作业多做任何计算。
const $ = (id) => document.getElementById(id);
const pct = (x) => (x * 100).toFixed(2) + "%";
const fmtDur = (ms) => {
  const s = Math.max(0, Math.round(ms / 1000));
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), r = s % 60;
  return (h ? h + "时" : "") + (m ? m + "分" : "") + r + "秒";
};
const fmtBytes = (b) => {
  if (b == null) return "—";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0, v = b;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return v.toFixed(v >= 100 || i === 0 ? 0 : 1) + u[i];
};
const methodCN = { rate: "按实测吞吐外推", history: "按配置/历史速度", speculative: "含未知总量推测" };

let queryIntervalMs = 1000;
let curveMode = "progress";
let lastSnapshot = null;

async function getJSON(url) {
  const r = await fetch(url, { cache: "no-store" });
  if (!r.ok) throw new Error(url + " -> " + r.status);
  return r.json();
}

function renderSnapshot(s) {
  lastSnapshot = s;
  $("jobName").textContent = s.jobName;
  $("jobMeta").textContent = `${s.jobId} · 采样于 ${new Date(s.takenAt).toLocaleTimeString()} · 状态`;

  const pill = $("statePill");
  const stalledNow = s.stalledStages && s.stalledStages.length > 0;
  pill.textContent = s.state === "done" ? "已完成" : stalledNow ? "停滞" : "运行中";
  pill.className = "status-pill " + (s.state === "done" ? "done" : stalledNow ? "stalled" : "running");

  // 三口径
  $("mPlots").textContent = pct(s.overallPlots);
  $("mBytes").textContent = pct(s.overallBytes);
  $("mStages").textContent = pct(s.overallStages);
  $("barPlots").style.width = pct(s.overallPlots);
  $("barBytes").style.width = pct(s.overallBytes);
  $("barStages").style.width = pct(s.overallStages);
  $("cPlots").textContent = `${s.totalDonePlots.toLocaleString()} / ${s.totalPlots.toLocaleString()} 块`;
  $("cBytes").textContent = `${fmtBytes(s.totalDoneBytes)} / ${fmtBytes(s.totalBytes)}`;
  $("cStages").textContent = `${s.stagesDone} / ${s.stagesTotal} 个阶段`;

  // 综合进度 + 下界/上界区间
  $("compositePct").textContent = pct(s.overall);
  $("barLower").style.width = pct(s.overallLower);
  const bandW = Math.max(0, s.overallUpper - s.overallLower);
  const band = $("barBand");
  band.style.left = pct(s.overallLower);
  band.style.width = pct(bandW);
  $("unknownBadge").classList.toggle("hidden", !s.unknownIncluded);

  // 口径差异解释
  $("gapVal").textContent = "最大相差 " + pct(s.divergence.maxGap);
  const reasons = $("reasons");
  reasons.innerHTML = "";
  (s.divergence.reasons || []).forEach((r) => {
    const li = document.createElement("li");
    li.textContent = r;
    reasons.appendChild(li);
  });

  // ETA
  $("etaRemain").textContent = s.state === "done" ? "0秒（已完成）" : fmtDur(s.eta.remainingMs);
  $("etaAt").textContent = s.state === "done" ? "—" : new Date(s.eta.eta).toLocaleString();
  $("etaMethod").textContent = methodCN[s.eta.method] || s.eta.method;
  $("etaConf").textContent = pct(s.eta.confidence);
  $("barConf").style.width = pct(s.eta.confidence);

  renderStages(s);
  renderStall(s);
  renderEvents(s);
}

function renderStages(s) {
  const body = $("stageBody");
  body.innerHTML = "";
  s.stages.forEach((st) => {
    const tr = document.createElement("tr");
    const stalledCls = st.stalled ? "stalled" : st.state;
    const mini = (f) =>
      `<span class="mini-bar"><span class="mini-fill" style="width:${pct(f)}"></span></span>${pct(f)}`;
    tr.innerHTML = `
      <td>${st.name}${st.unknownTotal ? ' <span class="badge">未知总量${st.estimated ? "·预估" : ""}</span>' : ""}</td>
      <td><span class="tag ${stalledCls}">${st.stalled ? "停滞" : stateCN(st.state)}</span></td>
      <td class="num">${(st.weight * 100).toFixed(1)}%</td>
      <td class="num">${mini(st.fractionPlots)}<div class="count">${st.donePlots}/${st.totalPlots}</div></td>
      <td class="num">${mini(st.fractionBytes)}</td>
      <td class="num">${st.speedPlotsPerSec.toFixed(1)}</td>
      <td class="num">${fmtDur(st.stallTimeoutMs)}</td>
      <td>${st.stalled ? `<span class="tag stalled">已停滞 ${fmtDur(0)}</span>` : "正常"}</td>`;
    body.appendChild(tr);
  });
}

function stateCN(x) {
  return { running: "运行中", done: "已完成", pending: "待运行" }[x] || x;
}

function renderStall(s) {
  const banner = $("stallBanner");
  if (!s.stalledStages || s.stalledStages.length === 0) {
    banner.classList.add("hidden");
    return;
  }
  banner.classList.remove("hidden");
  $("stallDetail").innerHTML = s.stalledStages
    .map((i) => `阶段「${i.stage}」已连续 <b>${fmtDur(i.elapsedMs)}</b> 无进度，超过时限 ${fmtDur(i.timeoutMs)}。请检查是否有坏文件或资源争用。`)
    .join("<br>");
}

function renderEvents(s) {
  const ul = $("eventList");
  ul.innerHTML = "";
  const events = (s.events || []).slice().reverse().slice(0, 30);
  events.forEach((e) => {
    const li = document.createElement("li");
    li.innerHTML = `<span class="t">${new Date(e.at).toLocaleTimeString()}</span>
      <span class="kind ${e.kind}">${kindCN(e.kind)}</span>
      <span>${e.stage ? "「" + e.stage + "」 " : ""}${e.message}</span>`;
    ul.appendChild(li);
  });
}

function kindCN(k) {
  return {
    stall: "停滞", recover: "恢复", append: "追加", correct: "修正",
    stage_add: "新增阶段", resume: "续跑", weights: "权重",
    stage_start: "阶段开始", stage_done: "阶段完成",
  }[k] || k;
}

// ---------------- SVG 曲线 ----------------

function drawLine(svg, series, opts = {}) {
  const W = 900, H = 300, pad = 40;
  svg.innerHTML = "";
  if (!series || series.length < 2) {
    svg.innerHTML = `<text x="${W / 2}" y="${H / 2}" fill="#8b98a5" text-anchor="middle">数据采集中…</text>`;
    return;
  }
  const xs = series.map((p) => new Date(p.t).getTime());
  const ys = series.map((p) => p.value);
  const xmin = Math.min(...xs), xmax = Math.max(...xs);
  let ymin = Math.min(...ys), ymax = Math.max(...ys);
  if (opts.zeroOne) { ymin = 0; ymax = 1; }
  if (ymax - ymin < 1e-9) ymax = ymin + 1;
  const X = (x) => pad + ((x - xmin) / Math.max(1, xmax - xmin)) * (W - pad * 2);
  const Y = (y) => H - pad - ((y - ymin) / (ymax - ymin)) * (H - pad * 2);

  // 网格 + 轴标签
  const ns = "http://www.w3.org/2000/svg";
  for (let g = 0; g <= 4; g++) {
    const y = pad + g * ((H - pad * 2) / 4);
    const line = document.createElementNS(ns, "line");
    line.setAttribute("x1", pad); line.setAttribute("x2", W - pad);
    line.setAttribute("y1", y); line.setAttribute("y2", y);
    line.setAttribute("stroke", "#2d3a48");
    svg.appendChild(line);
    const val = ymax - (g / 4) * (ymax - ymin);
    const txt = document.createElementNS(ns, "text");
    txt.setAttribute("x", 6); txt.setAttribute("y", y + 4);
    txt.setAttribute("fill", "#8b98a5"); txt.setAttribute("font-size", "11");
    txt.textContent = opts.zeroOne ? (val * 100).toFixed(0) + "%" : val.toFixed(0);
    svg.appendChild(txt);
  }
  const path = document.createElementNS(ns, "path");
  const d = series.map((p, i) => `${i === 0 ? "M" : "L"}${X(new Date(p.t).getTime()).toFixed(1)},${Y(p.value).toFixed(1)}`).join(" ");
  path.setAttribute("d", d);
  path.setAttribute("fill", "none");
  path.setAttribute("stroke", opts.color || "#4da3ff");
  path.setAttribute("stroke-width", "2");
  svg.appendChild(path);
}

// 历次叠加：多条曲线，横轴统一为开工后经过秒数。
function drawHistory(recs) {
  const svg = $("historySvg");
  const W = 900, H = 300, pad = 40;
  svg.innerHTML = "";
  if (!recs || recs.length === 0) {
    svg.innerHTML = `<text x="${W / 2}" y="${H / 2}" fill="#8b98a5" text-anchor="middle">暂无历史运行</text>`;
    return;
  }
  let xmax = 1;
  recs.forEach((r) => r.curve.forEach((p) => { if (p.elapsedSec > xmax) xmax = p.elapsedSec; }));
  const X = (x) => pad + (x / xmax) * (W - pad * 2);
  const Y = (y) => H - pad - y * (H - pad * 2);
  const ns = "http://www.w3.org/2000/svg";
  const colors = ["#4da3ff", "#56d364", "#d2a8ff", "#f0883e", "#f85149", "#79c0ff"];
  const legend = $("historyLegend");
  legend.innerHTML = "";

  recs.forEach((r, idx) => {
    const color = colors[idx % colors.length];
    if (r.curve.length < 2) return;
    const path = document.createElementNS(ns, "path");
    path.setAttribute("fill", "none");
    path.setAttribute("stroke", color);
    path.setAttribute("stroke-width", idx === recs.length - 1 ? "2.5" : "1.5");
    path.setAttribute("stroke-dasharray", r.interrupted ? "6 4" : "0");
    path.setAttribute("d", r.curve.map((p, i) =>
      `${i === 0 ? "M" : "L"}${X(p.elapsedSec).toFixed(1)},${Y(p.overall).toFixed(1)}`).join(" "));
    svg.appendChild(path);

    const tag = document.createElement("span");
    tag.innerHTML = `<i class="sw" style="background:${color}"></i>${r.host || "run"} · ${r.runId}${r.interrupted ? "（曾中断，虚线）" : ""}`;
    legend.appendChild(tag);
  });
}

async function refreshSeries() {
  try {
    const data = await getJSON("/api/series");
    const series = curveMode === "progress" ? data.progress : data.eta;
    drawLine($("curveSvg"), series, { zeroOne: curveMode === "progress", color: curveMode === "progress" ? "#4da3ff" : "#f0883e" });
  } catch (e) { /* 短暂抖动忽略 */ }
}

async function refreshHistory() {
  try {
    const data = await getJSON("/api/history");
    drawHistory(data.runs);
  } catch (e) { /* ignore */ }
}

async function loop() {
  try {
    const s = await getJSON("/api/snapshot");
    renderSnapshot(s);
  } catch (e) {
    $("foot").textContent = "连接作业服务失败，重试中… (" + e.message + ")";
  }
  await refreshSeries();
  setTimeout(loop, queryIntervalMs);
}

async function init() {
  try {
    const cfg = await getJSON("/api/config");
    // 查询频率独立可配：前端采用后端建议的 QueryInterval，与上报频率解耦。
    if (cfg.queryInterval > 0) queryIntervalMs = cfg.queryInterval;
  } catch (e) { /* 用默认值 */ }
  document.querySelectorAll('input[name="curve"]').forEach((el) => {
    el.addEventListener("change", (e) => { curveMode = e.target.value; refreshSeries(); });
  });
  $("refreshHistory").addEventListener("click", refreshHistory);
  $("foot").textContent = `查询每 ${queryIntervalMs}ms 轮询一次快照；该频率与作业上报频率独立，查询不触发任何进度计算。`;
  loop();
  refreshHistory();
  setInterval(refreshHistory, 10000);
}

init();
