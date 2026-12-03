export function renderWorkbenchHtml(): string {
  return `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Group Relay — 全场景验证与链路追踪台</title>
  <style>
    :root { --bg:#0b1120; --panel:#111827; --card:#1f2937; --border:#374151; --text:#f3f4f6; --muted:#9ca3af; --ok:#22c55e; --err:#ef4444; --blue:#3b82f6; --green:#10b981; --amber:#f59e0b; --purple:#a855f7; }
    * { box-sizing: border-box; }
    body { margin:0; font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'PingFang SC',sans-serif; background:var(--bg); color:var(--text); font-size:13px; }
    header { display:flex; align-items:center; justify-content:space-between; padding:12px 20px; background:#030712; border-bottom:1px solid var(--border); }
    header h1 { margin:0; font-size:16px; }
    .layout { display:grid; grid-template-columns:360px 1fr; height:calc(100vh - 53px); }
    .sidebar { border-right:1px solid var(--border); overflow-y:auto; padding:12px; background:var(--panel); }
    .main { overflow-y:auto; padding:18px 22px; }
    button { padding:6px 12px; border-radius:6px; border:1px solid var(--border); background:#1f2937; color:var(--text); cursor:pointer; font-size:12px; }
    button:hover:not(:disabled) { background:#374151; }
    button.primary { background:var(--blue); border-color:var(--blue); color:#fff; font-weight:600; }
    button.primary:hover:not(:disabled) { background:#2563eb; }
    button:disabled { opacity:0.5; cursor:not-allowed; }
    .scenario-card { padding:10px 12px; border:1px solid var(--border); border-radius:8px; margin-bottom:8px; background:var(--card); cursor:pointer; transition:border-color .15s; }
    .scenario-card:hover { border-color:var(--blue); }
    .scenario-card.active { border-color:#60a5fa; box-shadow:0 0 0 1px #60a5fa; }
    .row { display:flex; align-items:center; justify-content:space-between; gap:8px; flex-wrap:wrap; }
    .badge { display:inline-block; padding:2px 7px; border-radius:999px; font-size:11px; font-weight:600; background:#374151; color:#e5e7eb; }
    .badge.pass { background:#14532d; color:#86efac; }
    .badge.fail { background:#7f1d1d; color:#fca5a5; }
    .badge.running { background:#78350f; color:#fde68a; }
    .badge.svc-backend { background:#1e3a8a; color:#93c5fd; }
    .badge.svc-gateway { background:#064e3b; color:#6ee7b7; }
    .badge.svc-sse { background:#78350f; color:#fcd34d; }
    .badge.svc-agent { background:#581c87; color:#d8b4fe; }
    .section { background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:14px 16px; margin-bottom:16px; }
    .assertion { padding:6px 10px; border-radius:6px; margin-bottom:6px; background:#0f172a; border-left:3px solid var(--ok); }
    .assertion.fail { border-left-color:var(--err); }
    .trace-item { border:1px solid var(--border); border-radius:8px; margin-bottom:8px; background:#0f172a; overflow:hidden; }
    .trace-head { display:flex; align-items:center; justify-content:space-between; gap:8px; padding:8px 12px; cursor:pointer; }
    .trace-head:hover { background:#1e293b; }
    .trace-body { display:none; padding:10px 12px; border-top:1px solid var(--border); background:#030712; }
    .trace-body.open { display:block; }
    pre { margin:6px 0 0; padding:8px 10px; background:#111827; border-radius:6px; overflow-x:auto; font-size:11.5px; color:#e2e8f0; white-space:pre-wrap; word-break:break-all; }
    .mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:12px; }
    .muted { color:var(--muted); font-size:12px; }
    .summary-bar { display:flex; gap:12px; align-items:center; }
  </style>
</head>
<body>
  <header>
    <div class="row" style="gap:16px">
      <h1>Group Relay 全场景验证与链路追踪台 (Port 4004)</h1>
      <a href="http://127.0.0.1:5173" target="_blank" style="color:#60a5fa;text-decoration:none">打开操作控制台 (5173) ↗</a>
    </div>
    <div class="summary-bar">
      <span id="summaryText" class="muted">就绪</span>
      <button id="runAllBtn" class="primary">一键运行全部 15 个场景</button>
    </div>
  </header>
  <div class="layout">
    <aside class="sidebar" id="scenarioList"></aside>
    <main class="main" id="detailPane">
      <div class="section">
        <h2 style="margin-top:0">欢迎使用场景验证与链路追踪台</h2>
        <p class="muted">左侧列出了覆盖笔试题 S1–S8、A0–A5、B1–B3、C1 全部核心与边缘场景的实时验证用例。</p>
        <p class="muted">点击任意场景的 <strong>运行</strong> 或右上角 <strong>一键运行全部场景</strong>，即可实时向运行中的后端（3000）、模拟网关（4001）与模拟 Agent（4002）发起验证，并查看按时间顺序串联的完整跨服务调用链路：</p>
        <div class="row" style="justify-content:flex-start;margin-top:10px">
          <span class="badge svc-backend">workbench → backend (REST)</span>
          <span class="badge svc-gateway">backend → mock-gateway (HTTP)</span>
          <span class="badge svc-sse">mock-gateway → backend (SSE)</span>
          <span class="badge svc-agent">backend → mock-agent (turn / audit)</span>
        </div>
      </div>
    </main>
  </div>
  <script>
    let scenarios = [];
    const results = {};
    let selectedId = null;
    let runningAll = false;

    function esc(s) {
      return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
    }

    async function loadScenarios() {
      const resp = await fetch('/api/scenarios');
      const data = await resp.json();
      scenarios = data.scenarios;
      renderSidebar();
    }

    function renderSidebar() {
      const el = document.getElementById('scenarioList');
      let passed = 0, failed = 0;
      for (const id of Object.keys(results)) {
        if (results[id]?.passed) passed++;
        else if (results[id] && !results[id].running) failed++;
      }
      document.getElementById('summaryText').textContent =
        '总计 ' + scenarios.length + ' 场景 | 通过 ' + passed + ' | 失败 ' + failed;

      el.innerHTML = scenarios.map((s) => {
        const r = results[s.id];
        const statusBadge = !r
          ? '<span class="badge">未运行</span>'
          : r.running
            ? '<span class="badge running">运行中...</span>'
            : r.passed
              ? '<span class="badge pass">PASS (' + r.durationMs + 'ms)</span>'
              : '<span class="badge fail">FAIL (' + r.durationMs + 'ms)</span>';
        return '<div class="scenario-card ' + (selectedId === s.id ? 'active' : '') + '" onclick="selectScenario(\\'' + s.id + '\\')">' +
          '<div class="row"><span class="badge">' + esc(s.category) + '</span>' + statusBadge + '</div>' +
          '<div style="font-weight:600;margin:6px 0 4px">' + esc(s.title) + '</div>' +
          '<div class="muted" style="margin-bottom:8px">' + esc(s.description) + '</div>' +
          '<div class="row"><span class="mono muted">' + esc(s.id) + '</span>' +
          '<button ' + (runningAll || r?.running ? 'disabled' : '') + ' onclick="event.stopPropagation(); runOne(\\'' + s.id + '\\')">运行</button></div>' +
          '</div>';
      }).join('');
    }

    function selectScenario(id) {
      selectedId = id;
      renderSidebar();
      renderDetail();
    }

    function badgeForTrace(t) {
      if (t.service === 'workbench->backend') return '<span class="badge svc-backend">Client → Backend</span>';
      if (t.service === 'mock-gateway' && t.kind === 'sse') return '<span class="badge svc-sse">Gateway SSE → Backend</span>';
      if (t.service === 'mock-gateway') return '<span class="badge svc-gateway">Backend → Gateway</span>';
      return '<span class="badge svc-agent">Backend → Agent</span>';
    }

    function renderDetail() {
      const pane = document.getElementById('detailPane');
      const s = scenarios.find((x) => x.id === selectedId);
      if (!s) return;
      const r = results[s.id];

      if (!r) {
        pane.innerHTML = '<div class="section"><div class="row"><h2 style="margin:0">' + esc(s.title) + '</h2>' +
          '<button class="primary" onclick="runOne(\\'' + s.id + '\\')">运行此场景</button></div>' +
          '<p class="muted">' + esc(s.description) + '</p></div>';
        return;
      }

      if (r.running) {
        pane.innerHTML = '<div class="section"><h2 style="margin:0">' + esc(s.title) + '</h2><p class="muted">正在实时执行场景并采集跨服务请求链路...</p></div>';
        return;
      }

      const assertionsHtml = (r.assertions || []).map((a) =>
        '<div class="assertion ' + (a.passed ? '' : 'fail') + '">' +
        '<strong>' + (a.passed ? '✓ ' : '✗ ') + esc(a.label) + '</strong>' +
        (a.detail ? ' <span class="mono muted">(' + esc(a.detail) + ')</span>' : '') +
        '</div>'
      ).join('');

      const tracesHtml = (r.traces || []).map((t, idx) => {
        const title = t.kind === 'sse'
          ? 'SSE event: ' + esc(t.eventType)
          : esc(t.method) + ' ' + esc(t.path) + '  →  HTTP ' + esc(t.status) + ' (' + esc(t.durationMs) + 'ms)';
        const statusColor = t.kind === 'sse' ? '#fcd34d' : (t.status >= 400 ? '#fca5a5' : '#86efac');
        return '<div class="trace-item">' +
          '<div class="trace-head" onclick="document.getElementById(\\'tb_' + idx + '\\').classList.toggle(\\'open\\')">' +
          '<div class="row" style="gap:8px">' +
          '<span class="mono muted">#' + (idx + 1) + '</span>' +
          badgeForTrace(t) +
          '<span class="mono" style="color:' + statusColor + '">' + title + '</span>' +
          '</div>' +
          '<span class="mono muted">' + esc(t.timestamp.slice(11, 23)) + ' ▾</span>' +
          '</div>' +
          '<div class="trace-body" id="tb_' + idx + '">' +
          (t.kind === 'sse'
            ? '<div class="muted">SSE Event Payload:</div><pre>' + esc(JSON.stringify(t.eventData, null, 2)) + '</pre>'
            : (t.requestBody !== undefined ? '<div class="muted">Request Body:</div><pre>' + esc(JSON.stringify(t.requestBody, null, 2)) + '</pre>' : '') +
              '<div class="muted" style="margin-top:8px">Response Body:</div><pre>' + esc(JSON.stringify(t.responseBody, null, 2)) + '</pre>') +
          '</div></div>';
      }).join('');

      pane.innerHTML =
        '<div class="section">' +
        '<div class="row"><h2 style="margin:0">' + esc(s.title) + '</h2>' +
        '<div class="row"><span class="badge ' + (r.passed ? 'pass' : 'fail') + '">' + (r.passed ? 'PASSED' : 'FAILED') + ' (' + r.durationMs + 'ms)</span>' +
        '<button class="primary" onclick="runOne(\\'' + s.id + '\\')">重新运行</button></div></div>' +
        '<p class="muted">' + esc(s.description) + '</p>' +
        (r.error ? '<div class="assertion fail"><strong>Error:</strong> ' + esc(r.error) + '</div>' : '') +
        '</div>' +
        '<div class="section"><h3 style="margin:0 0 10px">校验断言 (' + r.assertions.length + ')</h3>' + assertionsHtml + '</div>' +
        '<div class="section"><div class="row" style="margin-bottom:10px"><h3 style="margin:0">跨服务完整调用链路 (' + r.traces.length + ' 跳，点击展开请求/返回报文)</h3>' +
        '<button onclick="toggleAllTraces()">展开/收起全部报文</button></div>' + tracesHtml + '</div>';
    }

    function toggleAllTraces() {
      const bodies = document.querySelectorAll('.trace-body');
      const anyClosed = Array.from(bodies).some((b) => !b.classList.contains('open'));
      bodies.forEach((b) => b.classList.toggle('open', anyClosed));
    }

    async function runOne(id) {
      selectedId = id;
      results[id] = { running: true };
      renderSidebar();
      renderDetail();
      try {
        const resp = await fetch('/api/run/' + encodeURIComponent(id), { method: 'POST' });
        results[id] = await resp.json();
      } catch (err) {
        results[id] = { id, passed: false, durationMs: 0, assertions: [], traces: [], error: String(err) };
      }
      renderSidebar();
      renderDetail();
    }

    document.getElementById('runAllBtn').addEventListener('click', async () => {
      runningAll = true;
      document.getElementById('runAllBtn').disabled = true;
      for (const s of scenarios) {
        await runOne(s.id);
      }
      runningAll = false;
      document.getElementById('runAllBtn').disabled = false;
      renderSidebar();
    });

    loadScenarios();
  </script>
</body>
</html>`;
}
