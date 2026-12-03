import http, { IncomingMessage, ServerResponse } from 'node:http';
import { URL } from 'node:url';
import { SCENARIOS, runScenario } from './scenarios.js';
import { renderWorkbenchHtml } from './ui.js';

const PORT = Number(process.env.WORKBENCH_PORT || 4004);
const BACKEND_URL = (process.env.BACKEND_URL || 'http://127.0.0.1:3000').replace(/\/+$/, '');
const GATEWAY_URL = (process.env.GATEWAY_URL || 'http://127.0.0.1:4001').replace(/\/+$/, '');
const AGENT_URL = (process.env.AGENT_URL || 'http://127.0.0.1:4002').replace(/\/+$/, '');

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

const server = http.createServer(async (req: IncomingMessage, res: ServerResponse) => {
  try {
    const url = new URL(req.url || '/', 'http://localhost');
    const path = url.pathname;
    const method = req.method || 'GET';

    if (method === 'GET' && path === '/health') {
      return sendJson(res, 200, {
        ok: true,
        service: 'test-workbench',
        scenarioCount: SCENARIOS.length,
        targets: { backendUrl: BACKEND_URL, gatewayUrl: GATEWAY_URL, agentUrl: AGENT_URL },
      });
    }

    if (method === 'GET' && path === '/') {
      const html = renderWorkbenchHtml();
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Content-Length': Buffer.byteLength(html),
      });
      res.end(html);
      return;
    }

    if (method === 'GET' && path === '/api/scenarios') {
      return sendJson(res, 200, {
        scenarios: SCENARIOS.map(({ id, category, title, description }) => ({
          id,
          category,
          title,
          description,
        })),
      });
    }

    const runMatch = path.match(/^\/api\/run\/([^/]+)$/);
    if (method === 'POST' && runMatch) {
      const id = decodeURIComponent(runMatch[1]);
      const def = SCENARIOS.find((s) => s.id === id);
      if (!def) {
        return sendJson(res, 404, { error: `Unknown scenario: ${id}` });
      }
      const result = await runScenario(def, {
        backendUrl: BACKEND_URL,
        gatewayUrl: GATEWAY_URL,
        agentUrl: AGENT_URL,
      });
      return sendJson(res, 200, result);
    }

    if (method === 'POST' && path === '/api/run-all') {
      const results = [];
      for (const def of SCENARIOS) {
        results.push(
          await runScenario(def, {
            backendUrl: BACKEND_URL,
            gatewayUrl: GATEWAY_URL,
            agentUrl: AGENT_URL,
          })
        );
      }
      const passedCount = results.filter((r) => r.passed).length;
      return sendJson(res, 200, {
        total: results.length,
        passed: passedCount,
        failed: results.length - passedCount,
        results,
      });
    }

    sendJson(res, 404, { error: `Not found: ${method} ${path}` });
  } catch (err) {
    console.error('[test-workbench] error:', err);
    sendJson(res, 500, { error: String(err) });
  }
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`[test-workbench] listening on http://127.0.0.1:${PORT} (${SCENARIOS.length} scenarios)`);
});
