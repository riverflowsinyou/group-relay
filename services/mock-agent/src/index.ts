import http, { IncomingMessage, ServerResponse } from 'node:http';
import { URL } from 'node:url';

const REQUIRED_TOOLS: Record<string, string[]> = {
  get_recent_messages: ['limit'],
  send_message: ['text', 'idempotency_key'],
  kick_user: ['platform_user_id', 'reason'],
  finish: ['summary'],
};

interface AgentMessageBlock {
  type: string;
  text?: string;
  id?: string;
  name?: string;
  input?: Record<string, unknown>;
  tool_use_id?: string;
  content?: string;
  is_error?: boolean;
}

interface AgentMessage {
  role: 'user' | 'assistant';
  content: AgentMessageBlock[];
}

export type MockAgentScenario =
  | 'default'
  | 's5_retry_same_key'
  | 's6_bad_json_and_unknown_tool'
  | 'three_bad_json'
  | 'bad_json_surrounded_by_text'
  | 'invalid_shape_two_blocks'
  | 'audit_fail_then_recover'
  | 'duplicate_tool_use_id'
  | 'invalid_input'
  | 'infinite_loop'
  | 'huge_limit'
  | 'kick_trigger_sender'
  | 'slow_timeout'
  | 'end_turn_direct';

export type AuditMode =
  | 'pass'
  | 'fail'
  | '500'
  | 'bad_json'
  | 'missing_verdict'
  | 'unknown_verdict'
  | 'fail_twice_then_pass'
  | 'hang';

export interface AgentTraceEntry {
  id: number;
  timestamp: string;
  tsMs: number;
  service: 'mock-agent';
  kind: 'http';
  method: string;
  path: string;
  status: number;
  durationMs: number;
  requestBody?: unknown;
  responseBody?: unknown;
}

interface RunSession {
  runId: string;
  turnCount: number;
  lastToolUseId: string;
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) return {};
  return JSON.parse(raw) as Record<string, unknown>;
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

function sendRaw(res: ServerResponse, status: number, text: string, contentType = 'text/plain'): void {
  res.writeHead(status, {
    'Content-Type': contentType,
    'Content-Length': Buffer.byteLength(text),
  });
  res.end(text);
}

function validateTools(tools: unknown): { ok: boolean; reason?: string } {
  if (!Array.isArray(tools) || tools.length !== 4) {
    return { ok: false, reason: 'tools must contain exactly 4 tool definitions' };
  }
  const seen = new Set<string>();
  for (const t of tools) {
    if (!t || typeof t !== 'object') return { ok: false, reason: 'tool entry must be object' };
    const tool = t as Record<string, unknown>;
    const name = tool.name;
    if (typeof name !== 'string' || !(name in REQUIRED_TOOLS)) {
      return { ok: false, reason: `unexpected tool name: ${String(name)}` };
    }
    if (seen.has(name)) return { ok: false, reason: `duplicate tool: ${name}` };
    seen.add(name);

    const schema = tool.input_schema as Record<string, unknown> | undefined;
    if (!schema || typeof schema !== 'object' || schema.type !== 'object') {
      return { ok: false, reason: `invalid input_schema for ${name}` };
    }
    const props = schema.properties as Record<string, unknown> | undefined;
    const required = schema.required as unknown;
    if (!props || typeof props !== 'object' || !Array.isArray(required)) {
      return { ok: false, reason: `missing properties or required for ${name}` };
    }
    for (const reqKey of REQUIRED_TOOLS[name]) {
      if (!(reqKey in props) || !required.includes(reqKey)) {
        return { ok: false, reason: `required must include ${reqKey} for ${name}` };
      }
    }
  }
  return { ok: true };
}

export class MockAgentServer {
  private server: http.Server;
  private sessions = new Map<string, RunSession>();
  private scenario: MockAgentScenario = 'default';
  private auditMode: AuditMode = 'pass';
  private auditCallsPerRun = new Map<string, number>();
  private turnDelayMs = 20;
  private traces: AgentTraceEntry[] = [];
  private nextTraceId = 1;

  public stats = {
    turnCalls: [] as Array<{ runId: string; messageCount: number; at: number }>,
    auditCalls: [] as Array<{ text: string; groupId: string; at: number }>,
  };

  constructor() {
    this.server = http.createServer((req, res) => {
      void this.handleRequest(req, res).catch((err) => {
        console.error('[mock-agent] unhandled error:', err);
        if (!res.headersSent) {
          sendJson(res, 500, { code: 'INTERNAL_ERROR', message: String(err) });
        }
      });
    });
  }

  public reset(): void {
    this.sessions.clear();
    this.scenario = 'default';
    this.auditMode = 'pass';
    this.auditCallsPerRun.clear();
    this.turnDelayMs = 20;
    this.traces = [];
    this.nextTraceId = 1;
    this.stats = { turnCalls: [], auditCalls: [] };
  }

  private pushTrace(entry: Omit<AgentTraceEntry, 'id'>): void {
    this.traces.push({ id: this.nextTraceId++, ...entry });
    if (this.traces.length > 600) {
      this.traces.splice(0, this.traces.length - 600);
    }
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url || '/', 'http://localhost');
    const path = url.pathname;
    const method = req.method || 'GET';

    if (method === 'GET' && path === '/health') {
      return sendJson(res, 200, { ok: true, service: 'mock-agent', scenario: this.scenario, auditMode: this.auditMode });
    }

    if (method === 'POST' && path === '/admin/reset') {
      this.reset();
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && path === '/admin/config') {
      const body = await readJsonBody(req);
      if (typeof body.scenario === 'string') this.scenario = body.scenario as MockAgentScenario;
      if (typeof body.auditMode === 'string') this.auditMode = body.auditMode as AuditMode;
      if (typeof body.turnDelayMs === 'number') this.turnDelayMs = body.turnDelayMs;
      return sendJson(res, 200, { ok: true, scenario: this.scenario, auditMode: this.auditMode, turnDelayMs: this.turnDelayMs });
    }

    if (method === 'GET' && path === '/admin/stats') {
      return sendJson(res, 200, { stats: this.stats, scenario: this.scenario, auditMode: this.auditMode });
    }

    if (method === 'GET' && path === '/admin/traces') {
      return sendJson(res, 200, { traces: this.traces });
    }

    if (method === 'DELETE' && path === '/admin/traces') {
      this.traces = [];
      return sendJson(res, 200, { ok: true });
    }

    // Wrap response to trace /agent/turn and /agent/audit
    const traceStart = Date.now();
    let capturedReqBody: unknown = undefined;
    let capturedStatus = 200;
    const origWriteHead = res.writeHead.bind(res);
    const origEnd = res.end.bind(res);
    if (path.startsWith('/agent/')) {
      res.writeHead = ((statusCode: number, ...args: any[]) => {
        capturedStatus = statusCode;
        return (origWriteHead as any)(statusCode, ...args);
      }) as typeof res.writeHead;
      res.end = ((chunk?: any, ...args: any[]) => {
        let respBody: unknown = undefined;
        if (chunk !== undefined && chunk !== null) {
          const text = Buffer.isBuffer(chunk) ? chunk.toString('utf8') : String(chunk);
          try {
            respBody = JSON.parse(text);
          } catch {
            respBody = text.slice(0, 600);
          }
        }
        this.pushTrace({
          timestamp: new Date(traceStart).toISOString(),
          tsMs: traceStart,
          service: 'mock-agent',
          kind: 'http',
          method,
          path,
          status: capturedStatus,
          durationMs: Date.now() - traceStart,
          requestBody: capturedReqBody,
          responseBody: respBody,
        });
        return (origEnd as any)(chunk, ...args);
      }) as typeof res.end;
    }

    // POST /agent/audit
    if (method === 'POST' && path === '/agent/audit') {
      const body = await readJsonBody(req);
      capturedReqBody = body;
      const text = String(body.text ?? '');
      const groupId = String(body.groupId ?? '');
      this.stats.auditCalls.push({ text, groupId, at: Date.now() });

      const key = `${groupId}:${text}`;
      const attempt = (this.auditCallsPerRun.get(key) || 0) + 1;
      this.auditCallsPerRun.set(key, attempt);

      if (this.auditMode === 'hang') {
        // Deliberately never respond (client should time out)
        return;
      }
      if (this.auditMode === '500') {
        return sendJson(res, 500, { error: 'audit internal failure' });
      }
      if (this.auditMode === 'bad_json') {
        return sendRaw(res, 200, '```json\n{"verdict":"pass"}\n```', 'application/json');
      }
      if (this.auditMode === 'missing_verdict') {
        return sendJson(res, 200, { reason: 'verdict field missing' });
      }
      if (this.auditMode === 'unknown_verdict') {
        return sendJson(res, 200, { verdict: 'maybe', reason: 'uncertain' });
      }
      if (this.auditMode === 'fail') {
        return sendJson(res, 200, { verdict: 'fail', reason: 'Content policy violation' });
      }
      if (this.auditMode === 'fail_twice_then_pass') {
        if (attempt <= 2) {
          return sendJson(res, 500, { error: 'transient audit error' });
        }
        return sendJson(res, 200, { verdict: 'pass', reason: 'passed on retry 3' });
      }

      // Default pass (unless text explicitly contains FORBIDDEN_WORD)
      if (text.includes('FORBIDDEN_WORD')) {
        return sendJson(res, 200, { verdict: 'fail', reason: 'Blocked keyword detected' });
      }
      return sendJson(res, 200, { verdict: 'pass', reason: 'Looks safe' });
    }

    // POST /agent/turn
    if (method === 'POST' && path === '/agent/turn') {
      const body = await readJsonBody(req);
      capturedReqBody = {
        runId: body.runId,
        toolCount: Array.isArray(body.tools) ? body.tools.length : 0,
        messageCount: Array.isArray(body.messages) ? body.messages.length : 0,
        lastMessage: Array.isArray(body.messages) ? body.messages[body.messages.length - 1] : null,
      };
      const runId = typeof body.runId === 'string' ? body.runId : '';
      if (!runId) {
        return sendJson(res, 400, { code: 'RUN_ID_REQUIRED', message: 'runId is required' });
      }

      const toolsCheck = validateTools(body.tools);
      if (!toolsCheck.ok) {
        return sendJson(res, 400, { code: 'TOOLS_INVALID', message: toolsCheck.reason });
      }

      const messages = (Array.isArray(body.messages) ? body.messages : []) as AgentMessage[];
      this.stats.turnCalls.push({ runId, messageCount: messages.length, at: Date.now() });

      let session = this.sessions.get(runId);
      if (!session) {
        session = { runId, turnCount: 0, lastToolUseId: '' };
        this.sessions.set(runId, session);
      }
      session.turnCount += 1;

      if (this.turnDelayMs > 0) {
        await new Promise((r) => setTimeout(r, this.turnDelayMs));
      }

      // Parse trigger context from messages[0]
      let triggerCtx: {
        groupId?: string;
        triggerMessages?: Array<{ msgId: string; senderPlatformUserId: string; text: string; sentAt: string }>;
        policy?: { autoKickEnabled?: boolean };
        ownPlatformUserIds?: string[];
      } = {};
      try {
        const firstText = messages[0]?.content?.[0]?.text;
        if (firstText) triggerCtx = JSON.parse(firstText);
      } catch {
        // ignore
      }

      const turn = session.turnCount;

      if (this.scenario === 'slow_timeout') {
        // Never respond so client times out with TURN_TIMEOUT
        return;
      }

      if (this.scenario === 'end_turn_direct') {
        return sendJson(res, 200, {
          stop_reason: 'end_turn',
          content: [{ type: 'text', text: 'Reviewed group activity, no reply needed.' }],
        });
      }

      if (this.scenario === 'three_bad_json') {
        return sendRaw(res, 200, '```json\n{"stop_reason":"end_turn","content":[{"type":"text","text":"oops"}]}\n```', 'application/json');
      }

      if (this.scenario === 'bad_json_surrounded_by_text') {
        if (turn === 1) {
          return sendRaw(
            res,
            200,
            'Sure! Here is the JSON: {"stop_reason":"end_turn","content":[{"type":"text","text":"hi"}]} Hope that helps!',
            'application/json'
          );
        }
        return sendJson(res, 200, {
          stop_reason: 'end_turn',
          content: [{ type: 'text', text: 'Recovered from wrapped text response.' }],
        });
      }

      if (this.scenario === 'invalid_shape_two_blocks') {
        if (turn === 1) {
          return sendJson(res, 200, {
            stop_reason: 'end_turn',
            content: [
              { type: 'text', text: 'block 1' },
              { type: 'text', text: 'block 2' },
            ],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'end_turn',
          content: [{ type: 'text', text: 'Recovered from invalid 2-block shape.' }],
        });
      }

      if (this.scenario === 'audit_fail_then_recover') {
        const key = `audit_idem_${runId}`;
        if (turn === 1) {
          // Contains FORBIDDEN_WORD -> audit returns fail -> AUDIT_REJECTED (key must NOT be consumed!)
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_1`,
                name: 'send_message',
                input: { text: 'Contains FORBIDDEN_WORD', idempotency_key: key },
              },
            ],
          });
        }
        if (turn === 2) {
          // Reuses SAME idempotency_key with clean text -> must pass audit & send!
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_2`,
                name: 'send_message',
                input: { text: 'Clean rephrased message after audit rejection', idempotency_key: key },
              },
            ],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_3`,
              name: 'finish',
              input: { summary: 'Rephrased and sent after AUDIT_REJECTED with same idempotency_key' },
            },
          ],
        });
      }

      if (this.scenario === 's6_bad_json_and_unknown_tool') {
        if (turn === 1) {
          return sendRaw(res, 200, 'Here is my response:\n```json\n{"stop_reason":"end_turn"}\n```', 'application/json');
        }
        if (turn === 2) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: `tu_${runId}_2`, name: 'delete_universe', input: {} }],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: `tu_${runId}_3`, name: 'finish', input: { summary: 'Recovered from protocol errors and finished' } }],
        });
      }

      if (this.scenario === 'duplicate_tool_use_id') {
        if (turn === 1) {
          session.lastToolUseId = `tu_dup_${runId}`;
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: session.lastToolUseId, name: 'get_recent_messages', input: { limit: 5 } }],
          });
        }
        if (turn === 2) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: session.lastToolUseId, name: 'get_recent_messages', input: { limit: 5 } }],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: `tu_ok_${runId}`, name: 'finish', input: { summary: 'Done after duplicate tool_use_id' } }],
        });
      }

      if (this.scenario === 'invalid_input') {
        if (turn === 1) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: `tu_${runId}_1`, name: 'send_message', input: { text: 'missing key' } }],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: `tu_${runId}_2`, name: 'finish', input: { summary: 'Recovered from invalid input' } }],
        });
      }

      if (this.scenario === 'infinite_loop') {
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: `tu_${runId}_${turn}`, name: 'get_recent_messages', input: { limit: 10 } }],
        });
      }

      if (this.scenario === 'huge_limit') {
        if (turn === 1) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: `tu_${runId}_1`, name: 'get_recent_messages', input: { limit: 100000 } }],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: `tu_${runId}_2`, name: 'finish', input: { summary: 'Handled huge limit cleanly' } }],
        });
      }

      if (this.scenario === 's5_retry_same_key') {
        const key = `idem_${runId}_1`;
        if (turn === 1) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_1`,
                name: 'send_message',
                input: { text: 'Idempotent reply for S5', idempotency_key: key },
              },
            ],
          });
        }
        if (turn === 2) {
          // Retry with SAME idempotency_key and NEW tool_use.id!
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_2`,
                name: 'send_message',
                input: { text: 'Idempotent reply for S5', idempotency_key: key },
              },
            ],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_3`,
              name: 'finish',
              input: { summary: 'Confirmed idempotent send_message result' },
            },
          ],
        });
      }

      if (this.scenario === 'kick_trigger_sender') {
        const target = triggerCtx.triggerMessages?.[0]?.senderPlatformUserId || 'ext_spammer';
        if (turn === 1) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_1`,
                name: 'kick_user',
                input: { platform_user_id: target, reason: 'Detected spam violation' },
              },
            ],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_2`,
              name: 'finish',
              input: { summary: `Attempted kick on ${target}` },
            },
          ],
        });
      }

      // Default realistic scenario:
      // 1) get_recent_messages
      // 2) if message contains "kickme" / "spam" -> kick_user, else send_message reply
      // 3) finish
      const triggerText = triggerCtx.triggerMessages?.map((m) => m.text).join(' | ') || '';
      const triggerSender = triggerCtx.triggerMessages?.[0]?.senderPlatformUserId || 'unknown';

      if (turn === 1) {
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_1`,
              name: 'get_recent_messages',
              input: { limit: 10 },
            },
          ],
        });
      }

      if (turn === 2) {
        if (/\b(spam|kickme)\b/i.test(triggerText)) {
          return sendJson(res, 200, {
            stop_reason: 'tool_use',
            content: [
              {
                type: 'tool_use',
                id: `tu_${runId}_2`,
                name: 'kick_user',
                input: { platform_user_id: triggerSender, reason: 'Spam keyword detected' },
              },
            ],
          });
        }
        return sendJson(res, 200, {
          stop_reason: 'tool_use',
          content: [
            {
              type: 'tool_use',
              id: `tu_${runId}_2`,
              name: 'send_message',
              input: {
                text: `Auto-reply: received "${triggerText.slice(0, 80)}"`,
                idempotency_key: `reply_${runId}`,
              },
            },
          ],
        });
      }

      return sendJson(res, 200, {
        stop_reason: 'tool_use',
        content: [
          {
            type: 'tool_use',
            id: `tu_${runId}_3`,
            name: 'finish',
            input: { summary: `Handled ${triggerCtx.triggerMessages?.length || 1} message(s) in group.` },
          },
        ],
      });
    }

    sendJson(res, 404, { code: 'NOT_FOUND', message: `Unknown route: ${method} ${path}` });
  }

  public listen(port: number): Promise<number> {
    return new Promise((resolve) => {
      this.server.listen(port, '127.0.0.1', () => {
        const addr = this.server.address();
        const actualPort = typeof addr === 'object' && addr ? addr.port : port;
        resolve(actualPort);
      });
    });
  }

  public close(): Promise<void> {
    return new Promise((resolve) => this.server.close(() => resolve()));
  }
}

const isMain = process.argv[1] && import.meta.url.endsWith(process.argv[1].replace(/\\/g, '/'));
if (isMain || process.env.MOCK_AGENT_STANDALONE === '1') {
  const port = Number(process.env.MOCK_AGENT_PORT || 4002);
  const agent = new MockAgentServer();
  agent.listen(port).then((p) => {
    console.log(`[mock-agent] listening on http://127.0.0.1:${p}`);
  });
}
