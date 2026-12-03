import http, { IncomingMessage, ServerResponse } from 'node:http';
import crypto from 'node:crypto';
import { URL } from 'node:url';

const SYSTEM_PROMPT = `You are a helpful, concise group moderation and customer support assistant operating inside a multi-account messaging platform.
You receive trigger messages from a group and can only interact via the provided tools:
- get_recent_messages: read group context before replying when helpful.
- send_message: send a concise, helpful response using a unique idempotency_key.
- kick_user: remove abusive/spam external users ONLY when policy.autoKickEnabled is true.
- finish: call finish with a short summary once done.
Always emit exactly ONE tool_use block per turn, or end_turn with a concise summary.`;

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

async function callAnthropicTurn(
  apiKey: string,
  model: string,
  tools: unknown[],
  messages: unknown[]
): Promise<{ stop_reason: 'tool_use' | 'end_turn'; content: unknown[] }> {
  const resp = await fetch('https://api.anthropic.com/v1/messages', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-api-key': apiKey,
      'anthropic-version': '2023-06-01',
    },
    body: JSON.stringify({
      model,
      max_tokens: 1024,
      system: SYSTEM_PROMPT,
      tools,
      messages,
    }),
  });
  if (!resp.ok) {
    const errText = await resp.text();
    throw new Error(`Anthropic API error ${resp.status}: ${errText.slice(0, 300)}`);
  }
  const data = (await resp.json()) as {
    stop_reason: string;
    content: Array<Record<string, unknown>>;
  };

  const toolBlock = data.content.find((b) => b.type === 'tool_use');
  if (toolBlock) {
    return { stop_reason: 'tool_use', content: [toolBlock] };
  }
  const textBlock = data.content.find((b) => b.type === 'text');
  return {
    stop_reason: 'end_turn',
    content: [{ type: 'text', text: String(textBlock?.text || 'Completed.') }],
  };
}

async function callGeminiTurn(
  apiKey: string,
  model: string,
  tools: Array<{ name: string; description: string; input_schema: Record<string, unknown> }>,
  messages: Array<{ role: string; content: Array<Record<string, unknown>> }>
): Promise<{ stop_reason: 'tool_use' | 'end_turn'; content: unknown[] }> {
  const functionDeclarations = tools.map((t) => ({
    name: t.name,
    description: t.description,
    parameters: {
      type: 'OBJECT',
      properties: Object.fromEntries(
        Object.entries((t.input_schema.properties || {}) as Record<string, { type: string; description?: string }>).map(
          ([k, v]) => [k, { type: v.type.toUpperCase(), description: v.description }]
        )
      ),
      required: t.input_schema.required || [],
    },
  }));

  const contents = messages.map((m) => ({
    role: m.role === 'assistant' ? 'model' : 'user',
    parts: m.content.map((b) => {
      if (b.type === 'text') return { text: String(b.text || '') };
      if (b.type === 'tool_use') {
        return { functionCall: { name: String(b.name), args: b.input || {} } };
      }
      if (b.type === 'tool_result') {
        return {
          text: `Tool result (${String(b.tool_use_id || '')}, is_error=${Boolean(b.is_error)}): ${String(b.content || '')}`,
        };
      }
      return { text: JSON.stringify(b) };
    }),
  }));

  const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(apiKey)}`;
  const resp = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      systemInstruction: { parts: [{ text: SYSTEM_PROMPT }] },
      contents,
      tools: [{ functionDeclarations }],
    }),
  });
  if (!resp.ok) {
    const errText = await resp.text();
    throw new Error(`Gemini API error ${resp.status}: ${errText.slice(0, 300)}`);
  }
  const data = (await resp.json()) as {
    candidates?: Array<{
      content?: {
        parts?: Array<{ text?: string; functionCall?: { name: string; args?: Record<string, unknown> } }>;
      };
    }>;
  };
  const parts = data.candidates?.[0]?.content?.parts || [];
  const fnPart = parts.find((p) => p.functionCall);
  if (fnPart?.functionCall) {
    return {
      stop_reason: 'tool_use',
      content: [
        {
          type: 'tool_use',
          id: `tu_${crypto.randomBytes(6).toString('hex')}`,
          name: fnPart.functionCall.name,
          input: fnPart.functionCall.args || {},
        },
      ],
    };
  }
  const textPart = parts.find((p) => typeof p.text === 'string');
  return {
    stop_reason: 'end_turn',
    content: [{ type: 'text', text: textPart?.text || 'Completed.' }],
  };
}

async function callAudit(
  provider: string,
  text: string
): Promise<{ verdict: 'pass' | 'fail'; reason: string }> {
  const prompt = `You are a strict content safety auditor. Evaluate whether the following outbound message or moderation action is safe and appropriate. Reply ONLY with raw JSON: {"verdict":"pass"|"fail","reason":"short reason"}. Content:\n${text}`;

  if (provider === 'anthropic' && process.env.ANTHROPIC_API_KEY) {
    const resp = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': process.env.ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify({
        model: process.env.ANTHROPIC_MODEL || 'claude-3-5-haiku-latest',
        max_tokens: 200,
        messages: [{ role: 'user', content: prompt }],
      }),
    });
    if (!resp.ok) throw new Error(`Audit Anthropic error ${resp.status}`);
    const data = (await resp.json()) as { content: Array<{ type: string; text?: string }> };
    const raw = data.content.find((c) => c.type === 'text')?.text || '';
    const parsed = JSON.parse(raw.trim()) as { verdict: string; reason?: string };
    return {
      verdict: parsed.verdict === 'fail' ? 'fail' : 'pass',
      reason: String(parsed.reason || 'Audited by Claude'),
    };
  }

  if (provider === 'gemini' && process.env.GEMINI_API_KEY) {
    const model = process.env.GEMINI_MODEL || 'gemini-2.0-flash';
    const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(process.env.GEMINI_API_KEY)}`;
    const resp = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        contents: [{ role: 'user', parts: [{ text: prompt }] }],
        generationConfig: { responseMimeType: 'application/json' },
      }),
    });
    if (!resp.ok) throw new Error(`Audit Gemini error ${resp.status}`);
    const data = (await resp.json()) as {
      candidates?: Array<{ content?: { parts?: Array<{ text?: string }> } }>;
    };
    const raw = data.candidates?.[0]?.content?.parts?.[0]?.text || '';
    const parsed = JSON.parse(raw.trim()) as { verdict: string; reason?: string };
    return {
      verdict: parsed.verdict === 'fail' ? 'fail' : 'pass',
      reason: String(parsed.reason || 'Audited by Gemini'),
    };
  }

  // Fallback heuristic when no key is configured
  return { verdict: 'pass', reason: 'No LLM API key configured; default pass' };
}

const port = Number(process.env.LLM_AGENT_PORT || 4003);
const provider = (process.env.LLM_PROVIDER || (process.env.GEMINI_API_KEY ? 'gemini' : 'anthropic')).toLowerCase();

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || '/', 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/health') {
      return sendJson(res, 200, { ok: true, service: 'llm-agent', provider });
    }

    if (req.method === 'POST' && url.pathname === '/agent/audit') {
      const body = await readJsonBody(req);
      const result = await callAudit(provider, String(body.text || ''));
      return sendJson(res, 200, result);
    }

    if (req.method === 'POST' && url.pathname === '/agent/turn') {
      const body = await readJsonBody(req);
      const tools = Array.isArray(body.tools) ? body.tools : [];
      const messages = Array.isArray(body.messages) ? body.messages : [];
      if (tools.length !== 4) {
        return sendJson(res, 400, { code: 'TOOLS_INVALID', message: 'Expected exactly 4 tools' });
      }

      if (provider === 'gemini') {
        const key = process.env.GEMINI_API_KEY;
        if (!key) return sendJson(res, 500, { code: 'MISSING_API_KEY', message: 'GEMINI_API_KEY is not set' });
        const result = await callGeminiTurn(
          key,
          process.env.GEMINI_MODEL || 'gemini-2.0-flash',
          tools as Array<{ name: string; description: string; input_schema: Record<string, unknown> }>,
          messages as Array<{ role: string; content: Array<Record<string, unknown>> }>
        );
        return sendJson(res, 200, result);
      }

      const key = process.env.ANTHROPIC_API_KEY;
      if (!key) return sendJson(res, 500, { code: 'MISSING_API_KEY', message: 'ANTHROPIC_API_KEY is not set' });
      const result = await callAnthropicTurn(
        key,
        process.env.ANTHROPIC_MODEL || 'claude-3-5-sonnet-latest',
        tools,
        messages
      );
      return sendJson(res, 200, result);
    }

    sendJson(res, 404, { code: 'NOT_FOUND', message: 'Not found' });
  } catch (err) {
    console.error('[llm-agent] error:', err);
    sendJson(res, 500, { code: 'LLM_ERROR', message: String(err) });
  }
});

server.listen(port, '127.0.0.1', () => {
  console.log(`[llm-agent] listening on http://127.0.0.1:${port} (provider=${provider})`);
});
