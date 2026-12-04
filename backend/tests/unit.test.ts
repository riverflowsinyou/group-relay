import { describe, expect, it, vi } from 'vitest';
import {
  AGENT_TOOLS,
  ALL_ACCOUNT_STATUSES,
  isAllowedAccountTransition,
  isTerminalAccountStatus,
  type AccountStatus,
} from '@group-relay/shared';
import {
  capToolResultContent,
  parseAndValidateTurnResponse,
  truncateChars,
  truncateUtf8Bytes,
  validateToolCall,
} from '../src/agent/agentRunner.js';
import { resolveSequenceSteps } from '../src/sequences/sequenceService.js';
import { hashPassword, verifyPassword } from '../src/db/pool.js';
import { ApiError, errorHandler, requestIdMiddleware, toIsoOrNull } from '../src/errors.js';

describe('Pure Unit Tests — Domain Logic & Abnormal Inputs', () => {
  // ---------------------------------------------------------------
  // A1: Exhaustive 6x6 Account State Transition Matrix (36 cells)
  // ---------------------------------------------------------------
  describe('A1: Account state transition matrix (all 36 pairs)', () => {
    const expectedAllowed: Record<AccountStatus, AccountStatus[]> = {
      idle: ['online', 'suspended', 'session_expired'],
      online: ['idle', 'rate_limited', 'disconnected', 'suspended', 'session_expired'],
      rate_limited: ['online', 'disconnected', 'suspended', 'session_expired'],
      disconnected: ['idle', 'online', 'suspended', 'session_expired'],
      suspended: [],
      session_expired: [],
    };

    it('matches every single cell of the exam A1 matrix (including disallowing all self-transitions)', () => {
      for (const from of ALL_ACCOUNT_STATUSES) {
        for (const to of ALL_ACCOUNT_STATUSES) {
          const shouldAllow = expectedAllowed[from].includes(to);
          expect(
            isAllowedAccountTransition(from, to),
            `transition ${from} -> ${to} should be ${shouldAllow}`
          ).toBe(shouldAllow);
        }
        // Self-transition is ALWAYS illegal
        expect(isAllowedAccountTransition(from, from)).toBe(false);
      }
    });

    it('identifies terminal statuses accurately', () => {
      expect(isTerminalAccountStatus('suspended')).toBe(true);
      expect(isTerminalAccountStatus('session_expired')).toBe(true);
      expect(isTerminalAccountStatus('idle')).toBe(false);
      expect(isTerminalAccountStatus('online')).toBe(false);
      expect(isTerminalAccountStatus('rate_limited')).toBe(false);
      expect(isTerminalAccountStatus('disconnected')).toBe(false);
    });
  });

  // ---------------------------------------------------------------
  // 2.2 + A5: Agent Tools Schema, Turn Response Parsing & Tool Validation
  // ---------------------------------------------------------------
  describe('2.2 + A5: Agent tool definitions, turn parser, validator, and truncation', () => {
    it('defines exactly the 4 required tools with JSON Schema required covering all properties', () => {
      expect(AGENT_TOOLS.map((t) => t.name)).toEqual([
        'get_recent_messages',
        'send_message',
        'kick_user',
        'finish',
      ]);
      for (const tool of AGENT_TOOLS) {
        expect(tool.input_schema.type).toBe('object');
        const propKeys = Object.keys(tool.input_schema.properties);
        expect(tool.input_schema.required.sort()).toEqual(propKeys.sort());
      }
    });

    it('parses valid end_turn and tool_use responses', () => {
      const endTurn = parseAndValidateTurnResponse(
        200,
        JSON.stringify({ stop_reason: 'end_turn', content: [{ type: 'text', text: 'All good' }] })
      );
      expect(endTurn).toEqual({ ok: true, stopReason: 'end_turn', text: 'All good' });

      const toolUse = parseAndValidateTurnResponse(
        200,
        JSON.stringify({
          stop_reason: 'tool_use',
          content: [{ type: 'tool_use', id: 'tu_1', name: 'finish', input: { summary: 'done' } }],
        })
      );
      expect(toolUse).toEqual({
        ok: true,
        stopReason: 'tool_use',
        toolUse: { id: 'tu_1', name: 'finish', input: { summary: 'done' } },
      });
    });

    it('rejects all abnormal / malformed / mismatched agent turn responses as BAD_JSON', () => {
      const validBody = JSON.stringify({
        stop_reason: 'end_turn',
        content: [{ type: 'text', text: 'ok' }],
      });

      // Non-2xx status
      expect(parseAndValidateTurnResponse(500, validBody).ok).toBe(false);
      expect(parseAndValidateTurnResponse(400, validBody).ok).toBe(false);
      expect(parseAndValidateTurnResponse(503, validBody).ok).toBe(false);

      // Invalid JSON, markdown fence, text before/after JSON, non-object JSON
      expect(parseAndValidateTurnResponse(200, 'not json').ok).toBe(false);
      expect(parseAndValidateTurnResponse(200, '```json\n' + validBody + '\n```').ok).toBe(false);
      expect(parseAndValidateTurnResponse(200, 'Sure: ' + validBody + ' thanks').ok).toBe(false);
      expect(parseAndValidateTurnResponse(200, '[]').ok).toBe(false);
      expect(parseAndValidateTurnResponse(200, '"hello"').ok).toBe(false);

      // Missing/invalid stop_reason
      expect(parseAndValidateTurnResponse(200, JSON.stringify({ content: [{ type: 'text', text: 'x' }] })).ok).toBe(false);
      expect(parseAndValidateTurnResponse(200, JSON.stringify({ stop_reason: 'max_tokens', content: [{ type: 'text', text: 'x' }] })).ok).toBe(false);

      // Content length !== 1 (0 blocks or 2 blocks)
      expect(parseAndValidateTurnResponse(200, JSON.stringify({ stop_reason: 'end_turn', content: [] })).ok).toBe(false);
      expect(
        parseAndValidateTurnResponse(
          200,
          JSON.stringify({
            stop_reason: 'end_turn',
            content: [
              { type: 'text', text: 'a' },
              { type: 'text', text: 'b' },
            ],
          })
        ).ok
      ).toBe(false);

      // Mismatched stop_reason and block type
      expect(
        parseAndValidateTurnResponse(
          200,
          JSON.stringify({
            stop_reason: 'end_turn',
            content: [{ type: 'tool_use', id: 'tu_1', name: 'finish', input: { summary: 'x' } }],
          })
        ).ok
      ).toBe(false);
      expect(
        parseAndValidateTurnResponse(
          200,
          JSON.stringify({
            stop_reason: 'tool_use',
            content: [{ type: 'text', text: 'oops' }],
          })
        ).ok
      ).toBe(false);

      // Malformed tool_use block fields
      expect(
        parseAndValidateTurnResponse(
          200,
          JSON.stringify({
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: '', name: 'finish', input: { summary: 'x' } }],
          })
        ).ok
      ).toBe(false);
      expect(
        parseAndValidateTurnResponse(
          200,
          JSON.stringify({
            stop_reason: 'tool_use',
            content: [{ type: 'tool_use', id: 'tu_1', name: 'finish', input: ['not-obj'] }],
          })
        ).ok
      ).toBe(false);
    });

    it('validates tool names and schemas strictly (UNKNOWN_TOOL / INVALID_INPUT)', () => {
      // Unknown tool
      const unknown = validateToolCall('drop_database', {});
      expect(unknown.ok).toBe(false);
      if (!unknown.ok) expect(unknown.code).toBe('UNKNOWN_TOOL');

      // Missing required params
      const missingKey = validateToolCall('send_message', { text: 'hello' });
      expect(missingKey.ok).toBe(false);
      if (!missingKey.ok) expect(missingKey.code).toBe('INVALID_INPUT');

      // Extra unexpected param
      const extraParam = validateToolCall('finish', { summary: 'ok', extra: 123 });
      expect(extraParam.ok).toBe(false);
      if (!extraParam.ok) expect(extraParam.code).toBe('INVALID_INPUT');

      // Invalid types & boundary values
      expect(validateToolCall('get_recent_messages', { limit: '10' }).ok).toBe(false);
      expect(validateToolCall('get_recent_messages', { limit: NaN }).ok).toBe(false);
      expect(validateToolCall('get_recent_messages', { limit: 0 }).ok).toBe(false);
      expect(validateToolCall('get_recent_messages', { limit: -5 }).ok).toBe(false);
      expect(validateToolCall('send_message', { text: '   ', idempotency_key: 'k1' }).ok).toBe(false);
      expect(validateToolCall('kick_user', { platform_user_id: 'u1', reason: '' }).ok).toBe(false);

      // Valid inputs (including limit: 100000 which runtime caps at 50)
      expect(validateToolCall('get_recent_messages', { limit: 100000 })).toEqual({ ok: true });
      expect(validateToolCall('send_message', { text: 'hi', idempotency_key: 'k-1' })).toEqual({ ok: true });
      expect(validateToolCall('kick_user', { platform_user_id: 'u1', reason: 'spam' })).toEqual({ ok: true });
      expect(validateToolCall('finish', { summary: 'done' })).toEqual({ ok: true });
    });

    it('enforces UTF-8 2KB rawResponse cap, 200-char summary cap, and 8KB tool_result cap', () => {
      // Multi-byte UTF-8 Chinese string truncation to <= 2048 bytes without replacement char
      const longZh = '中文测试内容'.repeat(400);
      const cut = truncateUtf8Bytes(longZh, 2048);
      expect(Buffer.byteLength(cut, 'utf8')).toBeLessThanOrEqual(2048);
      expect(cut.includes('\uFFFD')).toBe(false);

      // 200 char summary cap
      const longSummary = 'a'.repeat(350);
      const shortSummary = truncateChars(longSummary, 200);
      expect(shortSummary.length).toBeLessThanOrEqual(200);
      expect(shortSummary.endsWith('...')).toBe(true);

      // 8KB tool_result cap
      const hugePayload = JSON.stringify({ data: 'x'.repeat(12000) });
      const capped = capToolResultContent(hugePayload);
      expect(Buffer.byteLength(capped, 'utf8')).toBeLessThanOrEqual(8192);
      const parsed = JSON.parse(capped);
      expect(parsed.truncated).toBe(true);
    });
  });

  // ---------------------------------------------------------------
  // B1 + S8: Sequence Placeholder Resolution, Inheritance & Preflight Errors
  // ---------------------------------------------------------------
  describe('B1 + S8: resolveSequenceSteps placeholder rules & varSources', () => {
    const template = [
      { index: 3, accountRole: 'member' as const, text: '汇总：{event} / {location} / {note_2}', delaySeconds: 5 },
      { index: 1, accountRole: 'admin' as const, text: '{event} 将于 {time} 开始', delaySeconds: 10 },
      { index: 2, accountRole: 'member' as const, text: '提醒：{event} 的资料在 {location}', delaySeconds: 5 },
    ];

    it('sorts steps by index, handles vars/stepVars empty strings, and tracks originating varSources', () => {
      const resolved = resolveSequenceSteps(
        template,
        { event: '季度会', time: '09:30', location: '' }, // "" in vars = unset
        {
          '2': { location: '共享盘/Q2', event: '' }, // "" in stepVars = unchanged!
          '3': { note_2: '请准时参加' },
        }
      );

      expect(resolved.map((s) => s.index)).toEqual([1, 2, 3]);
      expect(resolved[0].resolvedText).toBe('季度会 将于 09:30 开始');
      expect(resolved[0].varSources).toEqual({ event: 'default', time: 'default' });

      expect(resolved[1].resolvedText).toBe('提醒：季度会 的资料在 共享盘/Q2');
      expect(resolved[1].varSources).toEqual({ event: 'default', location: 'step:2' });

      expect(resolved[2].resolvedText).toBe('汇总：季度会 / 共享盘/Q2 / 请准时参加');
      expect(resolved[2].resolvedVars).toEqual({
        event: '季度会',
        location: '共享盘/Q2',
        note_2: '请准时参加',
      });
      // location inherited from step 2 MUST keep varSources = 'step:2'!
      expect(resolved[2].varSources).toEqual({
        event: 'default',
        location: 'step:2',
        note_2: 'step:3',
      });
    });

    it('throws 422 UNRESOLVED_PLACEHOLDER with exact stepIndex & key when vars has empty string or key is missing', () => {
      try {
        resolveSequenceSteps(template, { event: '季度会', time: '09:30', location: '' }, {});
        expect.unreachable('should have thrown UNRESOLVED_PLACEHOLDER');
      } catch (err) {
        expect(err).toBeInstanceOf(ApiError);
        const apiErr = err as ApiError;
        expect(apiErr.status).toBe(422);
        expect(apiErr.code).toBe('UNRESOLVED_PLACEHOLDER');
        expect(apiErr.extra).toEqual({ stepIndex: 2, key: 'location' });
      }

      try {
        resolveSequenceSteps(
          template,
          { event: '季度会', time: '09:30' },
          { '2': { location: '盘/Q2' } }
        );
        expect.unreachable('should have thrown UNRESOLVED_PLACEHOLDER at step 3');
      } catch (err) {
        const apiErr = err as ApiError;
        expect(apiErr.status).toBe(422);
        expect(apiErr.code).toBe('UNRESOLVED_PLACEHOLDER');
        expect(apiErr.extra).toEqual({ stepIndex: 3, key: 'note_2' });
      }
    });
  });

  // ---------------------------------------------------------------
  // A0 + 2.3: Password Hashing, Error Handler & ISO Timestamps
  // ---------------------------------------------------------------
  describe('A0 + 2.3: Password hashing, errorHandler, and ISO timestamps', () => {
    it('hashes and verifies passwords securely with random salts', () => {
      const h1 = hashPassword('secret123');
      const h2 = hashPassword('secret123');
      expect(h1).not.toBe(h2); // different random salts
      expect(verifyPassword('secret123', h1)).toBe(true);
      expect(verifyPassword('wrong', h1)).toBe(false);
      expect(verifyPassword('secret123', 'corrupted-format')).toBe(false);
    });

    it('formats ApiError, JSON parse errors, and 500 errors with uniform { error: { code, message, requestId } }', () => {
      const makeRes = () => {
        const res: any = { statusCode: 0, body: null, headers: {} as Record<string, string> };
        res.status = (s: number) => {
          res.statusCode = s;
          return res;
        };
        res.json = (b: unknown) => {
          res.body = b;
          return res;
        };
        res.setHeader = (k: string, v: string) => {
          res.headers[k] = v;
        };
        return res;
      };

      // requestIdMiddleware propagates x-request-id
      const req: any = { header: (k: string) => (k === 'x-request-id' ? 'req-fixed-1' : undefined) };
      const res1 = makeRes();
      const next = vi.fn();
      requestIdMiddleware(req, res1, next);
      expect(req.requestId).toBe('req-fixed-1');
      expect(res1.headers['x-request-id']).toBe('req-fixed-1');

      // ApiError with extra business fields
      errorHandler(
        new ApiError(422, 'UNRESOLVED_PLACEHOLDER', 'Missing key', { stepIndex: 3, key: 'foo' }),
        req,
        res1,
        next
      );
      expect(res1.statusCode).toBe(422);
      expect(res1.body).toEqual({
        error: {
          code: 'UNRESOLVED_PLACEHOLDER',
          message: 'Missing key',
          requestId: 'req-fixed-1',
          stepIndex: 3,
          key: 'foo',
        },
      });

      // Malformed JSON body error -> 400 VALIDATION_ERROR
      const res2 = makeRes();
      errorHandler({ type: 'entity.parse.failed' }, req, res2, next);
      expect(res2.statusCode).toBe(400);
      expect(res2.body.error.code).toBe('VALIDATION_ERROR');
      expect(res2.body.error.requestId).toBe('req-fixed-1');

      // Unknown internal error -> 500 INTERNAL_ERROR
      const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
      const res3 = makeRes();
      errorHandler(new Error('boom'), req, res3, next);
      expect(res3.statusCode).toBe(500);
      expect(res3.body.error.code).toBe('INTERNAL_ERROR');
      spy.mockRestore();
    });

    it('formats dates as ISO 8601 UTC strings and returns null when absent', () => {
      expect(toIsoOrNull(null)).toBeNull();
      expect(toIsoOrNull(undefined)).toBeNull();
      expect(toIsoOrNull(new Date('2026-09-26T08:00:00.000Z'))).toBe('2026-09-26T08:00:00.000Z');
      expect(toIsoOrNull('2026-09-26T08:00:00Z')).toBe('2026-09-26T08:00:00.000Z');
    });
  });
});
