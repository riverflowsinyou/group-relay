import crypto from 'node:crypto';
import type pg from 'pg';
import {
  AGENT_TOOLS,
  type AgentErrorCode,
  type AgentRunEndReason,
  type AgentRunStatus,
  type AgentStepKind,
  type WsEventFrame,
} from '@group-relay/shared';
import { ApiError } from '../errors.js';
import { withTransaction } from '../db/pool.js';
import { GatewayClient, GatewayHttpError } from '../gateway/gatewayClient.js';
import type { AccountService } from '../accounts/accountService.js';
import type { InboundNonOwnMessage, MessageService } from '../messages/messageService.js';
import type { WsHub } from '../ws/wsHub.js';

const MAX_STEPS = 12;
const MAX_CONSECUTIVE_PROTOCOL_ERRORS = 3;
const MAX_RAW_RESPONSE_BYTES = 2048;
const MAX_TOOL_RESULT_BYTES = 8192;
const MAX_RESULT_SUMMARY_CHARS = 200;
const SEND_WAIT_TIMEOUT_MS = 5000;
const LEASE_SECONDS = 15;
const LEASE_HEARTBEAT_MS = 4000;

interface AgentContentBlock {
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
  content: AgentContentBlock[];
}

export interface AgentRunStepDto {
  kind: AgentStepKind;
  toolUseId: string | null;
  name: string | null;
  input: Record<string, unknown> | null;
  resultSummary: string | null;
  isError: boolean;
  errorCode: string | null;
  auditVerdict: string | null;
  rawResponse: string | null;
}

export interface AgentRunDto {
  id: string;
  groupId: string;
  status: AgentRunStatus;
  endReason: AgentRunEndReason | null;
  summary: string | null;
  createdAt: string;
  finishedAt: string | null;
  steps?: AgentRunStepDto[];
}

export function truncateUtf8Bytes(input: string, maxBytes: number): string {
  const buf = Buffer.from(input, 'utf8');
  if (buf.length <= maxBytes) return input;
  let sliced = buf.subarray(0, maxBytes).toString('utf8');
  // Strip any incomplete trailing surrogate/replacement character
  if (sliced.endsWith('\uFFFD')) {
    sliced = sliced.slice(0, -1);
  }
  return sliced;
}

export function truncateChars(input: string, maxChars: number): string {
  if (input.length <= maxChars) return input;
  return input.slice(0, maxChars - 3) + '...';
}

export function capToolResultContent(contentJson: string, maxBytes = MAX_TOOL_RESULT_BYTES): string {
  if (Buffer.byteLength(contentJson, 'utf8') <= maxBytes) {
    return contentJson;
  }
  const truncatedPreview = truncateUtf8Bytes(contentJson, maxBytes - 100);
  return JSON.stringify({ truncated: true, data: truncatedPreview });
}

export function parseAndValidateTurnResponse(
  status: number,
  rawText: string
):
  | { ok: false; reason: string }
  | { ok: true; stopReason: 'end_turn'; text: string }
  | {
      ok: true;
      stopReason: 'tool_use';
      toolUse: { id: string; name: string; input: Record<string, unknown> };
    } {
  if (status < 200 || status >= 300) {
    return { ok: false, reason: `Agent returned HTTP ${status}` };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch {
    return { ok: false, reason: 'Agent response body is not valid JSON' };
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, reason: 'Agent response must be a JSON object' };
  }

  const obj = parsed as Record<string, unknown>;
  const stopReason = obj.stop_reason;
  const content = obj.content;

  if (stopReason !== 'tool_use' && stopReason !== 'end_turn') {
    return { ok: false, reason: 'Missing or invalid stop_reason' };
  }
  if (!Array.isArray(content) || content.length !== 1) {
    return { ok: false, reason: 'content must be an array with exactly 1 block' };
  }

  const block = content[0] as Record<string, unknown> | null;
  if (!block || typeof block !== 'object') {
    return { ok: false, reason: 'content[0] must be an object' };
  }

  if (stopReason === 'end_turn') {
    if (block.type !== 'text' || typeof block.text !== 'string') {
      return { ok: false, reason: 'end_turn requires a single text block' };
    }
    return { ok: true, stopReason: 'end_turn', text: block.text };
  }

  // stop_reason === 'tool_use'
  if (
    block.type !== 'tool_use' ||
    typeof block.id !== 'string' ||
    !block.id ||
    typeof block.name !== 'string' ||
    !block.name ||
    !block.input ||
    typeof block.input !== 'object' ||
    Array.isArray(block.input)
  ) {
    return { ok: false, reason: 'tool_use requires a single tool_use block with id, name, and object input' };
  }

  return {
    ok: true,
    stopReason: 'tool_use',
    toolUse: {
      id: block.id,
      name: block.name,
      input: block.input as Record<string, unknown>,
    },
  };
}

export function validateToolCall(
  name: string,
  input: Record<string, unknown>
): { ok: true } | { ok: false; code: 'UNKNOWN_TOOL' | 'INVALID_INPUT'; message: string; hint: string } {
  const def = AGENT_TOOLS.find((t) => t.name === name);
  if (!def) {
    return {
      ok: false,
      code: 'UNKNOWN_TOOL',
      message: `Unknown tool "${name}"`,
      hint: `Allowed tools: ${AGENT_TOOLS.map((t) => t.name).join(', ')}`,
    };
  }

  const required = def.input_schema.required;
  const props = def.input_schema.properties;
  for (const key of required) {
    if (!(key in input)) {
      return {
        ok: false,
        code: 'INVALID_INPUT',
        message: `Missing required parameter "${key}" for tool "${name}"`,
        hint: `Required fields: ${required.join(', ')}`,
      };
    }
  }

  for (const [key, val] of Object.entries(input)) {
    if (!(key in props)) {
      return {
        ok: false,
        code: 'INVALID_INPUT',
        message: `Unexpected parameter "${key}" for tool "${name}"`,
        hint: `Allowed fields: ${Object.keys(props).join(', ')}`,
      };
    }
    const expectedType = props[key].type;
    if (expectedType === 'number') {
      if (typeof val !== 'number' || !Number.isFinite(val) || val <= 0) {
        return {
          ok: false,
          code: 'INVALID_INPUT',
          message: `Parameter "${key}" must be a positive finite number`,
          hint: 'Provide a positive number.',
        };
      }
    } else if (expectedType === 'string') {
      if (typeof val !== 'string' || !val.trim()) {
        return {
          ok: false,
          code: 'INVALID_INPUT',
          message: `Parameter "${key}" must be a non-empty string`,
          hint: 'Provide a non-empty string.',
        };
      }
    }
  }

  return { ok: true };
}

function buildErrorToolResult(code: AgentErrorCode, message: string, hint?: string): string {
  const obj: Record<string, string> = { code, message };
  if (hint) obj.hint = hint;
  return JSON.stringify(obj);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export class AgentRunner {
  private activeRunIds = new Set<string>();
  private runLoopPromises = new Map<string, Promise<void>>();
  private turnAbortControllers = new Set<AbortController>();
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private stopped = false;
  private workerId = `worker_${crypto.randomBytes(4).toString('hex')}`;
  private leaseCheckTimer: NodeJS.Timeout | null = null;
  private unsubInbound: (() => void) | null = null;

  constructor(
    private readonly pool: pg.Pool,
    private readonly agentUrl: string,
    private readonly gateway: GatewayClient,
    private readonly accountService: AccountService,
    private readonly messageService: MessageService,
    private readonly wsHub: WsHub,
    private readonly options: {
      turnTimeoutMs: number;
      auditTimeoutMs: number;
      wallClockMs: number;
    }
  ) {}

  public async start(): Promise<void> {
    this.stopped = false;
    this.unsubInbound = this.messageService.onInboundNonOwnMessage((msg) => {
      void this.onNewExternalMessage(msg).catch((err) => {
        console.error('[agentRunner] onNewExternalMessage error:', err);
      });
    });

    // Crash recovery: resume any running agent runs left from previous process
    await this.resumeInterruptedRuns();

    // Periodic check for expired leases (multi-instance safety) and pending triggers
    this.leaseCheckTimer = setInterval(() => {
      if (!this.stopped) {
        void this.resumeInterruptedRuns().catch(() => {});
      }
    }, 2000);

    // Heartbeat: keep leases of runs this worker is executing alive
    this.heartbeatTimer = setInterval(() => {
      if (this.stopped || this.activeRunIds.size === 0) return;
      void this.pool
        .query(
          `UPDATE agent_runs
           SET lease_expires_at = NOW() + ($3 || ' seconds')::interval
           WHERE id = ANY($1::uuid[]) AND worker_id = $2 AND status = 'running'`,
          [Array.from(this.activeRunIds), this.workerId, String(LEASE_SECONDS)]
        )
        .catch(() => {});
    }, LEASE_HEARTBEAT_MS);
  }

  public async stop(): Promise<void> {
    this.stopped = true;
    if (this.unsubInbound) {
      this.unsubInbound();
      this.unsubInbound = null;
    }
    if (this.leaseCheckTimer) {
      clearInterval(this.leaseCheckTimer);
      this.leaseCheckTimer = null;
    }
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    // Abort in-flight /agent/turn calls (late responses are discarded anyway), wait for loops to exit
    for (const c of this.turnAbortControllers) c.abort();
    const loops = Array.from(this.runLoopPromises.values());
    if (loops.length > 0) {
      await Promise.race([Promise.allSettled(loops), sleep(7000)]);
    }
    // Release leases so a restarted / other instance can resume immediately
    try {
      await this.pool.query(
        `UPDATE agent_runs SET worker_id = NULL, lease_expires_at = NULL
         WHERE worker_id = $1 AND status = 'running'`,
        [this.workerId]
      );
    } catch {
      // pool may already be closing
    }
  }

  public async getAgentRun(runId: string, includeSteps = true): Promise<AgentRunDto> {
    const runRes = await this.pool.query<{
      id: string;
      group_id: string;
      status: AgentRunStatus;
      end_reason: AgentRunEndReason | null;
      summary: string | null;
      created_at: Date;
      finished_at: Date | null;
    }>(
      `SELECT id, group_id, status, end_reason, summary, created_at, finished_at
       FROM agent_runs WHERE id = $1`,
      [runId]
    );
    const run = runRes.rows[0];
    if (!run) {
      throw new ApiError(404, 'AGENT_RUN_NOT_FOUND', `Agent run ${runId} not found`);
    }

    const dto: AgentRunDto = {
      id: run.id,
      groupId: run.group_id,
      status: run.status,
      endReason: run.status === 'running' ? null : run.end_reason,
      summary: run.summary,
      createdAt: run.created_at.toISOString(),
      finishedAt: run.finished_at ? run.finished_at.toISOString() : null,
    };

    if (includeSteps) {
      const stepsRes = await this.pool.query<{
        kind: AgentStepKind;
        tool_use_id: string | null;
        name: string | null;
        input: Record<string, unknown> | null;
        result_summary: string | null;
        is_error: boolean;
        error_code: string | null;
        audit_verdict: string | null;
        raw_response: string | null;
      }>(
        `SELECT kind, tool_use_id, name, input, result_summary, is_error, error_code, audit_verdict, raw_response
         FROM agent_run_steps
         WHERE run_id = $1
         ORDER BY step_index ASC, id ASC`,
        [runId]
      );

      dto.steps = stepsRes.rows.map((s) => ({
        kind: s.kind,
        toolUseId: s.tool_use_id,
        name: s.name,
        input: s.input,
        resultSummary: s.result_summary,
        isError: s.is_error,
        errorCode: s.error_code,
        auditVerdict: s.audit_verdict,
        rawResponse: s.raw_response,
      }));
    }

    return dto;
  }

  public async listGroupAgentRuns(groupId: string): Promise<AgentRunDto[]> {
    const res = await this.pool.query<{
      id: string;
      group_id: string;
      status: AgentRunStatus;
      end_reason: AgentRunEndReason | null;
      summary: string | null;
      created_at: Date;
      finished_at: Date | null;
    }>(
      `SELECT id, group_id, status, end_reason, summary, created_at, finished_at
       FROM agent_runs
       WHERE group_id = $1
       ORDER BY created_at DESC
       LIMIT 30`,
      [groupId]
    );
    return res.rows.map((r) => ({
      id: r.id,
      groupId: r.group_id,
      status: r.status,
      endReason: r.status === 'running' ? null : r.end_reason,
      summary: r.summary,
      createdAt: r.created_at.toISOString(),
      finishedAt: r.finished_at ? r.finished_at.toISOString() : null,
    }));
  }

  /**
   * A5.1: Enqueue non-own message as pending trigger and attempt to start a run if none is active.
   */
  public async onNewExternalMessage(msg: InboundNonOwnMessage): Promise<void> {
    // The pending trigger row was already written atomically with the message (MessageService).
    await this.tryStartPendingRunForGroup(msg.groupId);
  }

  /**
   * Atomically claim all pending triggers for groupId and create a single running agent_run
   * protected by PostgreSQL unique partial index `idx_agent_runs_one_running_per_group`.
   */
  private async tryStartPendingRunForGroup(groupId: string): Promise<string | null> {
    if (this.stopped) return null;

    let createdRunId: string | null = null;
    const events: WsEventFrame[] = [];

    try {
      await withTransaction(this.pool, async (client) => {
        const groupRes = await client.query<{
          id: string;
          gateway_group_id: string;
          status: string;
          agent_enabled: boolean;
          auto_kick_enabled: boolean;
        }>(
          `SELECT id, gateway_group_id, status, agent_enabled, auto_kick_enabled
           FROM groups WHERE id = $1 FOR SHARE`,
          [groupId]
        );
        const group = groupRes.rows[0];
        if (!group || group.status !== 'active' || !group.agent_enabled) {
          return;
        }

        // Check if a running run already exists
        const existingRun = await client.query(
          "SELECT id FROM agent_runs WHERE group_id = $1 AND status = 'running'",
          [groupId]
        );
        if (existingRun.rows.length > 0) return;

        // Claim all pending triggers ordered by sent_at ASC
        const pendingRes = await client.query<{
          id: string;
          msg_id: string;
          sender_platform_user_id: string;
          text: string;
          sent_at: Date;
        }>(
          `SELECT id::text, msg_id, sender_platform_user_id, text, sent_at
           FROM agent_pending_triggers
           WHERE group_id = $1
           ORDER BY sent_at ASC, id ASC
           FOR UPDATE`,
          [groupId]
        );
        if (pendingRes.rows.length === 0) return;

        const ownAccs = await client.query<{ platform_user_id: string }>(
          'SELECT platform_user_id FROM accounts WHERE platform_user_id IS NOT NULL ORDER BY id ASC'
        );

        const triggerMessages = pendingRes.rows.map((p) => ({
          msgId: p.msg_id,
          senderPlatformUserId: p.sender_platform_user_id,
          text: p.text,
          sentAt: p.sent_at.toISOString(),
        }));

        const triggerContext = {
          groupId: group.gateway_group_id,
          triggerMessages,
          policy: { autoKickEnabled: group.auto_kick_enabled },
          ownPlatformUserIds: ownAccs.rows.map((r) => r.platform_user_id),
        };

        const initialMessages: AgentMessage[] = [
          {
            role: 'user',
            content: [{ type: 'text', text: JSON.stringify(triggerContext) }],
          },
        ];

        const runId = crypto.randomUUID();
        await client.query(
          `INSERT INTO agent_runs (
             id, group_id, status, trigger_messages, messages_history,
             worker_id, lease_expires_at
           ) VALUES ($1, $2, 'running', $3::jsonb, $4::jsonb, $5, NOW() + interval '15 seconds')`,
          [runId, groupId, JSON.stringify(triggerMessages), JSON.stringify(initialMessages), this.workerId]
        );

        const pendingIds = pendingRes.rows.map((p) => p.id);
        await client.query('DELETE FROM agent_pending_triggers WHERE id = ANY($1::bigint[])', [
          pendingIds,
        ]);

        events.push(
          await this.wsHub.insertEventInTx(client, 'agent_run', {
            runId,
            groupId,
            status: 'running',
            endReason: null,
          })
        );
        createdRunId = runId;
      });
    } catch (err: unknown) {
      // Unique index violation means another instance/caller started a run concurrently -> safe!
      if (err && typeof err === 'object' && 'code' in err && (err as { code?: string }).code === '23505') {
        return null;
      }
      throw err;
    }

    if (createdRunId) {
      this.wsHub.broadcastAll(events);
      this.launchRunLoop(createdRunId);
    }
    return createdRunId;
  }

  private async resumeInterruptedRuns(): Promise<void> {
    // 1. Claim running runs whose lease is free or expired (owner crashed / released on shutdown).
    //    A run with a live lease held by another instance is NEVER taken over.
    const runs = await this.pool.query<{ id: string }>(
      `SELECT id FROM agent_runs
       WHERE status = 'running'
         AND (lease_expires_at IS NULL OR lease_expires_at < NOW())`
    );

    for (const r of runs.rows) {
      if (this.activeRunIds.has(r.id)) continue;
      const claimed = await this.pool.query(
        `UPDATE agent_runs
         SET worker_id = $2, lease_expires_at = NOW() + ($3 || ' seconds')::interval, updated_at = NOW()
         WHERE id = $1 AND status = 'running'
           AND (lease_expires_at IS NULL OR lease_expires_at < NOW())
         RETURNING id`,
        [r.id, this.workerId, String(LEASE_SECONDS)]
      );
      if (claimed.rows.length > 0) {
        this.launchRunLoop(r.id);
      }
    }

    // 2. Also check any groups with pending triggers and no active run
    const pendingGroups = await this.pool.query<{ group_id: string }>(
      `SELECT DISTINCT pt.group_id
       FROM agent_pending_triggers pt
       JOIN groups g ON g.id = pt.group_id
       WHERE g.status = 'active' AND g.agent_enabled = TRUE
         AND NOT EXISTS (
           SELECT 1 FROM agent_runs ar WHERE ar.group_id = pt.group_id AND ar.status = 'running'
         )`
    );
    for (const row of pendingGroups.rows) {
      await this.tryStartPendingRunForGroup(row.group_id);
    }
  }

  private launchRunLoop(runId: string): void {
    if (this.activeRunIds.has(runId)) return;
    this.activeRunIds.add(runId);
    const p = this.executeRun(runId)
      .catch((err) => {
        if (!this.stopped) console.error(`[agentRunner] executeRun(${runId}) unexpected error:`, err);
      })
      .finally(() => {
        this.activeRunIds.delete(runId);
        this.runLoopPromises.delete(runId);
      });
    this.runLoopPromises.set(runId, p);
  }

  private async finishRun(
    runId: string,
    groupId: string,
    status: Exclude<AgentRunStatus, 'running'>,
    endReason: AgentRunEndReason,
    summary?: string | null
  ): Promise<void> {
    const events: WsEventFrame[] = [];
    await withTransaction(this.pool, async (client) => {
      const upd = await client.query(
        `UPDATE agent_runs
         SET status = $2,
             end_reason = $3,
             summary = COALESCE($4, summary),
             finished_at = NOW(),
             updated_at = NOW()
         WHERE id = $1 AND status = 'running'
         RETURNING id`,
        [runId, status, endReason, summary ?? null]
      );
      if (upd.rows.length > 0) {
        events.push(
          await this.wsHub.insertEventInTx(client, 'agent_run', {
            runId,
            groupId,
            status,
            endReason,
          })
        );
      }
    });
    this.wsHub.broadcastAll(events);

    // Immediately trigger next run if pending messages accumulated during this run (A5.1)
    if (!this.stopped) {
      await this.tryStartPendingRunForGroup(groupId);
    }
  }

  private async executeRun(runId: string): Promise<void> {
    // First, recover any in-flight tool execution interrupted by a prior crash (A5.8)
    await this.recoverInFlightToolExecution(runId);

    while (!this.stopped) {
      // Load fresh run state from DB
      const runRes = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        group_status: string;
        agent_enabled: boolean;
        auto_kick_enabled: boolean;
        status: AgentRunStatus;
        messages_history: AgentMessage[];
        step_count: number;
        consecutive_protocol_errors: number;
        active_elapsed_ms: number;
        cancel_requested: boolean;
      }>(
        `SELECT r.id, r.group_id, g.gateway_group_id, g.status AS group_status,
                g.agent_enabled, g.auto_kick_enabled, r.status, r.messages_history,
                r.step_count, r.consecutive_protocol_errors, r.active_elapsed_ms, r.cancel_requested
         FROM agent_runs r
         JOIN groups g ON g.id = r.group_id
         WHERE r.id = $1`,
        [runId]
      );
      const run = runRes.rows[0];
      if (!run || run.status !== 'running') return;

      // Renew worker lease; if another worker owns it now, stop executing
      const leaseRes = await this.pool.query(
        `UPDATE agent_runs SET lease_expires_at = NOW() + ($3 || ' seconds')::interval
         WHERE id = $1 AND worker_id = $2 RETURNING id`,
        [runId, this.workerId, String(LEASE_SECONDS)]
      );
      if (leaseRes.rows.length === 0) return;

      // Check external cancellation (A5.10)
      if (run.cancel_requested || run.group_status !== 'active' || !run.agent_enabled) {
        await this.finishRun(runId, run.group_id, 'cancelled', 'cancelled');
        return;
      }

      // Check step budget (A5.2: max 12 steps)
      if (run.step_count >= MAX_STEPS) {
        await this.finishRun(runId, run.group_id, 'failed', 'budget_exhausted');
        return;
      }

      // Check active wall-clock budget (A5.2: max 60s, excluding downtime)
      if (run.active_elapsed_ms >= this.options.wallClockMs) {
        await this.finishRun(runId, run.group_id, 'failed', 'wall_clock');
        return;
      }

      // Check consecutive protocol error limit (A5.2: 3 in a row)
      if (run.consecutive_protocol_errors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
        await this.finishRun(runId, run.group_id, 'failed', 'protocol_errors');
        return;
      }

      const remainingWallClockMs = Math.max(100, this.options.wallClockMs - run.active_elapsed_ms);
      const turnTimeoutMs = Math.min(this.options.turnTimeoutMs, remainingWallClockMs);

      const stepStartedAt = Date.now();
      const nextStepIndex = run.step_count + 1;
      const history: AgentMessage[] = Array.isArray(run.messages_history)
        ? [...run.messages_history]
        : [];

      // Call POST /agent/turn
      const turnResult = await this.callAgentTurn(runId, history, turnTimeoutMs);
      const turnDurationMs = Date.now() - stepStartedAt;

      if (this.stopped) return; // Process shutting down; leave state clean for restart

      // Case 1: Turn timeout
      if (turnResult.kind === 'timeout') {
        const nextProtoErrors = run.consecutive_protocol_errors + 1;
        const nextElapsed = run.active_elapsed_ms + turnDurationMs;
        history.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: 'PROTOCOL_ERROR TURN_TIMEOUT: Agent turn request timed out. Please respond concisely.',
            },
          ],
        });
        await this.recordProtocolErrorStep({
          runId,
          stepIndex: nextStepIndex,
          errorCode: 'TURN_TIMEOUT',
          rawResponse: null,
          summary: 'Agent turn timed out',
          history,
          consecutiveProtocolErrors: nextProtoErrors,
          activeElapsedMs: nextElapsed,
        });

        if (nextElapsed >= this.options.wallClockMs) {
          await this.finishRun(runId, run.group_id, 'failed', 'wall_clock');
          return;
        }
        if (nextProtoErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun(runId, run.group_id, 'failed', 'protocol_errors');
          return;
        }
        continue;
      }

      const rawTruncated = truncateUtf8Bytes(turnResult.rawText, MAX_RAW_RESPONSE_BYTES);

      // Case 2: Non-2xx or invalid JSON / invalid shape -> BAD_JSON
      const parsed = this.parseAndValidateTurnResponse(turnResult.status, turnResult.rawText);
      if (!parsed.ok) {
        const nextProtoErrors = run.consecutive_protocol_errors + 1;
        const nextElapsed = run.active_elapsed_ms + turnDurationMs;
        history.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: `PROTOCOL_ERROR BAD_JSON: ${parsed.reason}`,
            },
          ],
        });
        await this.recordProtocolErrorStep({
          runId,
          stepIndex: nextStepIndex,
          errorCode: 'BAD_JSON',
          rawResponse: rawTruncated,
          summary: parsed.reason,
          history,
          consecutiveProtocolErrors: nextProtoErrors,
          activeElapsedMs: nextElapsed,
        });

        if (nextProtoErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun(runId, run.group_id, 'failed', 'protocol_errors');
          return;
        }
        continue;
      }

      // Case 3: stop_reason === 'end_turn'
      if (parsed.stopReason === 'end_turn') {
        const nextElapsed = run.active_elapsed_ms + turnDurationMs;
        history.push({
          role: 'assistant',
          content: [{ type: 'text', text: parsed.text }],
        });
        await withTransaction(this.pool, async (client) => {
          await client.query(
            `INSERT INTO agent_run_steps (
               run_id, step_index, kind, result_summary, is_error, raw_response
             ) VALUES ($1, $2, 'final', $3, FALSE, $4)`,
            [runId, nextStepIndex, truncateChars(parsed.text, MAX_RESULT_SUMMARY_CHARS), rawTruncated]
          );
          await client.query(
            `UPDATE agent_runs
             SET step_count = $2,
                 consecutive_protocol_errors = 0,
                 active_elapsed_ms = $3,
                 messages_history = $4::jsonb,
                 updated_at = NOW()
             WHERE id = $1`,
            [runId, nextStepIndex, nextElapsed, JSON.stringify(history)]
          );
        });
        await this.finishRun(runId, run.group_id, 'finished', 'final', parsed.text);
        return;
      }

      // Case 4: stop_reason === 'tool_use'
      const { id: toolUseId, name: toolName, input: toolInput } = parsed.toolUse;

      // 4a. Check duplicate tool_use.id FIRST (2.2 & A5.3)
      const dupCheck = await this.pool.query(
        'SELECT 1 FROM agent_tool_executions WHERE run_id = $1 AND tool_use_id = $2',
        [runId, toolUseId]
      );
      if (dupCheck.rows.length > 0) {
        const nextProtoErrors = run.consecutive_protocol_errors + 1;
        const nextElapsed = run.active_elapsed_ms + turnDurationMs;
        history.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: `PROTOCOL_ERROR DUPLICATE_TOOL_USE_ID: tool_use.id "${toolUseId}" was already used in this run.`,
            },
          ],
        });
        await this.recordProtocolErrorStep({
          runId,
          stepIndex: nextStepIndex,
          errorCode: 'DUPLICATE_TOOL_USE_ID',
          rawResponse: rawTruncated,
          summary: `Duplicate tool_use.id: ${toolUseId}`,
          history,
          consecutiveProtocolErrors: nextProtoErrors,
          activeElapsedMs: nextElapsed,
        });

        if (nextProtoErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun(runId, run.group_id, 'failed', 'protocol_errors');
          return;
        }
        continue;
      }

      // Record seen tool_use_id immediately
      const assistantBlock: AgentContentBlock = {
        type: 'tool_use',
        id: toolUseId,
        name: toolName,
        input: toolInput,
      };

      // 4b. Validate tool name & input schema (A5.3: append assistant tool_use + is_error tool_result)
      const schemaValidation = this.validateToolCall(toolName, toolInput);
      if (!schemaValidation.ok) {
        const nextProtoErrors = run.consecutive_protocol_errors + 1;
        const nextElapsed = run.active_elapsed_ms + turnDurationMs;
        const errContent = buildErrorToolResult(
          schemaValidation.code,
          schemaValidation.message,
          schemaValidation.hint
        );
        history.push({ role: 'assistant', content: [assistantBlock] });
        history.push({
          role: 'user',
          content: [
            {
              type: 'tool_result',
              tool_use_id: toolUseId,
              content: errContent,
              is_error: true,
            },
          ],
        });
        await withTransaction(this.pool, async (client) => {
          await client.query(
            `INSERT INTO agent_tool_executions (run_id, tool_use_id, tool_name, input, state, result_json)
             VALUES ($1, $2, $3, $4::jsonb, 'completed', $5::jsonb)`,
            [runId, toolUseId, toolName, JSON.stringify(toolInput), errContent]
          );
          await client.query(
            `INSERT INTO agent_run_steps (
               run_id, step_index, kind, tool_use_id, name, input,
               result_summary, is_error, error_code, raw_response
             ) VALUES ($1, $2, 'tool_use', $3, $4, $5::jsonb, $6, TRUE, $7, $8)`,
            [
              runId,
              nextStepIndex,
              toolUseId,
              toolName,
              JSON.stringify(toolInput),
              truncateChars(schemaValidation.message, MAX_RESULT_SUMMARY_CHARS),
              schemaValidation.code,
              rawTruncated,
            ]
          );
          await client.query(
            `UPDATE agent_runs
             SET step_count = $2,
                 consecutive_protocol_errors = $3,
                 active_elapsed_ms = $4,
                 messages_history = $5::jsonb,
                 updated_at = NOW()
             WHERE id = $1`,
            [runId, nextStepIndex, nextProtoErrors, nextElapsed, JSON.stringify(history)]
          );
        });

        if (nextProtoErrors >= MAX_CONSECUTIVE_PROTOCOL_ERRORS) {
          await this.finishRun(runId, run.group_id, 'failed', 'protocol_errors');
          return;
        }
        continue;
      }

      // Valid tool call! Reset consecutive_protocol_errors to 0 and persist execution checkpoint BEFORE running tool.
      const stepId = await withTransaction(this.pool, async (client) => {
        const stepKind: AgentStepKind = toolName === 'finish' ? 'final' : 'tool_use';
        const stepIns = await client.query<{ id: string }>(
          `INSERT INTO agent_run_steps (
             run_id, step_index, kind, tool_use_id, name, input, raw_response
           ) VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)
           RETURNING id::text`,
          [runId, nextStepIndex, stepKind, toolUseId, toolName, JSON.stringify(toolInput), rawTruncated]
        );
        const insertedStepId = Number(stepIns.rows[0].id);

        await client.query(
          `INSERT INTO agent_tool_executions (run_id, tool_use_id, tool_name, input, state, step_id)
           VALUES ($1, $2, $3, $4::jsonb, 'received', $5)`,
          [runId, toolUseId, toolName, JSON.stringify(toolInput), insertedStepId]
        );
        await client.query(
          `UPDATE agent_runs
           SET step_count = $2,
               consecutive_protocol_errors = 0,
               active_elapsed_ms = $3,
               updated_at = NOW()
           WHERE id = $1`,
          [runId, nextStepIndex, run.active_elapsed_ms + turnDurationMs]
        );
        return insertedStepId;
      });

      // Execute the tool and persist its result
      const execStartedAt = Date.now();
      const execOutcome = await this.executeTool({
        runId,
        groupId: run.group_id,
        gatewayGroupId: run.gateway_group_id,
        autoKickEnabled: run.auto_kick_enabled,
        toolUseId,
        toolName,
        toolInput,
        stepId,
        remainingWallClockMs: Math.max(
          100,
          this.options.wallClockMs - (run.active_elapsed_ms + turnDurationMs)
        ),
      });
      const execDurationMs = Date.now() - execStartedAt;
      const totalElapsed = run.active_elapsed_ms + turnDurationMs + execDurationMs;

      if (execOutcome.blockedByAudit) {
        await withTransaction(this.pool, async (client) => {
          await client.query(
            `UPDATE agent_run_steps
             SET is_error = TRUE, error_code = 'AUDIT_BLOCKED',
                 result_summary = $2, audit_verdict = NULL
             WHERE id = $1`,
            [stepId, truncateChars('Audit inconclusive after 3 attempts; run blocked', MAX_RESULT_SUMMARY_CHARS)]
          );
          await client.query(
            `UPDATE agent_tool_executions SET state = 'completed', updated_at = NOW()
             WHERE run_id = $1 AND tool_use_id = $2`,
            [runId, toolUseId]
          );
          await client.query(
            `UPDATE agent_runs SET active_elapsed_ms = $2, updated_at = NOW() WHERE id = $1`,
            [runId, totalElapsed]
          );
        });
        await this.finishRun(runId, run.group_id, 'blocked', 'audit_blocked');
        return;
      }

      if (execOutcome.finishedSummary !== undefined) {
        history.push({ role: 'assistant', content: [assistantBlock] });
        history.push({
          role: 'user',
          content: [{ type: 'tool_result', tool_use_id: toolUseId, content: '{"ok":true}' }],
        });
        await withTransaction(this.pool, async (client) => {
          await client.query(
            `UPDATE agent_run_steps
             SET result_summary = $2, is_error = FALSE
             WHERE id = $1`,
            [stepId, truncateChars(execOutcome.finishedSummary || '{"ok":true}', MAX_RESULT_SUMMARY_CHARS)]
          );
          await client.query(
            `UPDATE agent_tool_executions
             SET state = 'completed', result_json = '{"ok":true}'::jsonb, updated_at = NOW()
             WHERE run_id = $1 AND tool_use_id = $2`,
            [runId, toolUseId]
          );
          await client.query(
            `UPDATE agent_runs
             SET messages_history = $2::jsonb, active_elapsed_ms = $3, updated_at = NOW()
             WHERE id = $1`,
            [runId, JSON.stringify(history), totalElapsed]
          );
        });
        await this.finishRun(runId, run.group_id, 'finished', 'final', execOutcome.finishedSummary);
        return;
      }

      // Normal tool_result (success or error)
      const cappedContent = this.capToolResultContent(execOutcome.contentJson);
      const summaryText = truncateChars(execOutcome.resultSummary, MAX_RESULT_SUMMARY_CHARS);

      history.push({ role: 'assistant', content: [assistantBlock] });
      history.push({
        role: 'user',
        content: [
          {
            type: 'tool_result',
            tool_use_id: toolUseId,
            content: cappedContent,
            ...(execOutcome.isError ? { is_error: true } : {}),
          },
        ],
      });

      await withTransaction(this.pool, async (client) => {
        await client.query(
          `UPDATE agent_run_steps
           SET result_summary = $2,
               is_error = $3,
               error_code = $4,
               audit_verdict = $5
           WHERE id = $1`,
          [stepId, summaryText, execOutcome.isError, execOutcome.errorCode ?? null, execOutcome.auditVerdict ?? null]
        );
        await client.query(
          `UPDATE agent_tool_executions
           SET state = 'completed',
               audit_verdict = COALESCE($3, audit_verdict),
               result_json = $4::jsonb,
               updated_at = NOW()
           WHERE run_id = $1 AND tool_use_id = $2`,
          [runId, toolUseId, execOutcome.auditVerdict ?? null, cappedContent]
        );
        await client.query(
          `UPDATE agent_runs
           SET messages_history = $2::jsonb, active_elapsed_ms = $3, updated_at = NOW()
           WHERE id = $1`,
          [runId, JSON.stringify(history), totalElapsed]
        );
      });

      // Check post-step cancellation / wall clock
      const postCheck = await this.pool.query<{
        cancel_requested: boolean;
        group_status: string;
        agent_enabled: boolean;
      }>(
        `SELECT r.cancel_requested, g.status AS group_status, g.agent_enabled
         FROM agent_runs r JOIN groups g ON g.id = r.group_id
         WHERE r.id = $1`,
        [runId]
      );
      const post = postCheck.rows[0];
      if (!post || post.cancel_requested || post.group_status !== 'active' || !post.agent_enabled) {
        await this.finishRun(runId, run.group_id, 'cancelled', 'cancelled');
        return;
      }
      if (totalElapsed >= this.options.wallClockMs) {
        await this.finishRun(runId, run.group_id, 'failed', 'wall_clock');
        return;
      }
    }
  }

  /**
   * Crash recovery (A5.8): Reconcile any tool execution that was interrupted mid-flight before restart
   * so side-effecting tools (send_message, kick_user) are NEVER executed twice and NEVER wrongly marked failed.
   */
  private async recoverInFlightToolExecution(runId: string): Promise<void> {
    const pendingRes = await this.pool.query<{
      tool_use_id: string;
      tool_name: string;
      input: Record<string, unknown>;
      state: 'received' | 'audit_passed' | 'executing';
      external_ref: string | null;
      audit_verdict: string | null;
      step_id: string | null;
    }>(
      `SELECT tool_use_id, tool_name, input, state, external_ref, audit_verdict, step_id::text
       FROM agent_tool_executions
       WHERE run_id = $1 AND state <> 'completed'
       ORDER BY created_at ASC`,
      [runId]
    );
    if (pendingRes.rows.length === 0) return;

    const runRes = await this.pool.query<{
      group_id: string;
      gateway_group_id: string;
      auto_kick_enabled: boolean;
      messages_history: AgentMessage[];
    }>(
      `SELECT r.group_id, g.gateway_group_id, g.auto_kick_enabled, r.messages_history
       FROM agent_runs r JOIN groups g ON g.id = r.group_id
       WHERE r.id = $1`,
      [runId]
    );
    const run = runRes.rows[0];
    if (!run) return;

    const history: AgentMessage[] = Array.isArray(run.messages_history)
      ? [...run.messages_history]
      : [];

    for (const exec of pendingRes.rows) {
      const stepId = exec.step_id ? Number(exec.step_id) : 0;
      let outcome: {
        contentJson: string;
        resultSummary: string;
        isError: boolean;
        errorCode?: AgentErrorCode;
        auditVerdict?: string | null;
        blockedByAudit?: boolean;
        finishedSummary?: string;
      };

      if (exec.tool_name === 'send_message' && exec.state === 'executing' && exec.external_ref) {
        // Message was ALREADY committed with external_ref = clientMsgId! Do NOT send again; await its status.
        outcome = await this.awaitExistingSendResult(exec.external_ref, exec.audit_verdict);
      } else if (exec.tool_name === 'kick_user' && exec.state === 'executing' && exec.external_ref) {
        // Kick was ALREADY dispatched! Check gateway member list (converges within 2s) instead of re-kicking!
        outcome = await this.reconcileKickOutcome(run.gateway_group_id, exec.external_ref, exec.audit_verdict);
      } else {
        // Safe to execute (either read-only tool or crashed before side-effect started)
        outcome = await this.executeTool({
          runId,
          groupId: run.group_id,
          gatewayGroupId: run.gateway_group_id,
          autoKickEnabled: run.auto_kick_enabled,
          toolUseId: exec.tool_use_id,
          toolName: exec.tool_name,
          toolInput: exec.input,
          stepId,
          remainingWallClockMs: this.options.wallClockMs,
        });
      }

      if (outcome.blockedByAudit) {
        if (stepId) {
          await this.pool.query(
            `UPDATE agent_run_steps SET is_error = TRUE, error_code = 'AUDIT_BLOCKED', result_summary = $2 WHERE id = $1`,
            [stepId, 'Audit inconclusive after 3 attempts; run blocked']
          );
        }
        await this.pool.query(
          `UPDATE agent_tool_executions SET state = 'completed', updated_at = NOW() WHERE run_id = $1 AND tool_use_id = $2`,
          [runId, exec.tool_use_id]
        );
        await this.finishRun(runId, run.group_id, 'blocked', 'audit_blocked');
        return;
      }

      const assistantBlock: AgentContentBlock = {
        type: 'tool_use',
        id: exec.tool_use_id,
        name: exec.tool_name,
        input: exec.input,
      };

      if (outcome.finishedSummary !== undefined) {
        history.push({ role: 'assistant', content: [assistantBlock] });
        history.push({
          role: 'user',
          content: [{ type: 'tool_result', tool_use_id: exec.tool_use_id, content: '{"ok":true}' }],
        });
        await withTransaction(this.pool, async (client) => {
          if (stepId) {
            await client.query(`UPDATE agent_run_steps SET result_summary = $2 WHERE id = $1`, [
              stepId,
              truncateChars(outcome.finishedSummary || '{"ok":true}', MAX_RESULT_SUMMARY_CHARS),
            ]);
          }
          await client.query(
            `UPDATE agent_tool_executions SET state = 'completed', result_json = '{"ok":true}'::jsonb, updated_at = NOW()
             WHERE run_id = $1 AND tool_use_id = $2`,
            [runId, exec.tool_use_id]
          );
          await client.query(
            `UPDATE agent_runs SET messages_history = $2::jsonb, updated_at = NOW() WHERE id = $1`,
            [runId, JSON.stringify(history)]
          );
        });
        await this.finishRun(runId, run.group_id, 'finished', 'final', outcome.finishedSummary);
        return;
      }

      const cappedContent = this.capToolResultContent(outcome.contentJson);
      history.push({ role: 'assistant', content: [assistantBlock] });
      history.push({
        role: 'user',
        content: [
          {
            type: 'tool_result',
            tool_use_id: exec.tool_use_id,
            content: cappedContent,
            ...(outcome.isError ? { is_error: true } : {}),
          },
        ],
      });

      await withTransaction(this.pool, async (client) => {
        if (stepId) {
          await client.query(
            `UPDATE agent_run_steps
             SET result_summary = $2, is_error = $3, error_code = $4, audit_verdict = $5
             WHERE id = $1`,
            [
              stepId,
              truncateChars(outcome.resultSummary, MAX_RESULT_SUMMARY_CHARS),
              outcome.isError,
              outcome.errorCode ?? null,
              outcome.auditVerdict ?? null,
            ]
          );
        }
        await client.query(
          `UPDATE agent_tool_executions
           SET state = 'completed', result_json = $3::jsonb, updated_at = NOW()
           WHERE run_id = $1 AND tool_use_id = $2`,
          [runId, exec.tool_use_id, cappedContent]
        );
        await client.query(
          `UPDATE agent_runs SET messages_history = $2::jsonb, updated_at = NOW() WHERE id = $1`,
          [runId, JSON.stringify(history)]
        );
      });
    }
  }

  private async callAgentTurn(
    runId: string,
    messages: AgentMessage[],
    timeoutMs: number
  ): Promise<{ kind: 'timeout' } | { kind: 'response'; status: number; rawText: string }> {
    const controller = new AbortController();
    this.turnAbortControllers.add(controller);
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(`${this.agentUrl}/agent/turn`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          runId,
          tools: AGENT_TOOLS,
          messages,
        }),
        signal: controller.signal,
      });
      const rawText = await resp.text();
      return { kind: 'response', status: resp.status, rawText };
    } catch (err) {
      if (err instanceof Error && err.name === 'AbortError') {
        return { kind: 'timeout' };
      }
      return {
        kind: 'response',
        status: 500,
        rawText: err instanceof Error ? err.message : String(err),
      };
    } finally {
      clearTimeout(timer);
      this.turnAbortControllers.delete(controller);
    }
  }

  private parseAndValidateTurnResponse(status: number, rawText: string) {
    return parseAndValidateTurnResponse(status, rawText);
  }

  private validateToolCall(name: string, input: Record<string, unknown>) {
    return validateToolCall(name, input);
  }

  private async recordProtocolErrorStep(params: {
    runId: string;
    stepIndex: number;
    errorCode: AgentErrorCode;
    rawResponse: string | null;
    summary: string;
    history: AgentMessage[];
    consecutiveProtocolErrors: number;
    activeElapsedMs: number;
  }): Promise<void> {
    await withTransaction(this.pool, async (client) => {
      await client.query(
        `INSERT INTO agent_run_steps (
           run_id, step_index, kind, tool_use_id, name, input,
           result_summary, is_error, error_code, raw_response
         ) VALUES ($1, $2, 'protocol_error', NULL, NULL, NULL, $3, TRUE, $4, $5)`,
        [
          params.runId,
          params.stepIndex,
          truncateChars(params.summary, MAX_RESULT_SUMMARY_CHARS),
          params.errorCode,
          params.rawResponse,
        ]
      );
      await client.query(
        `UPDATE agent_runs
         SET step_count = $2,
             consecutive_protocol_errors = $3,
             active_elapsed_ms = $4,
             messages_history = $5::jsonb,
             updated_at = NOW()
         WHERE id = $1`,
        [
          params.runId,
          params.stepIndex,
          params.consecutiveProtocolErrors,
          params.activeElapsedMs,
          JSON.stringify(params.history),
        ]
      );
    });
  }

  /**
   * A5.4: Audit with up to 3 attempts on inconclusive/error/timeout.
   */
  private async runAuditWithRetries(
    text: string,
    gatewayGroupId: string,
    remainingWallClockMs: number
  ): Promise<{ verdict: 'pass' | 'fail'; reason: string } | { verdict: 'blocked' }> {
    const deadline = Date.now() + remainingWallClockMs;

    for (let attempt = 1; attempt <= 3; attempt++) {
      const leftMs = deadline - Date.now();
      if (leftMs <= 50) return { verdict: 'blocked' };

      const controller = new AbortController();
      const timeoutMs = Math.min(this.options.auditTimeoutMs, leftMs);
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        const resp = await fetch(`${this.agentUrl}/agent/audit`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ text, groupId: gatewayGroupId }),
          signal: controller.signal,
        });
        const bodyText = await resp.text();
        if (resp.status === 200) {
          let parsed: unknown;
          try {
            parsed = JSON.parse(bodyText);
          } catch {
            parsed = null;
          }
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
            const v = (parsed as Record<string, unknown>).verdict;
            const reason = String((parsed as Record<string, unknown>).reason || '');
            if (v === 'pass' || v === 'fail') {
              return { verdict: v, reason };
            }
          }
        }
      } catch {
        // Network error or timeout -> retry up to 3 times
      } finally {
        clearTimeout(timer);
      }

      if (attempt < 3) {
        await sleep(Math.min(200, Math.max(0, deadline - Date.now())));
      }
    }

    return { verdict: 'blocked' };
  }

  private async executeTool(params: {
    runId: string;
    groupId: string;
    gatewayGroupId: string;
    autoKickEnabled: boolean;
    toolUseId: string;
    toolName: string;
    toolInput: Record<string, unknown>;
    stepId: number;
    remainingWallClockMs: number;
  }): Promise<{
    contentJson: string;
    resultSummary: string;
    isError: boolean;
    errorCode?: AgentErrorCode;
    auditVerdict?: string | null;
    blockedByAudit?: boolean;
    finishedSummary?: string;
  }> {
    if (params.toolName === 'finish') {
      const summary = String(params.toolInput.summary);
      return {
        contentJson: '{"ok":true}',
        resultSummary: summary,
        isError: false,
        finishedSummary: summary,
      };
    }

    if (params.toolName === 'get_recent_messages') {
      const rawLimit = Number(params.toolInput.limit);
      const limit = Math.min(Math.max(1, Math.floor(rawLimit)), 50);

      const res = await this.pool.query<{
        msg_id: string | null;
        client_msg_id: string | null;
        sender_platform_user_id: string;
        is_own: boolean;
        text: string;
        sent_at: Date;
      }>(
        `SELECT msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at
         FROM messages
         WHERE group_id = $1
         ORDER BY sent_at DESC, id DESC
         LIMIT $2`,
        [params.groupId, limit]
      );

      let truncated = false;
      const asc = res.rows.reverse().map((r) => {
        let text = r.text;
        if (text.length > 500) {
          text = text.slice(0, 500);
          truncated = true;
        }
        return {
          msgId: r.msg_id || r.client_msg_id || '',
          senderPlatformUserId: r.sender_platform_user_id,
          isOwn: r.is_own,
          text,
          sentAt: r.sent_at.toISOString(),
        };
      });

      // A5.11: Detect consecutive identical get_recent_messages calls and nudge the model to converge
      const prevStepsRes = await this.pool.query<{
        name: string | null;
        input: Record<string, unknown> | null;
      }>(
        `SELECT name, input FROM agent_run_steps
         WHERE run_id = $1 AND id <> $2
         ORDER BY step_index DESC, id DESC
         LIMIT 2`,
        [params.runId, params.stepId]
      );
      const repeatedIdentical =
        prevStepsRes.rows.length === 2 &&
        prevStepsRes.rows.every(
          (s) =>
            s.name === 'get_recent_messages' &&
            Number(s.input?.limit) === rawLimit
        );

      const payload: Record<string, unknown> = { messages: asc, truncated };
      if (repeatedIdentical) {
        payload.note =
          'Repeated identical get_recent_messages call detected. Please take action or call finish.';
      }

      // Enforce 8KB max tool_result content
      while (
        asc.length > 0 &&
        Buffer.byteLength(JSON.stringify(payload), 'utf8') > MAX_TOOL_RESULT_BYTES
      ) {
        asc.shift();
        truncated = true;
        payload.truncated = true;
      }

      const contentJson = JSON.stringify(payload);
      return {
        contentJson,
        resultSummary: `Returned ${asc.length} recent message(s)${truncated ? ' (truncated)' : ''}${repeatedIdentical ? ' [repeat-hint]' : ''}`,
        isError: false,
      };
    }

    if (params.toolName === 'send_message') {
      const text = String(params.toolInput.text);
      const idempotencyKey = String(params.toolInput.idempotency_key);

      // A5.7: Check idempotency_key FIRST — if already used in this run, do NOT audit or resend! (S5)
      const existingKeyRes = await this.pool.query<{ client_msg_id: string }>(
        'SELECT client_msg_id FROM agent_idempotency_keys WHERE run_id = $1 AND idempotency_key = $2',
        [params.runId, idempotencyKey]
      );
      if (existingKeyRes.rows.length > 0) {
        const clientMsgId = existingKeyRes.rows[0].client_msg_id;
        return this.awaitExistingSendResult(clientMsgId, null);
      }

      // A5.4: Audit before sending
      const audit = await this.runAuditWithRetries(
        text,
        params.gatewayGroupId,
        params.remainingWallClockMs
      );
      if (audit.verdict === 'blocked') {
        return {
          contentJson: '',
          resultSummary: 'Audit blocked',
          isError: true,
          blockedByAudit: true,
        };
      }
      if (audit.verdict === 'fail') {
        // Rejected by audit -> do NOT consume idempotency_key!
        const msg = audit.reason || 'Message rejected by content audit';
        return {
          contentJson: buildErrorToolResult('AUDIT_REJECTED', msg, 'Rephrase your message safely.'),
          resultSummary: `Audit rejected: ${msg}`,
          isError: true,
          errorCode: 'AUDIT_REJECTED',
          auditVerdict: 'fail',
        };
      }

      // A5.5: Pick an online service account member of this group
      const memberRes = await this.pool.query<{
        account_id: string;
        platform_user_id: string;
      }>(
        `SELECT gm.account_id, gm.platform_user_id
         FROM group_members gm
         JOIN accounts a ON a.id = gm.account_id
         WHERE gm.group_id = $1 AND a.status = 'online'
         ORDER BY CASE gm.role WHEN 'admin' THEN 0 WHEN 'creator' THEN 1 ELSE 2 END, gm.account_id ASC
         LIMIT 1`,
        [params.groupId]
      );
      const chosen = memberRes.rows[0];
      if (!chosen) {
        return {
          contentJson: buildErrorToolResult(
            'NO_AVAILABLE_ACCOUNT',
            'No online service account is available in this group'
          ),
          resultSummary: 'No available online account in group',
          isError: true,
          errorCode: 'NO_AVAILABLE_ACCOUNT',
          auditVerdict: 'pass',
        };
      }

      // Atomically persist outbound message + idempotency key + executing checkpoint
      const clientMsgId = crypto.randomUUID();
      await withTransaction(this.pool, async (client) => {
        await this.messageService.enqueueOutboundMessageInTx(client, {
          groupId: params.groupId,
          accountId: chosen.account_id,
          senderPlatformUserId: chosen.platform_user_id,
          text,
          clientMsgId,
        });
        await client.query(
          `INSERT INTO agent_idempotency_keys (run_id, idempotency_key, client_msg_id)
           VALUES ($1, $2, $3)`,
          [params.runId, idempotencyKey, clientMsgId]
        );
        await client.query(
          `UPDATE agent_tool_executions
           SET state = 'executing', external_ref = $3, audit_verdict = 'pass', updated_at = NOW()
           WHERE run_id = $1 AND tool_use_id = $2`,
          [params.runId, params.toolUseId, clientMsgId]
        );
      });

      this.messageService.kickAccountDispatcher(chosen.account_id);
      return this.awaitExistingSendResult(clientMsgId, 'pass');
    }

    if (params.toolName === 'kick_user') {
      const targetPlatformUserId = String(params.toolInput.platform_user_id);
      const reason = String(params.toolInput.reason);

      // A5.6: Check autoKickEnabled policy
      if (!params.autoKickEnabled) {
        return {
          contentJson: buildErrorToolResult(
            'POLICY_DENIED',
            'Auto-kick is disabled for this group',
            'Inform the user or finish without kicking.'
          ),
          resultSummary: 'Kick denied by group policy (autoKickEnabled=false)',
          isError: true,
          errorCode: 'POLICY_DENIED',
        };
      }

      // A5.4: Audit kick action
      const auditText = JSON.stringify({
        action: 'kick',
        platform_user_id: targetPlatformUserId,
        reason,
      });
      const audit = await this.runAuditWithRetries(
        auditText,
        params.gatewayGroupId,
        params.remainingWallClockMs
      );
      if (audit.verdict === 'blocked') {
        return {
          contentJson: '',
          resultSummary: 'Audit blocked',
          isError: true,
          blockedByAudit: true,
        };
      }
      if (audit.verdict === 'fail') {
        const msg = audit.reason || 'Kick action rejected by audit';
        return {
          contentJson: buildErrorToolResult('AUDIT_REJECTED', msg),
          resultSummary: `Audit rejected kick: ${msg}`,
          isError: true,
          errorCode: 'AUDIT_REJECTED',
          auditVerdict: 'fail',
        };
      }

      // A5.5: Select online creator or admin member
      const adminRes = await this.pool.query<{ account_id: string }>(
        `SELECT gm.account_id
         FROM group_members gm
         JOIN accounts a ON a.id = gm.account_id
         WHERE gm.group_id = $1
           AND gm.role IN ('creator', 'admin')
           AND a.status = 'online'
         ORDER BY CASE gm.role WHEN 'creator' THEN 0 ELSE 1 END, gm.account_id ASC
         LIMIT 1`,
        [params.groupId]
      );
      const kicker = adminRes.rows[0];
      if (!kicker) {
        return {
          contentJson: buildErrorToolResult(
            'NO_AVAILABLE_ACCOUNT',
            'No online creator or admin account available to kick user'
          ),
          resultSummary: 'No online creator/admin account available',
          isError: true,
          errorCode: 'NO_AVAILABLE_ACCOUNT',
          auditVerdict: 'pass',
        };
      }

      // Mark executing checkpoint before calling gateway
      await this.pool.query(
        `UPDATE agent_tool_executions
         SET state = 'executing', external_ref = $3, audit_verdict = 'pass', updated_at = NOW()
         WHERE run_id = $1 AND tool_use_id = $2`,
        [params.runId, params.toolUseId, targetPlatformUserId]
      );

      try {
        await this.gateway.kickMember(params.gatewayGroupId, kicker.account_id, targetPlatformUserId);
        return {
          contentJson: JSON.stringify({ kicked: true }),
          resultSummary: `Kicked ${targetPlatformUserId}`,
          isError: false,
          auditVerdict: 'pass',
        };
      } catch (err) {
        if (err instanceof GatewayHttpError) {
          if (err.code === 'OWNER_LEFT') {
            return {
              contentJson: buildErrorToolResult('OWNER_LEFT', 'Group owner has left; kick unavailable'),
              resultSummary: 'Kick failed: OWNER_LEFT',
              isError: true,
              errorCode: 'OWNER_LEFT',
              auditVerdict: 'pass',
            };
          }
          if (err.code === 'NO_PERMISSION') {
            return {
              contentJson: buildErrorToolResult('NO_PERMISSION', 'Account lacks permission to kick'),
              resultSummary: 'Kick failed: NO_PERMISSION',
              isError: true,
              errorCode: 'NO_PERMISSION',
              auditVerdict: 'pass',
            };
          }
          if (err.code === 'ACCOUNT_SUSPENDED') {
            await this.accountService.enterTerminalState(kicker.account_id, 'suspended');
            return {
              contentJson: buildErrorToolResult('SEND_FAILED', 'Account became suspended during kick'),
              resultSummary: 'Kick failed: account suspended',
              isError: true,
              errorCode: 'SEND_FAILED',
              auditVerdict: 'pass',
            };
          }
          if (err.code === 'SESSION_EXPIRED') {
            await this.accountService.enterTerminalState(kicker.account_id, 'session_expired');
            return {
              contentJson: buildErrorToolResult('SEND_FAILED', 'Account session expired during kick'),
              resultSummary: 'Kick failed: session expired',
              isError: true,
              errorCode: 'SEND_FAILED',
              auditVerdict: 'pass',
            };
          }
          if (err.code === 'NETWORK_TIMEOUT' || err.status === 504) {
            return this.reconcileKickOutcome(params.gatewayGroupId, targetPlatformUserId, 'pass');
          }
        }
        return {
          contentJson: buildErrorToolResult('SEND_FAILED', 'Failed to kick user'),
          resultSummary: 'Kick failed unexpectedly',
          isError: true,
          errorCode: 'SEND_FAILED',
          auditVerdict: 'pass',
        };
      }
    }

    return {
      contentJson: buildErrorToolResult('UNKNOWN_TOOL', `Unsupported tool ${params.toolName}`),
      resultSummary: `Unsupported tool ${params.toolName}`,
      isError: true,
      errorCode: 'UNKNOWN_TOOL',
    };
  }

  private async awaitExistingSendResult(
    clientMsgId: string,
    auditVerdict: string | null
  ): Promise<{
    contentJson: string;
    resultSummary: string;
    isError: boolean;
    errorCode?: AgentErrorCode;
    auditVerdict?: string | null;
  }> {
    const deadline = Date.now() + SEND_WAIT_TIMEOUT_MS;

    const formatStatus = (
      deliveryStatus: string,
      failCode: string | null
    ): {
      contentJson: string;
      resultSummary: string;
      isError: boolean;
      errorCode?: AgentErrorCode;
      auditVerdict?: string | null;
    } | null => {
      if (deliveryStatus === 'accepted' || deliveryStatus === 'sent') {
        return {
          contentJson: JSON.stringify({ clientMsgId, deliveryStatus }),
          resultSummary: `Message ${deliveryStatus} (${clientMsgId.slice(0, 8)})`,
          isError: false,
          auditVerdict,
        };
      }
      if (deliveryStatus === 'failed' || deliveryStatus === 'cancelled') {
        const isGroupUnreachable =
          failCode === 'GROUP_WRITE_FORBIDDEN' || failCode === 'GROUP_UNREACHABLE';
        const code: AgentErrorCode = isGroupUnreachable ? 'GROUP_UNREACHABLE' : 'SEND_FAILED';
        return {
          contentJson: buildErrorToolResult(code, `Message failed with ${failCode || deliveryStatus}`),
          resultSummary: `Send failed: ${failCode || deliveryStatus}`,
          isError: true,
          errorCode: code,
          auditVerdict,
        };
      }
      return null;
    };

    // Event-driven wakeup (reacts in <1ms on status change instead of 100ms DB polling)
    return new Promise((resolve) => {
      let settled = false;
      let fallbackTimer: NodeJS.Timeout | null = null;
      let deadlineTimer: NodeJS.Timeout | null = null;

      const finish = (res: {
        contentJson: string;
        resultSummary: string;
        isError: boolean;
        errorCode?: AgentErrorCode;
        auditVerdict?: string | null;
      }) => {
        if (settled) return;
        settled = true;
        unsub();
        if (fallbackTimer) clearInterval(fallbackTimer);
        if (deadlineTimer) clearTimeout(deadlineTimer);
        resolve(res);
      };

      const checkDb = async () => {
        if (settled) return;
        const msg = await this.messageService.getMessageByClientMsgId(clientMsgId);
        if (!msg) {
          finish({
            contentJson: buildErrorToolResult('SEND_FAILED', 'Message record not found'),
            resultSummary: 'Message record missing',
            isError: true,
            errorCode: 'SEND_FAILED',
            auditVerdict,
          });
          return;
        }
        const formatted = formatStatus(msg.deliveryStatus, msg.failCode);
        if (formatted) finish(formatted);
      };

      const unsub = this.messageService.onMessageStatusChange((evt) => {
        if (evt.clientMsgId !== clientMsgId) return;
        const formatted = formatStatus(evt.deliveryStatus, evt.failCode);
        if (formatted) finish(formatted);
      });

      // Multi-instance safety fallback check (every 1s instead of 100ms)
      fallbackTimer = setInterval(() => {
        void checkDb().catch(() => {});
      }, 1000);

      deadlineTimer = setTimeout(async () => {
        await checkDb().catch(() => {});
        if (!settled) {
          const last = await this.messageService.getMessageByClientMsgId(clientMsgId).catch(() => null);
          finish({
            contentJson: buildErrorToolResult(
              'SEND_TIMEOUT',
              'Timed out waiting for message delivery confirmation',
              'You may retry with the same idempotency_key to check current status.'
            ),
            resultSummary: `Send timed out (${last?.deliveryStatus || 'unknown'})`,
            isError: true,
            errorCode: 'SEND_TIMEOUT',
            auditVerdict,
          });
        }
      }, Math.max(50, deadline - Date.now()));

      // Immediate initial DB check in case status changed before listener attached
      void checkDb().catch(() => {});
    });
  }

  private async reconcileKickOutcome(
    gatewayGroupId: string,
    targetPlatformUserId: string,
    auditVerdict: string | null
  ): Promise<{
    contentJson: string;
    resultSummary: string;
    isError: boolean;
    errorCode?: AgentErrorCode;
    auditVerdict?: string | null;
  }> {
    const deadline = Date.now() + 2500;
    while (Date.now() < deadline) {
      try {
        const members = await this.gateway.getGroupMembers(gatewayGroupId);
        const stillPresent = members.some((m) => m.platformUserId === targetPlatformUserId);
        if (!stillPresent) {
          return {
            contentJson: JSON.stringify({ kicked: true }),
            resultSummary: `Kicked ${targetPlatformUserId} (verified via member list)`,
            isError: false,
            auditVerdict,
          };
        }
      } catch {
        // retry until deadline
      }
      await sleep(300);
    }

    return {
      contentJson: buildErrorToolResult(
        'SEND_TIMEOUT',
        'Kick timed out and target is still in group member list'
      ),
      resultSummary: `Kick timed out for ${targetPlatformUserId}`,
      isError: true,
      errorCode: 'SEND_TIMEOUT',
      auditVerdict,
    };
  }

  private capToolResultContent(contentJson: string): string {
    return capToolResultContent(contentJson);
  }
}
