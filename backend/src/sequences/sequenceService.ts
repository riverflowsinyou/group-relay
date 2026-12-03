import crypto from 'node:crypto';
import type pg from 'pg';
import type {
  SequenceAccountRole,
  SequenceRunStatus,
  SequenceStepStatus,
  WsEventFrame,
} from '@group-relay/shared';
import { ApiError, toIsoOrNull } from '../errors.js';
import { withTransaction } from '../db/pool.js';
import type { MessageService, MessageStatusChangeEvent } from '../messages/messageService.js';
import type { AccountService } from '../accounts/accountService.js';
import type { WsHub } from '../ws/wsHub.js';

export interface SequenceStepTemplate {
  index: number;
  accountRole: SequenceAccountRole;
  text: string;
  delaySeconds: number;
}

export interface SequenceTemplateDto {
  id: string;
  name: string;
  steps: SequenceStepTemplate[];
  createdAt: string;
}

export interface ResolvedSequenceStep {
  index: number;
  accountRole: SequenceAccountRole;
  templateText: string;
  resolvedText: string;
  delaySeconds: number;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
}

export interface SequenceRunDto {
  id: string;
  groupId: string;
  sequenceId: string;
  status: SequenceRunStatus;
  currentStepIndex: number;
  steps: Array<{
    index: number;
    accountRole: SequenceAccountRole;
    text: string;
    status: SequenceStepStatus;
    scheduledAt: string | null;
    sentAt: string | null;
    clientMsgId: string | null;
    resolvedVars: Record<string, string>;
    varSources: Record<string, string>;
  }>;
}

const PLACEHOLDER_REGEX = /\{([A-Za-z0-9_]+)\}/g;

/**
 * Pure preflight & variable resolution engine (B1, S8).
 */
export function resolveSequenceSteps(
  steps: SequenceStepTemplate[],
  vars: Record<string, unknown> = {},
  stepVars: Record<string, Record<string, unknown>> = {}
): ResolvedSequenceStep[] {
  const sorted = [...steps].sort((a, b) => a.index - b.index);
  const current = new Map<string, { value: string; source: string }>();

  // Initialize from vars: empty string "" in vars counts as NOT provided!
  for (const [key, val] of Object.entries(vars || {})) {
    if (typeof val === 'string' && val !== '') {
      current.set(key, { value: val, source: 'default' });
    }
  }

  const results: ResolvedSequenceStep[] = [];

  for (const step of sorted) {
    const overrides = stepVars?.[String(step.index)];
    if (overrides && typeof overrides === 'object') {
      for (const [key, val] of Object.entries(overrides)) {
        // Empty string "" in stepVars means do NOT change current value!
        if (typeof val === 'string' && val !== '') {
          current.set(key, { value: val, source: `step:${step.index}` });
        }
      }
    }

    // Collect placeholders used in step.text and verify every one resolves
    const usedKeys = new Set<string>();
    let match: RegExpExecArray | null;
    PLACEHOLDER_REGEX.lastIndex = 0;
    while ((match = PLACEHOLDER_REGEX.exec(step.text)) !== null) {
      const key = match[1];
      usedKeys.add(key);
      if (!current.has(key)) {
        throw new ApiError(
          422,
          'UNRESOLVED_PLACEHOLDER',
          `Unresolved placeholder "{${key}}" in step ${step.index}`,
          { stepIndex: step.index, key }
        );
      }
    }

    const resolvedText = step.text.replace(PLACEHOLDER_REGEX, (_full, key: string) => {
      return current.get(key)!.value;
    });

    const resolvedVars: Record<string, string> = {};
    const varSources: Record<string, string> = {};
    for (const key of usedKeys) {
      const entry = current.get(key)!;
      resolvedVars[key] = entry.value;
      varSources[key] = entry.source;
    }

    results.push({
      index: step.index,
      accountRole: step.accountRole,
      templateText: step.text,
      resolvedText,
      delaySeconds: step.delaySeconds,
      resolvedVars,
      varSources,
    });
  }

  return results;
}

export class SequenceService {
  private tickTimer: NodeJS.Timeout | null = null;
  private processing = false;
  private unsubMsgStatus: (() => void) | null = null;

  constructor(
    private readonly pool: pg.Pool,
    private readonly messageService: MessageService,
    private readonly accountService: AccountService,
    private readonly wsHub: WsHub
  ) {
    this.accountService.onAccountOnline(() => {
      void this.tick();
    });
  }

  public async start(): Promise<void> {
    this.unsubMsgStatus = this.messageService.onMessageStatusChange((evt) => {
      void this.handleMessageStatusChange(evt).catch((err) => {
        console.error('[sequenceService] handleMessageStatusChange error:', err);
      });
    });

    // Reconcile any in-flight steps whose outbound message already settled before a crash
    await this.reconcileInFlightStepsOnStartup();

    // B1 restart rescheduling rule:
    // Only reschedule the earliest overdue pending step (without client_msg_id) to NOW() + delaySeconds;
    // keep subsequent pending steps unscheduled (NULL) so they schedule relative to previous step's sentAt.
    await this.rescheduleOverdueOnStartup();

    this.tickTimer = setInterval(() => {
      void this.tick();
    }, 250);
  }

  public stop(): void {
    if (this.tickTimer) {
      clearInterval(this.tickTimer);
      this.tickTimer = null;
    }
    if (this.unsubMsgStatus) {
      this.unsubMsgStatus();
      this.unsubMsgStatus = null;
    }
  }

  private async reconcileInFlightStepsOnStartup(): Promise<void> {
    const inFlight = await this.pool.query<{
      client_msg_id: string;
      group_id: string;
      delivery_status: 'queued' | 'accepted' | 'sent' | 'failed' | 'unknown' | 'cancelled';
      msg_id: string | null;
      sent_at: Date;
      fail_code: string | null;
    }>(
      `SELECT s.client_msg_id, r.group_id, m.delivery_status, m.msg_id, m.sent_at, m.fail_code
       FROM sequence_run_steps s
       JOIN sequence_runs r ON r.id = s.run_id
       JOIN messages m ON m.client_msg_id = s.client_msg_id
       WHERE r.status = 'running'
         AND s.status IN ('pending', 'accepted')
         AND s.client_msg_id IS NOT NULL`
    );
    for (const row of inFlight.rows) {
      if (row.delivery_status === 'sent' || row.delivery_status === 'accepted' || row.delivery_status === 'failed') {
        await this.handleMessageStatusChange({
          clientMsgId: row.client_msg_id,
          groupId: row.group_id,
          deliveryStatus: row.delivery_status,
          msgId: row.msg_id,
          sentAt: row.sent_at.toISOString(),
          failCode: row.fail_code,
        });
      }
    }
  }

  private async rescheduleOverdueOnStartup(): Promise<void> {
    const runningRuns = await this.pool.query<{ id: string }>(
      "SELECT id FROM sequence_runs WHERE status = 'running'"
    );

    for (const run of runningRuns.rows) {
      await withTransaction(this.pool, async (client) => {
        // Find the earliest pending step that has not been dispatched yet
        const pendingRes = await client.query<{
          id: string;
          step_index: number;
          delay_seconds: number;
          scheduled_at: Date | null;
          client_msg_id: string | null;
        }>(
          `SELECT id::text, step_index, delay_seconds, scheduled_at, client_msg_id
           FROM sequence_run_steps
           WHERE run_id = $1 AND status = 'pending'
           ORDER BY step_index ASC
           FOR UPDATE`,
          [run.id]
        );
        if (pendingRes.rows.length === 0) return;

        const earliest = pendingRes.rows[0];
        if (
          earliest.client_msg_id === null &&
          earliest.scheduled_at &&
          earliest.scheduled_at.getTime() < Date.now()
        ) {
          await client.query(
            `UPDATE sequence_run_steps
             SET scheduled_at = NOW() + ($2 || ' seconds')::interval
             WHERE id = $1`,
            [earliest.id, String(earliest.delay_seconds)]
          );
        }

        // Ensure later pending steps have scheduled_at = NULL (never burst-fired together!)
        if (pendingRes.rows.length > 1) {
          const laterIds = pendingRes.rows.slice(1).map((r) => r.id);
          await client.query(
            `UPDATE sequence_run_steps SET scheduled_at = NULL WHERE id = ANY($1::bigint[])`,
            [laterIds]
          );
        }
      });
    }
  }

  public async createSequence(input: {
    name?: unknown;
    steps?: unknown;
  }): Promise<{ id: string }> {
    if (typeof input.name !== 'string' || !input.name.trim()) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'Sequence name is required');
    }
    if (!Array.isArray(input.steps) || input.steps.length === 0) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'Sequence steps must be a non-empty array');
    }

    const validatedSteps: SequenceStepTemplate[] = [];
    const seenIndices = new Set<number>();

    for (const raw of input.steps) {
      if (!raw || typeof raw !== 'object') {
        throw new ApiError(400, 'VALIDATION_ERROR', 'Each step must be an object');
      }
      const s = raw as Record<string, unknown>;
      const index = Number(s.index);
      const accountRole = s.accountRole;
      const text = s.text;
      const delaySeconds = Number(s.delaySeconds);

      if (!Number.isInteger(index) || index < 1 || seenIndices.has(index)) {
        throw new ApiError(400, 'VALIDATION_ERROR', `Invalid or duplicate step index: ${String(s.index)}`);
      }
      if (accountRole !== 'admin' && accountRole !== 'member') {
        throw new ApiError(400, 'VALIDATION_ERROR', `Invalid accountRole in step ${index}`);
      }
      if (typeof text !== 'string' || !text.trim()) {
        throw new ApiError(400, 'VALIDATION_ERROR', `Step ${index} text is required`);
      }
      if (!Number.isFinite(delaySeconds) || delaySeconds < 0) {
        throw new ApiError(400, 'VALIDATION_ERROR', `Invalid delaySeconds in step ${index}`);
      }

      seenIndices.add(index);
      validatedSteps.push({
        index,
        accountRole,
        text,
        delaySeconds: Math.floor(delaySeconds),
      });
    }

    validatedSteps.sort((a, b) => a.index - b.index);
    const id = crypto.randomUUID();
    await this.pool.query(
      'INSERT INTO sequences (id, name, steps) VALUES ($1, $2, $3::jsonb)',
      [id, input.name.trim(), JSON.stringify(validatedSteps)]
    );
    return { id };
  }

  public async listSequences(): Promise<SequenceTemplateDto[]> {
    const res = await this.pool.query<{
      id: string;
      name: string;
      steps: SequenceStepTemplate[];
      created_at: Date;
    }>('SELECT id, name, steps, created_at FROM sequences ORDER BY created_at DESC');
    return res.rows.map((r) => ({
      id: r.id,
      name: r.name,
      steps: r.steps,
      createdAt: r.created_at.toISOString(),
    }));
  }

  public async previewSequenceRun(
    sequenceId: string,
    vars: Record<string, unknown> = {},
    stepVars: Record<string, Record<string, unknown>> = {}
  ): Promise<{ steps: ResolvedSequenceStep[] }> {
    const seqRes = await this.pool.query<{ steps: SequenceStepTemplate[] }>(
      'SELECT steps FROM sequences WHERE id = $1',
      [sequenceId]
    );
    const seq = seqRes.rows[0];
    if (!seq) {
      throw new ApiError(404, 'SEQUENCE_NOT_FOUND', `Sequence ${sequenceId} not found`);
    }
    const resolved = resolveSequenceSteps(seq.steps, vars, stepVars);
    return { steps: resolved };
  }

  /**
   * POST /api/groups/:id/sequence-runs { sequenceId, vars, stepVars }
   */
  public async startSequenceRun(
    groupId: string,
    sequenceId: string,
    vars: Record<string, unknown> = {},
    stepVars: Record<string, Record<string, unknown>> = {}
  ): Promise<{ runId: string }> {
    const [groupRes, seqRes] = await Promise.all([
      this.pool.query<{ id: string; status: string }>('SELECT id, status FROM groups WHERE id = $1', [
        groupId,
      ]),
      this.pool.query<{ id: string; steps: SequenceStepTemplate[] }>(
        'SELECT id, steps FROM sequences WHERE id = $1',
        [sequenceId]
      ),
    ]);

    const group = groupRes.rows[0];
    if (!group) {
      throw new ApiError(404, 'GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    if (group.status !== 'active') {
      throw new ApiError(409, 'GROUP_UNREACHABLE', `Group ${groupId} is ${group.status}`);
    }
    const seq = seqRes.rows[0];
    if (!seq) {
      throw new ApiError(404, 'SEQUENCE_NOT_FOUND', `Sequence ${sequenceId} not found`);
    }

    // Preflight validation BEFORE inserting anything (S8)
    const resolvedSteps = resolveSequenceSteps(seq.steps, vars, stepVars);

    const runId = crypto.randomUUID();
    const firstStep = resolvedSteps[0];
    const events: WsEventFrame[] = [];

    try {
      await withTransaction(this.pool, async (client) => {
        await client.query(
          `INSERT INTO sequence_runs (id, group_id, sequence_id, status, current_step_index, vars, step_vars)
           VALUES ($1, $2, $3, 'running', $4, $5::jsonb, $6::jsonb)`,
          [
            runId,
            groupId,
            sequenceId,
            firstStep.index,
            JSON.stringify(vars || {}),
            JSON.stringify(stepVars || {}),
          ]
        );

        for (let i = 0; i < resolvedSteps.length; i++) {
          const s = resolvedSteps[i];
          const scheduledExpr =
            i === 0 ? `NOW() + ('${s.delaySeconds} seconds')::interval` : 'NULL';
          await client.query(
            `INSERT INTO sequence_run_steps (
               run_id, step_index, account_role, template_text, resolved_text,
               delay_seconds, status, scheduled_at, resolved_vars, var_sources
             ) VALUES ($1, $2, $3, $4, $5, $6, 'pending', ${scheduledExpr}, $7::jsonb, $8::jsonb)`,
            [
              runId,
              s.index,
              s.accountRole,
              s.templateText,
              s.resolvedText,
              s.delaySeconds,
              JSON.stringify(s.resolvedVars),
              JSON.stringify(s.varSources),
            ]
          );
        }

        events.push(
          await this.wsHub.insertEventInTx(client, 'sequence_run', {
            runId,
            groupId,
            status: 'running',
            currentStepIndex: firstStep.index,
          })
        );
      });
    } catch (err: unknown) {
      // Unique constraint violation on idx_sequence_runs_one_running_per_group (S7)
      if (err && typeof err === 'object' && 'code' in err && (err as { code?: string }).code === '23505') {
        throw new ApiError(
          409,
          'SEQUENCE_ALREADY_RUNNING',
          `Group ${groupId} already has a running sequence`
        );
      }
      throw err;
    }

    this.wsHub.broadcastAll(events);
    return { runId };
  }

  public async getSequenceRun(runId: string): Promise<SequenceRunDto> {
    const runRes = await this.pool.query<{
      id: string;
      group_id: string;
      sequence_id: string;
      status: SequenceRunStatus;
      current_step_index: number;
    }>(
      'SELECT id, group_id, sequence_id, status, current_step_index FROM sequence_runs WHERE id = $1',
      [runId]
    );
    const run = runRes.rows[0];
    if (!run) {
      throw new ApiError(404, 'SEQUENCE_RUN_NOT_FOUND', `Sequence run ${runId} not found`);
    }

    const stepsRes = await this.pool.query<{
      step_index: number;
      account_role: SequenceAccountRole;
      resolved_text: string;
      status: SequenceStepStatus;
      scheduled_at: Date | null;
      sent_at: Date | null;
      client_msg_id: string | null;
      resolved_vars: Record<string, string>;
      var_sources: Record<string, string>;
    }>(
      `SELECT step_index, account_role, resolved_text, status, scheduled_at, sent_at,
              client_msg_id, resolved_vars, var_sources
       FROM sequence_run_steps
       WHERE run_id = $1
       ORDER BY step_index ASC`,
      [runId]
    );

    return {
      id: run.id,
      groupId: run.group_id,
      sequenceId: run.sequence_id,
      status: run.status,
      currentStepIndex: run.current_step_index,
      steps: stepsRes.rows.map((s) => ({
        index: s.step_index,
        accountRole: s.account_role,
        text: s.resolved_text,
        status: s.status,
        scheduledAt: toIsoOrNull(s.scheduled_at),
        sentAt: toIsoOrNull(s.sent_at),
        clientMsgId: s.client_msg_id,
        resolvedVars: s.resolved_vars || {},
        varSources: s.var_sources || {},
      })),
    };
  }

  public async listGroupSequenceRuns(groupId: string): Promise<SequenceRunDto[]> {
    const runs = await this.pool.query<{ id: string }>(
      'SELECT id FROM sequence_runs WHERE group_id = $1 ORDER BY created_at DESC LIMIT 20',
      [groupId]
    );
    const out: SequenceRunDto[] = [];
    for (const r of runs.rows) {
      out.push(await this.getSequenceRun(r.id));
    }
    return out;
  }

  private async tick(): Promise<void> {
    if (this.processing) return;
    this.processing = true;
    try {
      const dueRes = await this.pool.query<{
        step_id: string;
        run_id: string;
        group_id: string;
        step_index: number;
        account_role: SequenceAccountRole;
        resolved_text: string;
      }>(
        `SELECT s.id::text AS step_id, s.run_id, r.group_id, s.step_index, s.account_role, s.resolved_text
         FROM sequence_run_steps s
         JOIN sequence_runs r ON r.id = s.run_id
         WHERE r.status = 'running'
           AND s.status = 'pending'
           AND s.client_msg_id IS NULL
           AND s.scheduled_at IS NOT NULL
           AND s.scheduled_at <= NOW()
         ORDER BY s.scheduled_at ASC, s.id ASC
         LIMIT 50`
      );

      for (const due of dueRes.rows) {
        await this.executeDueStep(due);
      }
    } catch (err) {
      console.error('[sequenceService] tick error:', err);
    } finally {
      this.processing = false;
    }
  }

  private async executeDueStep(due: {
    step_id: string;
    run_id: string;
    group_id: string;
    step_index: number;
    account_role: SequenceAccountRole;
    resolved_text: string;
  }): Promise<void> {
    const events: WsEventFrame[] = [];
    let accountToKick: string | null = null;

    await withTransaction(this.pool, async (client) => {
      // Re-lock step & run
      const runRes = await client.query<{ status: SequenceRunStatus; group_status: string }>(
        `SELECT r.status, g.status AS group_status
         FROM sequence_runs r
         JOIN groups g ON g.id = r.group_id
         WHERE r.id = $1 FOR UPDATE`,
        [due.run_id]
      );
      const run = runRes.rows[0];
      if (!run || run.status !== 'running') return;

      if (run.group_status !== 'active') {
        await client.query(
          `UPDATE sequence_runs SET status = 'stopped', finished_at = NOW(), updated_at = NOW() WHERE id = $1`,
          [due.run_id]
        );
        events.push(
          await this.wsHub.insertEventInTx(client, 'sequence_run', {
            runId: due.run_id,
            groupId: due.group_id,
            status: 'stopped',
            currentStepIndex: due.step_index,
          })
        );
        return;
      }

      const stepCheck = await client.query<{ status: string; client_msg_id: string | null }>(
        'SELECT status, client_msg_id FROM sequence_run_steps WHERE id = $1 FOR UPDATE',
        [due.step_id]
      );
      if (
        !stepCheck.rows[0] ||
        stepCheck.rows[0].status !== 'pending' ||
        stepCheck.rows[0].client_msg_id !== null
      ) {
        return;
      }

      // Find candidate accounts matching accountRole in group_members
      const membersRes = await client.query<{
        account_id: string;
        platform_user_id: string;
        role: 'creator' | 'admin' | 'member';
        status: string;
        rate_limited_until: Date | null;
      }>(
        `SELECT gm.account_id, gm.platform_user_id, gm.role, a.status, a.rate_limited_until
         FROM group_members gm
         JOIN accounts a ON a.id = gm.account_id
         WHERE gm.group_id = $1`,
        [due.group_id]
      );

      const candidates =
        due.account_role === 'admin'
          ? membersRes.rows
              .filter((m) => m.role === 'admin' || m.role === 'creator')
              .sort((a, b) => {
                // Prefer 'admin' over 'creator', then accountId asc
                const roleRank = (r: string) => (r === 'admin' ? 0 : 1);
                if (roleRank(a.role) !== roleRank(b.role)) return roleRank(a.role) - roleRank(b.role);
                return a.account_id.localeCompare(b.account_id);
              })
          : membersRes.rows
              .filter((m) => m.role === 'member')
              .sort((a, b) => a.account_id.localeCompare(b.account_id));

      const onlineAcc = candidates.find((c) => c.status === 'online');
      if (onlineAcc) {
        const clientMsgId = crypto.randomUUID();
        await this.messageService.enqueueOutboundMessageInTx(client, {
          groupId: due.group_id,
          accountId: onlineAcc.account_id,
          senderPlatformUserId: onlineAcc.platform_user_id,
          text: due.resolved_text,
          clientMsgId,
        });
        await client.query(
          'UPDATE sequence_run_steps SET client_msg_id = $2 WHERE id = $1',
          [due.step_id, clientMsgId]
        );
        accountToKick = onlineAcc.account_id;
        return;
      }

      // Check if any matching candidate is rate_limited -> defer instead of skipping! (B1)
      const rateLimitedAccs = candidates.filter((c) => c.status === 'rate_limited');
      if (rateLimitedAccs.length > 0) {
        const earliestUntil = rateLimitedAccs
          .map((c) => c.rate_limited_until?.getTime() ?? Date.now() + 1000)
          .sort((a, b) => a - b)[0];
        const nextCheck = new Date(Math.max(Date.now() + 250, earliestUntil));
        await client.query(
          'UPDATE sequence_run_steps SET scheduled_at = $2 WHERE id = $1',
          [due.step_id, nextCheck]
        );
        return;
      }

      // No matching online or rate_limited account -> mark step skipped with timestamp and advance!
      const skippedAt = new Date();
      await client.query(
        `UPDATE sequence_run_steps SET status = 'skipped', sent_at = $2 WHERE id = $1`,
        [due.step_id, skippedAt]
      );
      const advEvents = await this.advanceAfterStepCompletionInTx(
        client,
        due.run_id,
        due.group_id,
        due.step_index,
        skippedAt
      );
      events.push(...advEvents);
    });

    this.wsHub.broadcastAll(events);
    if (accountToKick) {
      this.messageService.kickAccountDispatcher(accountToKick);
    }
  }

  private async handleMessageStatusChange(evt: MessageStatusChangeEvent): Promise<void> {
    const events: WsEventFrame[] = [];

    await withTransaction(this.pool, async (client) => {
      const stepRes = await client.query<{
        id: string;
        run_id: string;
        step_index: number;
        status: SequenceStepStatus;
      }>(
        `SELECT id::text, run_id, step_index, status
         FROM sequence_run_steps
         WHERE client_msg_id = $1
         FOR UPDATE`,
        [evt.clientMsgId]
      );
      const step = stepRes.rows[0];
      if (!step) return;

      const runRes = await client.query<{ group_id: string; status: SequenceRunStatus }>(
        'SELECT group_id, status FROM sequence_runs WHERE id = $1 FOR UPDATE',
        [step.run_id]
      );
      const run = runRes.rows[0];
      if (!run || run.status !== 'running') return;

      if (evt.deliveryStatus === 'accepted' && step.status === 'pending') {
        await client.query(`UPDATE sequence_run_steps SET status = 'accepted' WHERE id = $1`, [
          step.id,
        ]);
        return;
      }

      if (evt.deliveryStatus === 'sent' && (step.status === 'pending' || step.status === 'accepted')) {
        const sentAt = new Date(evt.sentAt);
        await client.query(
          `UPDATE sequence_run_steps SET status = 'sent', sent_at = $2 WHERE id = $1`,
          [step.id, sentAt]
        );
        const advEvents = await this.advanceAfterStepCompletionInTx(
          client,
          step.run_id,
          run.group_id,
          step.step_index,
          sentAt
        );
        events.push(...advEvents);
        return;
      }

      if (evt.deliveryStatus === 'failed' && (step.status === 'pending' || step.status === 'accepted')) {
        if (evt.failCode === 'GROUP_WRITE_FORBIDDEN' || evt.failCode === 'GROUP_UNREACHABLE') {
          await client.query(`UPDATE sequence_run_steps SET status = 'failed' WHERE id = $1`, [
            step.id,
          ]);
          await client.query(
            `UPDATE sequence_runs SET status = 'stopped', finished_at = NOW(), updated_at = NOW() WHERE id = $1`,
            [step.run_id]
          );
          events.push(
            await this.wsHub.insertEventInTx(client, 'sequence_run', {
              runId: step.run_id,
              groupId: run.group_id,
              status: 'stopped',
              currentStepIndex: step.step_index,
            })
          );
        } else {
          await client.query(`UPDATE sequence_run_steps SET status = 'failed' WHERE id = $1`, [
            step.id,
          ]);
          await client.query(
            `UPDATE sequence_runs SET status = 'failed', finished_at = NOW(), updated_at = NOW() WHERE id = $1`,
            [step.run_id]
          );
          events.push(
            await this.wsHub.insertEventInTx(client, 'sequence_run', {
              runId: step.run_id,
              groupId: run.group_id,
              status: 'failed',
              currentStepIndex: step.step_index,
            })
          );
        }
      }
    });

    this.wsHub.broadcastAll(events);
  }

  private async advanceAfterStepCompletionInTx(
    client: pg.PoolClient,
    runId: string,
    groupId: string,
    completedStepIndex: number,
    completedAt: Date
  ): Promise<WsEventFrame[]> {
    const events: WsEventFrame[] = [];
    const nextRes = await client.query<{
      id: string;
      step_index: number;
      delay_seconds: number;
    }>(
      `SELECT id::text, step_index, delay_seconds
       FROM sequence_run_steps
       WHERE run_id = $1 AND step_index > $2 AND status = 'pending'
       ORDER BY step_index ASC
       LIMIT 1`,
      [runId, completedStepIndex]
    );
    const nextStep = nextRes.rows[0];
    if (nextStep) {
      const nextScheduledAt = new Date(completedAt.getTime() + nextStep.delay_seconds * 1000);
      await client.query(
        'UPDATE sequence_run_steps SET scheduled_at = $2 WHERE id = $1',
        [nextStep.id, nextScheduledAt]
      );
      await client.query(
        'UPDATE sequence_runs SET current_step_index = $2, updated_at = NOW() WHERE id = $1',
        [runId, nextStep.step_index]
      );
      events.push(
        await this.wsHub.insertEventInTx(client, 'sequence_run', {
          runId,
          groupId,
          status: 'running',
          currentStepIndex: nextStep.step_index,
        })
      );
    } else {
      await client.query(
        `UPDATE sequence_runs SET status = 'finished', finished_at = NOW(), updated_at = NOW() WHERE id = $1`,
        [runId]
      );
      events.push(
        await this.wsHub.insertEventInTx(client, 'sequence_run', {
          runId,
          groupId,
          status: 'finished',
          currentStepIndex: completedStepIndex,
        })
      );
    }
    return events;
  }
}
