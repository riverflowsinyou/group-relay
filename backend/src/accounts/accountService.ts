import type pg from 'pg';
import {
  ALL_ACCOUNT_STATUSES,
  isAllowedAccountTransition,
  isTerminalAccountStatus,
  type AccountStatus,
  type WsEventFrame,
} from '@group-relay/shared';
import { ApiError, toIsoOrNull } from '../errors.js';
import { withTransaction } from '../db/pool.js';
import { GatewayClient, GatewayHttpError } from '../gateway/gatewayClient.js';
import type { WsHub } from '../ws/wsHub.js';

export interface AccountDto {
  id: string;
  status: AccountStatus;
  platformUserId: string | null;
  rateLimitedUntil: string | null;
}

interface AccountRow {
  id: string;
  status: AccountStatus;
  platform_user_id: string | null;
  rate_limited_until: Date | null;
}

export class AccountService {
  private rateLimitTimer: NodeJS.Timeout | null = null;
  private onAccountOnlineCallbacks: Array<(accountId: string) => void> = [];

  constructor(
    private readonly pool: pg.Pool,
    private readonly gateway: GatewayClient,
    private readonly wsHub: WsHub
  ) {}

  public onAccountOnline(cb: (accountId: string) => void): void {
    this.onAccountOnlineCallbacks.push(cb);
  }

  private notifyAccountOnline(accountId: string): void {
    for (const cb of this.onAccountOnlineCallbacks) {
      try {
        cb(accountId);
      } catch (err) {
        console.error('[accountService] onAccountOnline callback error:', err);
      }
    }
  }

  public start(): void {
    if (this.rateLimitTimer) return;
    this.rateLimitTimer = setInterval(() => {
      void this.recoverExpiredRateLimits().catch((err) => {
        console.error('[accountService] recoverExpiredRateLimits error:', err);
      });
    }, 300);
    // Run immediately on startup to handle rate limits expired during downtime
    void this.recoverExpiredRateLimits().catch(() => {});
  }

  public stop(): void {
    if (this.rateLimitTimer) {
      clearInterval(this.rateLimitTimer);
      this.rateLimitTimer = null;
    }
  }

  private toDto(row: AccountRow): AccountDto {
    return {
      id: row.id,
      status: row.status,
      platformUserId: row.platform_user_id,
      rateLimitedUntil: toIsoOrNull(row.rate_limited_until),
    };
  }

  public async listAccounts(): Promise<AccountDto[]> {
    const res = await this.pool.query<AccountRow>(
      'SELECT id, status, platform_user_id, rate_limited_until FROM accounts ORDER BY id ASC'
    );
    return res.rows.map((r) => this.toDto(r));
  }

  public async getAccount(id: string): Promise<AccountDto | null> {
    const res = await this.pool.query<AccountRow>(
      'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1',
      [id]
    );
    return res.rows[0] ? this.toDto(res.rows[0]) : null;
  }

  public async connectAccount(accountId: string): Promise<{ status: AccountStatus; platformUserId: string }> {
    const existing = await this.getAccount(accountId);
    if (!existing) {
      throw new ApiError(404, 'ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
    }
    if (existing.status !== 'idle' && existing.status !== 'disconnected') {
      throw new ApiError(
        409,
        'ILLEGAL_TRANSITION',
        `Cannot connect account from status ${existing.status}`
      );
    }

    const platformUserId = await this.gatewayConnectOrTerminal(accountId);

    const events: WsEventFrame[] = [];
    await withTransaction(this.pool, async (client) => {
      const rowRes = await client.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
        [accountId]
      );
      const current = rowRes.rows[0];
      if (!current) {
        throw new ApiError(404, 'ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
      }
      if (current.status !== existing.status) {
        throw new ApiError(409, 'CAS_CONFLICT', `Account status changed to ${current.status}`);
      }
      await client.query(
        `UPDATE accounts
         SET status = 'online', platform_user_id = $2, rate_limited_until = NULL, updated_at = NOW()
         WHERE id = $1`,
        [accountId, platformUserId]
      );
      events.push(
        await this.wsHub.insertEventInTx(client, 'account_status_changed', {
          accountId,
          from: current.status,
          to: 'online',
        })
      );
    });

    this.wsHub.broadcastAll(events);
    this.notifyAccountOnline(accountId);
    return { status: 'online', platformUserId };
  }

  private async gatewayConnectOrTerminal(accountId: string): Promise<string> {
    try {
      const resp = await this.gateway.connectAccount(accountId);
      return resp.platformUserId;
    } catch (err) {
      if (err instanceof GatewayHttpError) {
        if (err.code === 'ACCOUNT_SUSPENDED') {
          await this.enterTerminalState(accountId, 'suspended');
          throw new ApiError(409, 'ACCOUNT_SUSPENDED', 'Account is suspended by gateway');
        }
        if (err.code === 'SESSION_EXPIRED') {
          await this.enterTerminalState(accountId, 'session_expired');
          throw new ApiError(409, 'SESSION_EXPIRED', 'Account session has expired');
        }
      }
      throw err;
    }
  }

  /**
   * Manual operator state transition with strict validation, matrix enforcement, and atomic CAS.
   */
  public async manualTransition(
    accountId: string,
    to: string,
    expectedFrom: string
  ): Promise<{ status: AccountStatus }> {
    if (
      !to ||
      !expectedFrom ||
      !ALL_ACCOUNT_STATUSES.includes(to as AccountStatus) ||
      !ALL_ACCOUNT_STATUSES.includes(expectedFrom as AccountStatus)
    ) {
      throw new ApiError(
        400,
        'VALIDATION_ERROR',
        'Both "to" and "expectedFrom" must be valid account statuses'
      );
    }

    const fromStatus = expectedFrom as AccountStatus;
    const toStatus = to as AccountStatus;

    // Check existence first (404 ACCOUNT_NOT_FOUND)
    const existsRes = await this.pool.query<{ id: string }>('SELECT id FROM accounts WHERE id = $1', [
      accountId,
    ]);
    if (existsRes.rows.length === 0) {
      throw new ApiError(404, 'ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
    }

    // Check transition table (409 ILLEGAL_TRANSITION)
    if (!isAllowedAccountTransition(fromStatus, toStatus)) {
      throw new ApiError(
        409,
        'ILLEGAL_TRANSITION',
        `Transition from ${fromStatus} to ${toStatus} is not allowed`
      );
    }

    // Marking idle/disconnected -> online means the account must really be connected on the gateway
    let connectedPlatformUserId: string | null = null;
    if (toStatus === 'online' && (fromStatus === 'idle' || fromStatus === 'disconnected')) {
      const pre = await this.pool.query<{ status: AccountStatus }>(
        'SELECT status FROM accounts WHERE id = $1',
        [accountId]
      );
      if (pre.rows[0]?.status !== fromStatus) {
        throw new ApiError(
          409,
          'CAS_CONFLICT',
          `Expected account status ${fromStatus}, but actual status is ${pre.rows[0]?.status}`
        );
      }
      connectedPlatformUserId = await this.gatewayConnectOrTerminal(accountId);
    }

    // Perform atomic CAS in PostgreSQL
    const events: WsEventFrame[] = [];
    await withTransaction(this.pool, async (client) => {
      const lockRes = await client.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
        [accountId]
      );
      const current = lockRes.rows[0];
      if (!current) {
        throw new ApiError(404, 'ACCOUNT_NOT_FOUND', `Account ${accountId} not found`);
      }
      if (current.status !== fromStatus) {
        throw new ApiError(
          409,
          'CAS_CONFLICT',
          `Expected account status ${fromStatus}, but actual status is ${current.status}`
        );
      }

      if (isTerminalAccountStatus(toStatus)) {
        const termEvents = await this.applyTerminalStateInTx(
          client,
          accountId,
          current.status,
          toStatus as 'suspended' | 'session_expired'
        );
        events.push(...termEvents);
      } else {
        // rate_limited -> online (manual) keeps rate_limited_until so the dispatcher still
        // respects the gateway cooldown (sending during it would reset the gateway timer).
        await client.query(
          `UPDATE accounts
           SET status = $2,
               platform_user_id = COALESCE($3, platform_user_id),
               rate_limited_until = CASE
                 WHEN $2 = 'rate_limited' THEN rate_limited_until
                 WHEN $2 = 'online' AND status = 'rate_limited' THEN rate_limited_until
                 ELSE NULL END,
               updated_at = NOW()
           WHERE id = $1`,
          [accountId, toStatus, connectedPlatformUserId]
        );
        events.push(
          await this.wsHub.insertEventInTx(client, 'account_status_changed', {
            accountId,
            from: fromStatus,
            to: toStatus,
          })
        );
      }
    });

    // When marking disconnected or idle, call gateway disconnect
    if (toStatus === 'disconnected' || toStatus === 'idle') {
      try {
        await this.gateway.disconnectAccount(accountId);
      } catch (err) {
        // Ignore if gateway already considers it offline/terminal
        console.warn(`[accountService] gateway disconnect warning for ${accountId}:`, err);
      }
    }

    // Broadcast ONLY AFTER DB transaction committed
    this.wsHub.broadcastAll(events);
    if (toStatus === 'online') {
      this.notifyAccountOnline(accountId);
    }

    return { status: toStatus };
  }

  /**
   * Apply rate_limited state or refresh rateLimitedUntil (refreshing does NOT emit a status transition).
   */
  public async markRateLimited(accountId: string, retryAfterSeconds: number): Promise<void> {
    const until = new Date(Date.now() + Math.max(1, retryAfterSeconds) * 1000);
    const events: WsEventFrame[] = [];

    await withTransaction(this.pool, async (client) => {
      const res = await client.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
        [accountId]
      );
      const current = res.rows[0];
      if (!current) return;

      if (current.status === 'online') {
        await client.query(
          `UPDATE accounts
           SET status = 'rate_limited', rate_limited_until = $2, updated_at = NOW()
           WHERE id = $1`,
          [accountId, until]
        );
        events.push(
          await this.wsHub.insertEventInTx(client, 'account_status_changed', {
            accountId,
            from: 'online',
            to: 'rate_limited',
          })
        );
      } else if (current.status === 'rate_limited') {
        // Refreshing rateLimitedUntil does not count as a state transition
        await client.query(
          `UPDATE accounts
           SET rate_limited_until = $2, updated_at = NOW()
           WHERE id = $1`,
          [accountId, until]
        );
      }
    });

    this.wsHub.broadcastAll(events);
  }

  /**
   * Enter terminal state (suspended | session_expired) from gateway event, send error, or internal trigger.
   * Idempotently ignores re-entering the same terminal state.
   */
  public async enterTerminalState(
    accountId: string,
    target: 'suspended' | 'session_expired'
  ): Promise<void> {
    const events: WsEventFrame[] = [];

    await withTransaction(this.pool, async (client) => {
      const res = await client.query<AccountRow>(
        'SELECT id, status, platform_user_id, rate_limited_until FROM accounts WHERE id = $1 FOR UPDATE',
        [accountId]
      );
      const current = res.rows[0];
      if (!current) return;

      // Silently ignore re-entering the same terminal state (A1)
      if (current.status === target) return;
      // Do not transition out of a different terminal state
      if (isTerminalAccountStatus(current.status)) return;

      const termEvents = await this.applyTerminalStateInTx(client, accountId, current.status, target);
      events.push(...termEvents);
    });

    this.wsHub.broadcastAll(events);
  }

  /**
   * Atomic terminal transition + all A1 side effects inside a single PostgreSQL transaction:
   * 1) Update account status to terminal
   * 2) Remove account from all group_members
   * 3) Cancel all queued outbound messages with failCode = 'ACCOUNT_TERMINAL'
   * 4) Mark corresponding sequence_run_steps as 'skipped' (with sent_at = NOW()) and advance/schedule next step
   * 5) Insert account_status_changed + account_terminal WS events (and sequence_run events if changed)
   */
  private async applyTerminalStateInTx(
    client: pg.PoolClient,
    accountId: string,
    fromStatus: AccountStatus,
    target: 'suspended' | 'session_expired'
  ): Promise<WsEventFrame[]> {
    const events: WsEventFrame[] = [];

    // 1. Update account status
    await client.query(
      `UPDATE accounts
       SET status = $2, rate_limited_until = NULL, updated_at = NOW()
       WHERE id = $1`,
      [accountId, target]
    );

    // 2. Remove from all group memberships
    await client.query('DELETE FROM group_members WHERE account_id = $1', [accountId]);

    // 3. Cancel all queued outbound messages for this account
    const cancelledMsgs = await client.query<{ client_msg_id: string | null; group_id: string }>(
      `UPDATE messages
       SET delivery_status = 'cancelled',
           fail_code = 'ACCOUNT_TERMINAL',
           dispatch_state = 'done',
           updated_at = NOW()
       WHERE account_id = $1 AND delivery_status = 'queued'
       RETURNING client_msg_id, group_id`,
      [accountId]
    );
    for (const m of cancelledMsgs.rows) {
      events.push(
        await this.wsHub.insertEventInTx(client, 'message', {
          groupId: m.group_id,
          msgId: null,
          isOwn: true,
          clientMsgId: m.client_msg_id,
          deliveryStatus: 'cancelled',
        })
      );
    }

    // 4. Mark corresponding sequence steps as skipped and advance schedule
    const cancelledClientIds = cancelledMsgs.rows
      .map((r) => r.client_msg_id)
      .filter((id): id is string => Boolean(id));

    if (cancelledClientIds.length > 0) {
      const skippedSteps = await client.query<{
        run_id: string;
        step_index: number;
      }>(
        `UPDATE sequence_run_steps
         SET status = 'skipped', sent_at = NOW()
         WHERE client_msg_id = ANY($1::text[]) AND status IN ('pending', 'accepted')
         RETURNING run_id, step_index`,
        [cancelledClientIds]
      );

      for (const s of skippedSteps.rows) {
        const nextStepRes = await client.query<{
          step_index: number;
          delay_seconds: number;
        }>(
          `SELECT step_index, delay_seconds
           FROM sequence_run_steps
           WHERE run_id = $1 AND step_index > $2 AND status = 'pending'
           ORDER BY step_index ASC
           LIMIT 1`,
          [s.run_id, s.step_index]
        );
        const runRes = await client.query<{ group_id: string; status: string }>(
          'SELECT group_id, status FROM sequence_runs WHERE id = $1 FOR UPDATE',
          [s.run_id]
        );
        const run = runRes.rows[0];
        if (!run || run.status !== 'running') continue;

        const nextStep = nextStepRes.rows[0];
        if (nextStep) {
          await client.query(
            `UPDATE sequence_run_steps
             SET scheduled_at = NOW() + ($3 || ' seconds')::interval
             WHERE run_id = $1 AND step_index = $2`,
            [s.run_id, nextStep.step_index, String(nextStep.delay_seconds)]
          );
          await client.query(
            `UPDATE sequence_runs
             SET current_step_index = $2, updated_at = NOW()
             WHERE id = $1`,
            [s.run_id, nextStep.step_index]
          );
          events.push(
            await this.wsHub.insertEventInTx(client, 'sequence_run', {
              runId: s.run_id,
              groupId: run.group_id,
              status: 'running',
              currentStepIndex: nextStep.step_index,
            })
          );
        } else {
          await client.query(
            `UPDATE sequence_runs
             SET status = 'finished', finished_at = NOW(), updated_at = NOW()
             WHERE id = $1`,
            [s.run_id]
          );
          events.push(
            await this.wsHub.insertEventInTx(client, 'sequence_run', {
              runId: s.run_id,
              groupId: run.group_id,
              status: 'finished',
              currentStepIndex: s.step_index,
            })
          );
        }
      }
    }

    // 5. Emit account_status_changed and account_terminal events
    events.push(
      await this.wsHub.insertEventInTx(client, 'account_status_changed', {
        accountId,
        from: fromStatus,
        to: target,
      })
    );
    events.push(
      await this.wsHub.insertEventInTx(client, 'account_terminal', {
        accountId,
        status: target,
      })
    );

    return events;
  }

  public async recoverExpiredRateLimits(): Promise<void> {
    const expired = await this.pool.query<{ id: string }>(
      `SELECT id FROM accounts
       WHERE status = 'rate_limited' AND rate_limited_until IS NOT NULL AND rate_limited_until <= NOW()
       ORDER BY rate_limited_until ASC
       LIMIT 100`
    );

    for (const row of expired.rows) {
      const events: WsEventFrame[] = [];
      let recovered = false;

      await withTransaction(this.pool, async (client) => {
        const upd = await client.query<{ id: string }>(
          `UPDATE accounts
           SET status = 'online', rate_limited_until = NULL, updated_at = NOW()
           WHERE id = $1 AND status = 'rate_limited' AND rate_limited_until <= NOW()
           RETURNING id`,
          [row.id]
        );
        if (upd.rows.length > 0) {
          recovered = true;
          events.push(
            await this.wsHub.insertEventInTx(client, 'account_status_changed', {
              accountId: row.id,
              from: 'rate_limited',
              to: 'online',
            })
          );
        }
      });

      if (recovered) {
        this.wsHub.broadcastAll(events);
        this.notifyAccountOnline(row.id);
      }
    }
  }
}
