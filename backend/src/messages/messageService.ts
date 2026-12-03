import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import type pg from 'pg';
import type { DeliveryStatus, WsEventFrame } from '@group-relay/shared';
import { ApiError, toIsoOrNull } from '../errors.js';
import { withTransaction } from '../db/pool.js';
import { GatewayClient, GatewayHttpError } from '../gateway/gatewayClient.js';
import type { AccountService } from '../accounts/accountService.js';
import type { WsHub } from '../ws/wsHub.js';

export interface MessageItemDto {
  msgId: string | null;
  clientMsgId: string | null;
  senderPlatformUserId: string;
  isOwn: boolean;
  text: string;
  sentAt: string;
  deliveryStatus: DeliveryStatus | null;
  failCode: string | null;
  localFilePath?: string | null;
}

interface CursorPayload {
  sentAt: string;
  id: string;
}

function encodeCursor(sentAt: string, id: string): string {
  return Buffer.from(JSON.stringify({ sentAt, id }), 'utf8').toString('base64url');
}

function decodeCursor(cursor: string): CursorPayload | null {
  try {
    const raw = Buffer.from(cursor, 'base64url').toString('utf8');
    const parsed = JSON.parse(raw) as Partial<CursorPayload>;
    if (typeof parsed.sentAt === 'string' && typeof parsed.id === 'string') {
      return { sentAt: parsed.sentAt, id: parsed.id };
    }
    return null;
  } catch {
    return null;
  }
}

export interface MessageStatusChangeEvent {
  clientMsgId: string;
  groupId: string;
  deliveryStatus: DeliveryStatus;
  msgId: string | null;
  sentAt: string;
  failCode: string | null;
}

export interface InboundNonOwnMessage {
  groupId: string;
  gatewayGroupId: string;
  msgId: string;
  senderPlatformUserId: string;
  text: string;
  sentAt: string;
}

export class MessageService {
  private activeAccountLoops = new Set<string>();
  private dispatchInterval: NodeJS.Timeout | null = null;
  private unknownReconcileInterval: NodeJS.Timeout | null = null;
  private mediaCleanupInterval: NodeJS.Timeout | null = null;
  private reconcilingClientIds = new Set<string>();
  private stopped = false;

  private statusListeners = new Set<(evt: MessageStatusChangeEvent) => void>();
  private inboundNonOwnListeners = new Set<(msg: InboundNonOwnMessage) => void>();

  constructor(
    private readonly pool: pg.Pool,
    private readonly gateway: GatewayClient,
    private readonly accountService: AccountService,
    private readonly wsHub: WsHub,
    private readonly mediaDir: string,
    private readonly mediaRetentionDays: number
  ) {
    this.accountService.onAccountOnline((accountId) => {
      this.kickAccountDispatcher(accountId);
    });
  }

  public onMessageStatusChange(cb: (evt: MessageStatusChangeEvent) => void): () => void {
    this.statusListeners.add(cb);
    return () => this.statusListeners.delete(cb);
  }

  public onInboundNonOwnMessage(cb: (msg: InboundNonOwnMessage) => void): () => void {
    this.inboundNonOwnListeners.add(cb);
    return () => this.inboundNonOwnListeners.delete(cb);
  }

  private emitStatusChange(evt: MessageStatusChangeEvent): void {
    // Live timeline: push a `message` WS event for every persisted own-message status change
    if (evt.deliveryStatus !== 'sent') {
      void this.wsHub
        .publish('message', {
          groupId: evt.groupId,
          msgId: evt.msgId,
          isOwn: true,
          clientMsgId: evt.clientMsgId,
          deliveryStatus: evt.deliveryStatus,
        })
        .catch(() => {});
    }
    for (const cb of this.statusListeners) {
      try {
        cb(evt);
      } catch (err) {
        console.error('[messageService] statusListener error:', err);
      }
    }
  }

  private emitInboundNonOwn(msg: InboundNonOwnMessage): void {
    for (const cb of this.inboundNonOwnListeners) {
      try {
        cb(msg);
      } catch (err) {
        console.error('[messageService] inboundNonOwnListener error:', err);
      }
    }
  }

  public async start(): Promise<void> {
    this.stopped = false;
    // Crash recovery: any message left in dispatch_state = 'in_flight' while 'queued'
    // may have been received by gateway before crash -> transition to 'unknown' for by-client-id check!
    await this.pool.query(
      `UPDATE messages
       SET delivery_status = 'unknown',
           unknown_since = COALESCE(unknown_since, send_attempted_at, updated_at, NOW()),
           dispatch_state = 'done',
           updated_at = NOW()
       WHERE delivery_status = 'queued' AND dispatch_state = 'in_flight'`
    );

    // Kick all online accounts that have queued messages
    void this.kickAllQueuedAccounts();
    void this.reconcileUnknownMessages();

    this.dispatchInterval = setInterval(() => {
      if (!this.stopped) {
        void this.kickAllQueuedAccounts().catch(() => {});
      }
    }, 500);

    this.unknownReconcileInterval = setInterval(() => {
      if (!this.stopped) {
        void this.reconcileUnknownMessages().catch(() => {});
      }
    }, 350);

    // Periodic media cleanup (every 10 minutes)
    this.mediaCleanupInterval = setInterval(() => {
      if (!this.stopped) {
        void this.cleanupExpiredMedia().catch((err) => {
          console.error('[messageService] media cleanup error:', err);
        });
      }
    }, 10 * 60 * 1000);
  }

  public stop(): void {
    this.stopped = true;
    if (this.dispatchInterval) {
      clearInterval(this.dispatchInterval);
      this.dispatchInterval = null;
    }
    if (this.unknownReconcileInterval) {
      clearInterval(this.unknownReconcileInterval);
      this.unknownReconcileInterval = null;
    }
    if (this.mediaCleanupInterval) {
      clearInterval(this.mediaCleanupInterval);
      this.mediaCleanupInterval = null;
    }
  }

  /**
   * Operator or internal send: validates membership & account availability, persists queued row BEFORE calling gateway.
   */
  public async enqueueOutboundMessage(params: {
    groupId: string;
    accountId: string;
    text: string;
    clientMsgId?: string;
    skipOperatorValidation?: boolean;
  }): Promise<{ clientMsgId: string }> {
    const clientMsgId = params.clientMsgId || crypto.randomUUID();

    // Check group
    const groupRes = await this.pool.query<{ id: string; status: string }>(
      'SELECT id, status FROM groups WHERE id = $1',
      [params.groupId]
    );
    const group = groupRes.rows[0];
    if (!group) {
      throw new ApiError(404, 'GROUP_NOT_FOUND', `Group ${params.groupId} not found`);
    }

    // Check account status
    const accRes = await this.pool.query<{
      id: string;
      status: string;
      platform_user_id: string | null;
    }>('SELECT id, status, platform_user_id FROM accounts WHERE id = $1', [params.accountId]);
    const acc = accRes.rows[0];
    if (!acc) {
      throw new ApiError(404, 'ACCOUNT_NOT_FOUND', `Account ${params.accountId} not found`);
    }

    if (!params.skipOperatorValidation) {
      if (acc.status !== 'online' && acc.status !== 'rate_limited') {
        throw new ApiError(
          409,
          'ACCOUNT_UNAVAILABLE',
          `Account ${params.accountId} is in status ${acc.status}`
        );
      }

      const memRes = await this.pool.query<{ account_id: string }>(
        'SELECT account_id FROM group_members WHERE group_id = $1 AND account_id = $2',
        [params.groupId, params.accountId]
      );
      if (memRes.rows.length === 0) {
        throw new ApiError(
          409,
          'ACCOUNT_NOT_IN_GROUP',
          `Account ${params.accountId} is not a member of group ${params.groupId}`
        );
      }
    }

    const senderPlatformUserId = acc.platform_user_id || `pu_${acc.id}`;

    // Write-ahead persistence: commit 'queued' record BEFORE touching gateway
    await this.pool.query(
      `INSERT INTO messages (
         group_id, client_msg_id, account_id, sender_platform_user_id,
         is_own, text, sent_at, delivery_status, dispatch_state
       ) VALUES ($1, $2, $3, $4, TRUE, $5, NOW(), 'queued', 'pending')`,
      [params.groupId, clientMsgId, params.accountId, senderPlatformUserId, params.text]
    );

    await this.wsHub.publish('message', {
      groupId: params.groupId,
      msgId: null,
      isOwn: true,
      clientMsgId,
      deliveryStatus: 'queued',
    });

    if (acc.status === 'online') {
      this.kickAccountDispatcher(params.accountId);
    }

    return { clientMsgId };
  }

  public async enqueueOutboundMessageInTx(
    client: pg.PoolClient,
    params: {
      groupId: string;
      accountId: string;
      senderPlatformUserId: string;
      text: string;
      clientMsgId: string;
    }
  ): Promise<void> {
    await client.query(
      `INSERT INTO messages (
         group_id, client_msg_id, account_id, sender_platform_user_id,
         is_own, text, sent_at, delivery_status, dispatch_state
       ) VALUES ($1, $2, $3, $4, TRUE, $5, NOW(), 'queued', 'pending')`,
      [params.groupId, params.clientMsgId, params.accountId, params.senderPlatformUserId, params.text]
    );
  }

  public async getMessageByClientMsgId(clientMsgId: string): Promise<{
    id: string;
    groupId: string;
    msgId: string | null;
    clientMsgId: string;
    deliveryStatus: DeliveryStatus;
    failCode: string | null;
    sentAt: string;
  } | null> {
    const res = await this.pool.query<{
      id: string;
      group_id: string;
      msg_id: string | null;
      client_msg_id: string;
      delivery_status: DeliveryStatus;
      fail_code: string | null;
      sent_at: Date;
    }>(
      `SELECT id::text, group_id, msg_id, client_msg_id, delivery_status, fail_code, sent_at
       FROM messages WHERE client_msg_id = $1`,
      [clientMsgId]
    );
    const r = res.rows[0];
    if (!r) return null;
    return {
      id: r.id,
      groupId: r.group_id,
      msgId: r.msg_id,
      clientMsgId: r.client_msg_id,
      deliveryStatus: r.delivery_status,
      failCode: r.fail_code,
      sentAt: r.sent_at.toISOString(),
    };
  }

  public kickAccountDispatcher(accountId: string): void {
    if (this.stopped) return;
    if (this.activeAccountLoops.has(accountId)) return;
    this.activeAccountLoops.add(accountId);
    void this.runAccountDispatchLoop(accountId)
      .catch((err) => {
        if (!this.stopped) console.error(`[messageService] dispatch loop error (${accountId}):`, err);
      })
      .finally(() => {
        this.activeAccountLoops.delete(accountId);
      });
  }

  private async kickAllQueuedAccounts(): Promise<void> {
    const res = await this.pool.query<{ account_id: string }>(
      `SELECT DISTINCT m.account_id
       FROM messages m
       JOIN accounts a ON a.id = m.account_id
       WHERE m.delivery_status = 'queued'
         AND m.dispatch_state = 'pending'
         AND a.status = 'online'
       LIMIT 100`
    );
    for (const r of res.rows) {
      this.kickAccountDispatcher(r.account_id);
    }
  }

  private async runAccountDispatchLoop(accountId: string): Promise<void> {
    while (!this.stopped) {
      // Check account is currently online and not rate-limited
      const accRes = await this.pool.query<{ status: string; rate_limited_until: Date | null }>(
        'SELECT status, rate_limited_until FROM accounts WHERE id = $1',
        [accountId]
      );
      const acc = accRes.rows[0];
      if (!acc || acc.status !== 'online') return;
      if (acc.rate_limited_until && acc.rate_limited_until.getTime() > Date.now()) return;

      // Atomically claim earliest pending queued message for this account using FOR UPDATE SKIP LOCKED
      // (multi-instance safe without lock contention)
      const claimedRes = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        group_status: string;
        client_msg_id: string;
        text: string;
      }>(
        `WITH next_msg AS (
           SELECT m.id
           FROM messages m
           WHERE m.account_id = $1
             AND m.delivery_status = 'queued'
             AND m.dispatch_state = 'pending'
           ORDER BY m.created_at ASC, m.id ASC
           FOR UPDATE SKIP LOCKED
           LIMIT 1
         )
         UPDATE messages m
         SET dispatch_state = 'in_flight', send_attempted_at = NOW(), updated_at = NOW()
         FROM next_msg, groups g
         WHERE m.id = next_msg.id AND g.id = m.group_id
         RETURNING m.id::text, m.group_id, g.gateway_group_id, g.status AS group_status, m.client_msg_id, m.text`,
        [accountId]
      );
      const msg = claimedRes.rows[0];
      if (!msg) return;

      // If group is already unreachable/left, fail immediately
      if (msg.group_status === 'unreachable') {
        await this.markMessageFailed(msg.client_msg_id, msg.group_id, 'GROUP_UNREACHABLE');
        continue;
      }

      try {
        await this.gateway.sendMessage(msg.gateway_group_id, accountId, msg.client_msg_id, msg.text);
        // Transition queued -> accepted (do NOT overwrite if SSE message_sent already set 'sent')
        const updRes = await this.pool.query<{
          delivery_status: DeliveryStatus;
          msg_id: string | null;
          sent_at: Date;
        }>(
          `UPDATE messages
           SET delivery_status = CASE WHEN delivery_status IN ('queued', 'unknown') THEN 'accepted' ELSE delivery_status END,
               dispatch_state = 'done',
               updated_at = NOW()
           WHERE client_msg_id = $1
           RETURNING delivery_status, msg_id, sent_at`,
          [msg.client_msg_id]
        );
        const row = updRes.rows[0];
        if (row) {
          this.emitStatusChange({
            clientMsgId: msg.client_msg_id,
            groupId: msg.group_id,
            deliveryStatus: row.delivery_status,
            msgId: row.msg_id,
            sentAt: row.sent_at.toISOString(),
            failCode: null,
          });
        }
      } catch (err) {
        if (err instanceof GatewayHttpError) {
          if (err.code === 'RATE_LIMITED') {
            const retryAfter = Number(err.body.retryAfterSeconds ?? 5);
            // Keep queued and reset dispatch_state to pending so it sends in order after cooldown!
            await this.pool.query(
              `UPDATE messages
               SET dispatch_state = 'pending', updated_at = NOW()
               WHERE client_msg_id = $1 AND delivery_status = 'queued'`,
              [msg.client_msg_id]
            );
            await this.accountService.markRateLimited(accountId, retryAfter);
            return; // Stop dispatching this account until cooldown ends
          }

          if (err.code === 'ACCOUNT_SUSPENDED') {
            await this.markMessageFailed(msg.client_msg_id, msg.group_id, 'ACCOUNT_SUSPENDED');
            await this.accountService.enterTerminalState(accountId, 'suspended');
            return;
          }

          if (err.code === 'SESSION_EXPIRED') {
            await this.markMessageFailed(msg.client_msg_id, msg.group_id, 'SESSION_EXPIRED');
            await this.accountService.enterTerminalState(accountId, 'session_expired');
            return;
          }

          if (err.code === 'GROUP_WRITE_FORBIDDEN') {
            await this.markMessageFailed(msg.client_msg_id, msg.group_id, 'GROUP_WRITE_FORBIDDEN');
            await this.markGroupUnreachable(msg.group_id);
            continue;
          }

          if (err.code === 'SENDER_NOT_IN_GROUP' || err.code === 'ACCOUNT_OFFLINE') {
            await this.markMessageFailed(msg.client_msg_id, msg.group_id, err.code);
            continue;
          }

          if (err.code === 'NETWORK_TIMEOUT' || err.status === 504) {
            await this.pool.query(
              `UPDATE messages
               SET delivery_status = 'unknown',
                   unknown_since = COALESCE(unknown_since, NOW()),
                   dispatch_state = 'done',
                   updated_at = NOW()
               WHERE client_msg_id = $1 AND delivery_status = 'queued'`,
              [msg.client_msg_id]
            );
            void this.reconcileSingleUnknown(msg.client_msg_id).catch(() => {});
            continue;
          }

          if (err.status === 503 || err.code === 'SERVICE_UNAVAILABLE') {
            // Transient gateway outage: keep queued and back off briefly
            await this.pool.query(
              `UPDATE messages
               SET dispatch_state = 'pending', updated_at = NOW()
               WHERE client_msg_id = $1 AND delivery_status = 'queued'`,
              [msg.client_msg_id]
            );
            await new Promise((r) => setTimeout(r, 500));
            return;
          }
        }

        // Fallback: unexpected error -> mark unknown so reconciliation handles it safely
        await this.pool.query(
          `UPDATE messages
           SET delivery_status = 'unknown',
               unknown_since = COALESCE(unknown_since, NOW()),
               dispatch_state = 'done',
               updated_at = NOW()
           WHERE client_msg_id = $1 AND delivery_status = 'queued'`,
          [msg.client_msg_id]
        );
      }
    }
  }

  private async markMessageFailed(
    clientMsgId: string,
    groupId: string,
    failCode: string
  ): Promise<void> {
    const res = await this.pool.query<{ sent_at: Date }>(
      `UPDATE messages
       SET delivery_status = 'failed',
           fail_code = $2,
           dispatch_state = 'done',
           updated_at = NOW()
       WHERE client_msg_id = $1 AND delivery_status NOT IN ('sent', 'cancelled')
       RETURNING sent_at`,
      [clientMsgId, failCode]
    );
    if (res.rows.length > 0) {
      this.emitStatusChange({
        clientMsgId,
        groupId,
        deliveryStatus: 'failed',
        msgId: null,
        sentAt: res.rows[0].sent_at.toISOString(),
        failCode,
      });
    }
  }

  /**
   * Reconcile messages in delivery_status = 'unknown' (from 504 NETWORK_TIMEOUT or crash during send).
   * - Polls GET /groups/:gid/messages/by-client-id/:clientMsgId
   * - On 503: keeps 'unknown' until lookup recovers (resolves within 2s after recovery)
   * - On 200: marks 'sent' with gateway msgId & sentAt
   * - On 404 after > 2.1s since unknown_since: confirmed NOT sent ->
   *     if retry_count === 0: resend ONCE with the SAME clientMsgId
   *     else: mark 'failed' with failCode = 'NETWORK_TIMEOUT'
   */
  private async reconcileUnknownMessages(): Promise<void> {
    const res = await this.pool.query<{ client_msg_id: string }>(
      `SELECT client_msg_id
       FROM messages
       WHERE delivery_status = 'unknown' AND client_msg_id IS NOT NULL
       ORDER BY unknown_since ASC NULLS FIRST
       LIMIT 50`
    );
    for (const r of res.rows) {
      void this.reconcileSingleUnknown(r.client_msg_id).catch(() => {});
    }
  }

  private async reconcileSingleUnknown(clientMsgId: string): Promise<void> {
    if (this.reconcilingClientIds.has(clientMsgId)) return;
    this.reconcilingClientIds.add(clientMsgId);
    try {
      const res = await this.pool.query<{
        id: string;
        group_id: string;
        gateway_group_id: string;
        account_id: string;
        text: string;
        delivery_status: DeliveryStatus;
        retry_count: number;
        unknown_since: Date | null;
      }>(
        `SELECT m.id::text, m.group_id, g.gateway_group_id, m.account_id, m.text,
                m.delivery_status, m.retry_count, m.unknown_since
         FROM messages m
         JOIN groups g ON g.id = m.group_id
         WHERE m.client_msg_id = $1`,
        [clientMsgId]
      );
      const msg = res.rows[0];
      if (!msg || msg.delivery_status !== 'unknown') return;

      let lookup: { found: true; msgId: string; sentAt: string } | { found: false };
      try {
        lookup = await this.gateway.getMessageByClientId(msg.gateway_group_id, clientMsgId);
      } catch (err) {
        if (err instanceof GatewayHttpError && (err.status === 503 || err.code === 'SERVICE_UNAVAILABLE')) {
          // Keep unknown during 503 outage!
          return;
        }
        return;
      }

      if (lookup.found) {
        await this.handleMessageSent(clientMsgId, lookup.msgId, lookup.sentAt);
        return;
      }

      // Not found (404). Only conclude "definitely not sent" after > 2100ms past unknown_since!
      const unknownSinceMs = msg.unknown_since ? msg.unknown_since.getTime() : Date.now();
      if (Date.now() - unknownSinceMs < 2100) {
        return;
      }

      if (msg.retry_count === 0) {
        // Retry ONCE with the SAME clientMsgId
        const claimed = await this.pool.query(
          `UPDATE messages
           SET retry_count = 1, send_attempted_at = NOW(), unknown_since = NOW(), updated_at = NOW()
           WHERE client_msg_id = $1 AND delivery_status = 'unknown' AND retry_count = 0
           RETURNING id`,
          [clientMsgId]
        );
        if (claimed.rows.length === 0) return;

        try {
          await this.gateway.sendMessage(msg.gateway_group_id, msg.account_id, clientMsgId, msg.text);
          const upd = await this.pool.query<{
            delivery_status: DeliveryStatus;
            msg_id: string | null;
            sent_at: Date;
          }>(
            `UPDATE messages
             SET delivery_status = CASE WHEN delivery_status = 'unknown' THEN 'accepted' ELSE delivery_status END,
                 updated_at = NOW()
             WHERE client_msg_id = $1
             RETURNING delivery_status, msg_id, sent_at`,
            [clientMsgId]
          );
          const row = upd.rows[0];
          if (row) {
            this.emitStatusChange({
              clientMsgId,
              groupId: msg.group_id,
              deliveryStatus: row.delivery_status,
              msgId: row.msg_id,
              sentAt: row.sent_at.toISOString(),
              failCode: null,
            });
          }
        } catch (err) {
          if (err instanceof GatewayHttpError) {
            if (err.code === 'NETWORK_TIMEOUT' || err.status === 504) {
              // Second 504 -> reset unknown_since so we wait 2.1s to check if retry landed, then fail
              await this.pool.query(
                `UPDATE messages SET unknown_since = NOW(), updated_at = NOW()
                 WHERE client_msg_id = $1 AND delivery_status = 'unknown'`,
                [clientMsgId]
              );
              return;
            }
            if (err.code === 'RATE_LIMITED') {
              await this.pool.query(
                `UPDATE messages SET delivery_status = 'queued', dispatch_state = 'pending', updated_at = NOW()
                 WHERE client_msg_id = $1 AND delivery_status = 'unknown'`,
                [clientMsgId]
              );
              await this.accountService.markRateLimited(msg.account_id, Number(err.body.retryAfterSeconds ?? 5));
              return;
            }
            if (err.code === 'ACCOUNT_SUSPENDED') {
              await this.markMessageFailed(clientMsgId, msg.group_id, 'ACCOUNT_SUSPENDED');
              await this.accountService.enterTerminalState(msg.account_id, 'suspended');
              return;
            }
            if (err.code === 'SESSION_EXPIRED') {
              await this.markMessageFailed(clientMsgId, msg.group_id, 'SESSION_EXPIRED');
              await this.accountService.enterTerminalState(msg.account_id, 'session_expired');
              return;
            }
            if (err.code === 'GROUP_WRITE_FORBIDDEN') {
              await this.markMessageFailed(clientMsgId, msg.group_id, 'GROUP_WRITE_FORBIDDEN');
              await this.markGroupUnreachable(msg.group_id);
              return;
            }
            await this.markMessageFailed(clientMsgId, msg.group_id, err.code);
            return;
          }
          await this.markMessageFailed(clientMsgId, msg.group_id, 'NETWORK_TIMEOUT');
        }
      } else {
        // Already retried once and still 404 after 2.1s -> failed (NETWORK_TIMEOUT)
        await this.markMessageFailed(clientMsgId, msg.group_id, 'NETWORK_TIMEOUT');
      }
    } finally {
      this.reconcilingClientIds.delete(clientMsgId);
    }
  }

  /**
   * Handle SSE `message_sent { clientMsgId, msgId, sentAt }` (or resolved from by-client-id).
   */
  public async handleMessageSent(
    clientMsgId: string,
    msgId: string,
    sentAt: string
  ): Promise<void> {
    const events: WsEventFrame[] = [];
    let statusEvt: MessageStatusChangeEvent | null = null;

    await withTransaction(this.pool, async (client) => {
      const msgRes = await client.query<{
        id: string;
        group_id: string;
        delivery_status: DeliveryStatus;
      }>(
        'SELECT id::text, group_id, delivery_status FROM messages WHERE client_msg_id = $1 FOR UPDATE',
        [clientMsgId]
      );
      const msg = msgRes.rows[0];
      if (!msg) return;

      // If an earlier inbound `message` echo created an orphan row with this msgId, merge and delete it
      const orphanRes = await client.query<{
        id: string;
        media_url: string | null;
        local_file_path: string | null;
      }>(
        `SELECT id::text, media_url, local_file_path FROM messages
         WHERE group_id = $1 AND msg_id = $2 AND id <> $3`,
        [msg.group_id, msgId, msg.id]
      );
      let orphanMediaUrl: string | null = null;
      let orphanLocalPath: string | null = null;
      if (orphanRes.rows.length > 0) {
        orphanMediaUrl = orphanRes.rows[0].media_url;
        orphanLocalPath = orphanRes.rows[0].local_file_path;
        await client.query('DELETE FROM messages WHERE id = $1', [orphanRes.rows[0].id]);
      }

      const wasAlreadySent = msg.delivery_status === 'sent';
      await client.query(
        `UPDATE messages
         SET msg_id = $2,
             sent_at = $3,
             delivery_status = 'sent',
             fail_code = NULL,
             dispatch_state = 'done',
             media_url = COALESCE(media_url, $4),
             local_file_path = COALESCE(local_file_path, $5),
             updated_at = NOW()
         WHERE id = $1`,
        [msg.id, msgId, sentAt, orphanMediaUrl, orphanLocalPath]
      );

      if (!wasAlreadySent) {
        events.push(
          await this.wsHub.insertEventInTx(client, 'message', {
            groupId: msg.group_id,
            msgId,
            isOwn: true,
          })
        );
      }

      statusEvt = {
        clientMsgId,
        groupId: msg.group_id,
        deliveryStatus: 'sent',
        msgId,
        sentAt: new Date(sentAt).toISOString(),
        failCode: null,
      };
    });

    this.wsHub.broadcastAll(events);
    if (statusEvt) {
      this.emitStatusChange(statusEvt);
    }
  }

  /**
   * Handle SSE `message_failed { clientMsgId, code }`.
   */
  public async handleMessageFailed(clientMsgId: string, code: string): Promise<void> {
    const res = await this.pool.query<{ group_id: string; account_id: string | null }>(
      'SELECT group_id, account_id FROM messages WHERE client_msg_id = $1',
      [clientMsgId]
    );
    const row = res.rows[0];
    if (!row) return;

    await this.markMessageFailed(clientMsgId, row.group_id, code);
    if (code === 'GROUP_WRITE_FORBIDDEN') {
      await this.markGroupUnreachable(row.group_id);
    } else if (code === 'ACCOUNT_SUSPENDED' && row.account_id) {
      await this.accountService.enterTerminalState(row.account_id, 'suspended');
    }
  }

  /**
   * Handle SSE `message { groupId (gatewayGroupId), msgId, senderPlatformUserId, text, sentAt, mediaUrl? }`.
   */
  public async handleInboundMessage(evt: {
    groupId: string;
    msgId: string;
    senderPlatformUserId: string;
    text: string;
    sentAt: string;
    mediaUrl?: string;
  }): Promise<void> {
    const groupRes = await this.pool.query<{
      id: string;
      gateway_group_id: string;
      status: string;
      agent_enabled: boolean;
    }>(
      'SELECT id, gateway_group_id, status, agent_enabled FROM groups WHERE gateway_group_id = $1',
      [evt.groupId]
    );
    const group = groupRes.rows[0];
    if (!group) return;

    // Determine if sender belongs to one of our service accounts
    const ownAccRes = await this.pool.query<{ id: string }>(
      'SELECT id FROM accounts WHERE platform_user_id = $1',
      [evt.senderPlatformUserId]
    );
    const isOwn = ownAccRes.rows.length > 0;
    const ownAccountId = ownAccRes.rows[0]?.id ?? null;

    const events: WsEventFrame[] = [];
    let insertedNonOwn = false;
    let messageRowIdForMedia: string | null = null;

    await withTransaction(this.pool, async (client) => {
      // 1. Check if (group_id, msg_id) already exists (dedup!)
      const existing = await client.query<{ id: string; media_url: string | null }>(
        'SELECT id::text, media_url FROM messages WHERE group_id = $1 AND msg_id = $2',
        [group.id, evt.msgId]
      );
      if (existing.rows.length > 0) {
        if (evt.mediaUrl && !existing.rows[0].media_url) {
          await client.query('UPDATE messages SET media_url = $2 WHERE id = $1', [
            existing.rows[0].id,
            evt.mediaUrl,
          ]);
          messageRowIdForMedia = existing.rows[0].id;
        }
        return;
      }

      // 2. If own message echo arrived BEFORE message_sent, bind msg_id to matching pending outbound row
      //    without changing delivery_status (so S1: accepted before message_sent, sent after message_sent!)
      if (isOwn) {
        const pendingOwn = await client.query<{ id: string }>(
          `SELECT id::text FROM messages
           WHERE group_id = $1
             AND is_own = TRUE
             AND sender_platform_user_id = $2
             AND text = $3
             AND msg_id IS NULL
             AND delivery_status IN ('queued', 'accepted', 'unknown')
           ORDER BY created_at ASC, id ASC
           LIMIT 1
           FOR UPDATE`,
          [group.id, evt.senderPlatformUserId, evt.text]
        );
        if (pendingOwn.rows.length > 0) {
          await client.query(
            'UPDATE messages SET msg_id = $2, media_url = COALESCE(media_url, $3), updated_at = NOW() WHERE id = $1',
            [pendingOwn.rows[0].id, evt.msgId, evt.mediaUrl ?? null]
          );
          if (evt.mediaUrl) messageRowIdForMedia = pendingOwn.rows[0].id;
          return;
        }

        // Backfilled old message from a service account (e.g. offline account backfill with no local clientMsgId)
        const insOwn = await client.query<{ id: string }>(
          `INSERT INTO messages (
             group_id, msg_id, account_id, sender_platform_user_id,
             is_own, text, sent_at, delivery_status, dispatch_state, media_url
           ) VALUES ($1, $2, $3, $4, TRUE, $5, $6, 'sent', 'done', $7)
           ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
           RETURNING id::text`,
          [group.id, evt.msgId, ownAccountId, evt.senderPlatformUserId, evt.text, evt.sentAt, evt.mediaUrl ?? null]
        );
        if (insOwn.rows.length > 0) {
          if (evt.mediaUrl) messageRowIdForMedia = insOwn.rows[0].id;
          events.push(
            await this.wsHub.insertEventInTx(client, 'message', {
              groupId: group.id,
              msgId: evt.msgId,
              isOwn: true,
            })
          );
        }
        return;
      }

      // 3. External (non-own) message
      const ins = await client.query<{ id: string }>(
        `INSERT INTO messages (
           group_id, msg_id, sender_platform_user_id,
           is_own, text, sent_at, delivery_status, dispatch_state, media_url
         ) VALUES ($1, $2, $3, FALSE, $4, $5, NULL, 'done', $6)
         ON CONFLICT (group_id, msg_id) WHERE msg_id IS NOT NULL DO NOTHING
         RETURNING id::text`,
        [group.id, evt.msgId, evt.senderPlatformUserId, evt.text, evt.sentAt, evt.mediaUrl ?? null]
      );
      if (ins.rows.length > 0) {
        insertedNonOwn = true;
        if (evt.mediaUrl) messageRowIdForMedia = ins.rows[0].id;
        // A5.1: record the agent trigger in the SAME transaction as the message so a crash
        // between the two can never lose (or duplicate) a trigger.
        if (group.status === 'active' && group.agent_enabled) {
          await client.query(
            `INSERT INTO agent_pending_triggers (group_id, msg_id, sender_platform_user_id, text, sent_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (group_id, msg_id) DO NOTHING`,
            [group.id, evt.msgId, evt.senderPlatformUserId, evt.text, evt.sentAt]
          );
        }
        events.push(
          await this.wsHub.insertEventInTx(client, 'message', {
            groupId: group.id,
            msgId: evt.msgId,
            isOwn: false,
          })
        );
      }
    });

    this.wsHub.broadcastAll(events);

    // Download media asynchronously if present (C1)
    if (evt.mediaUrl && messageRowIdForMedia) {
      void this.downloadAndStoreMedia(messageRowIdForMedia, group.id, evt.msgId, evt.mediaUrl);
    }

    // Trigger Agent ONLY on brand-new non-own messages (S2 & S3)
    if (insertedNonOwn) {
      this.emitInboundNonOwn({
        groupId: group.id,
        gatewayGroupId: group.gateway_group_id,
        msgId: evt.msgId,
        senderPlatformUserId: evt.senderPlatformUserId,
        text: evt.text,
        sentAt: new Date(evt.sentAt).toISOString(),
      });
    }
  }

  /**
   * Mark a group unreachable (A2 GROUP_WRITE_FORBIDDEN):
   * - group.status = 'unreachable'
   * - active sequence_runs -> 'stopped'
   * - running agent_runs -> cancel_requested = true (stops after current step with endReason = 'cancelled')
   * - queued outbound messages for this group -> 'failed' (GROUP_UNREACHABLE)
   */
  public async markGroupUnreachable(groupId: string): Promise<void> {
    const events: WsEventFrame[] = [];

    await withTransaction(this.pool, async (client) => {
      await client.query(
        `UPDATE groups SET status = 'unreachable', updated_at = NOW() WHERE id = $1 AND status = 'active'`,
        [groupId]
      );

      // Stop running sequence run
      const stoppedSeq = await client.query<{ id: string; current_step_index: number }>(
        `UPDATE sequence_runs
         SET status = 'stopped', finished_at = NOW(), updated_at = NOW()
         WHERE group_id = $1 AND status = 'running'
         RETURNING id, current_step_index`,
        [groupId]
      );
      for (const sr of stoppedSeq.rows) {
        events.push(
          await this.wsHub.insertEventInTx(client, 'sequence_run', {
            runId: sr.id,
            groupId,
            status: 'stopped',
            currentStepIndex: sr.current_step_index,
          })
        );
      }

      // Signal running agent run to cancel after current step
      await client.query(
        `UPDATE agent_runs
         SET cancel_requested = TRUE, updated_at = NOW()
         WHERE group_id = $1 AND status = 'running'`,
        [groupId]
      );

      // Fail remaining queued messages for this unreachable group
      const failedRows = await client.query<{ client_msg_id: string | null }>(
        `UPDATE messages
         SET delivery_status = 'failed', fail_code = 'GROUP_UNREACHABLE', dispatch_state = 'done', updated_at = NOW()
         WHERE group_id = $1 AND delivery_status = 'queued'
         RETURNING client_msg_id`,
        [groupId]
      );
      for (const r of failedRows.rows) {
        events.push(
          await this.wsHub.insertEventInTx(client, 'message', {
            groupId,
            msgId: null,
            isOwn: true,
            clientMsgId: r.client_msg_id,
            deliveryStatus: 'failed',
          })
        );
      }

      // Pending agent triggers are dropped: agent no longer fires for an unreachable group
      await client.query('DELETE FROM agent_pending_triggers WHERE group_id = $1', [groupId]);
    });

    this.wsHub.broadcastAll(events);
  }

  /**
   * Cursor-paginated message timeline (A4): ordered by sent_at DESC, id DESC.
   */
  public async listMessages(
    groupId: string,
    beforeCursor?: string,
    limitRaw = 50
  ): Promise<{ items: MessageItemDto[]; nextCursor: string | null }> {
    const limit = Math.min(Math.max(1, Math.floor(limitRaw || 50)), 200);
    const decoded = beforeCursor ? decodeCursor(beforeCursor) : null;

    if (beforeCursor && !decoded) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'Invalid pagination cursor');
    }

    const rows = decoded
      ? await this.pool.query<{
          id: string;
          msg_id: string | null;
          client_msg_id: string | null;
          sender_platform_user_id: string;
          is_own: boolean;
          text: string;
          sent_at: Date;
          delivery_status: DeliveryStatus | null;
          fail_code: string | null;
          local_file_path: string | null;
        }>(
          `SELECT id::text, msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at,
                  delivery_status, fail_code, local_file_path
           FROM messages
           WHERE group_id = $1
             AND (sent_at, id) < ($2::timestamptz, $3::bigint)
           ORDER BY sent_at DESC, id DESC
           LIMIT $4`,
          [groupId, decoded.sentAt, decoded.id, limit + 1]
        )
      : await this.pool.query<{
          id: string;
          msg_id: string | null;
          client_msg_id: string | null;
          sender_platform_user_id: string;
          is_own: boolean;
          text: string;
          sent_at: Date;
          delivery_status: DeliveryStatus | null;
          fail_code: string | null;
          local_file_path: string | null;
        }>(
          `SELECT id::text, msg_id, client_msg_id, sender_platform_user_id, is_own, text, sent_at,
                  delivery_status, fail_code, local_file_path
           FROM messages
           WHERE group_id = $1
           ORDER BY sent_at DESC, id DESC
           LIMIT $2`,
          [groupId, limit + 1]
        );

    const hasMore = rows.rows.length > limit;
    const pageRows = hasMore ? rows.rows.slice(0, limit) : rows.rows;
    const last = pageRows[pageRows.length - 1];
    const nextCursor = hasMore && last ? encodeCursor(last.sent_at.toISOString(), last.id) : null;

    const items: MessageItemDto[] = pageRows.map((r) => ({
      msgId: r.msg_id,
      clientMsgId: r.client_msg_id,
      senderPlatformUserId: r.sender_platform_user_id,
      isOwn: r.is_own,
      text: r.text,
      sentAt: toIsoOrNull(r.sent_at)!,
      deliveryStatus: r.is_own ? r.delivery_status : null,
      failCode: r.fail_code,
      localFilePath: r.local_file_path,
    }));

    return { items, nextCursor };
  }

  /**
   * C1: Download mediaUrl to local media/ directory and save local_file_path.
   */
  public async downloadAndStoreMedia(
    messageRowId: string,
    groupId: string,
    msgId: string,
    mediaUrl: string
  ): Promise<string | null> {
    try {
      const { buffer, contentType } = await this.gateway.downloadMedia(mediaUrl);
      const ext = contentType.includes('png')
        ? '.png'
        : contentType.includes('jpeg') || contentType.includes('jpg')
          ? '.jpg'
          : contentType.includes('json')
            ? '.json'
            : contentType.includes('text')
              ? '.txt'
              : '.bin';
      const dir = path.join(this.mediaDir, groupId);
      await fs.mkdir(dir, { recursive: true });
      const safeMsgId = msgId.replace(/[^A-Za-z0-9_-]/g, '_');
      const fullPath = path.join(dir, `${safeMsgId}${ext}`);
      await fs.writeFile(fullPath, buffer);
      const relPath = path.relative(process.cwd(), fullPath);
      await this.pool.query('UPDATE messages SET local_file_path = $2, updated_at = NOW() WHERE id = $1', [
        messageRowId,
        relPath,
      ]);
      return relPath;
    } catch (err) {
      console.warn(`[messageService] failed to download media ${mediaUrl}:`, err);
      return null;
    }
  }

  /**
   * C1: Delete media files older than retentionDays (default 30),
   * skipping groups with currently running agent runs, and clearing local_file_path in DB.
   */
  public async cleanupExpiredMedia(retentionDays = this.mediaRetentionDays): Promise<number> {
    const cutoff = new Date(Date.now() - retentionDays * 24 * 60 * 60 * 1000);
    const res = await this.pool.query<{ id: string; local_file_path: string }>(
      `SELECT m.id::text, m.local_file_path
       FROM messages m
       WHERE m.local_file_path IS NOT NULL
         AND m.sent_at < $1
         AND NOT EXISTS (
           SELECT 1 FROM agent_runs ar
           WHERE ar.group_id = m.group_id AND ar.status = 'running'
         )`,
      [cutoff]
    );

    let cleaned = 0;
    for (const row of res.rows) {
      const fullPath = path.isAbsolute(row.local_file_path)
        ? row.local_file_path
        : path.resolve(process.cwd(), row.local_file_path);

      // Clear DB pointer first inside transaction or together with unlink so no record points to deleted file
      await this.pool.query(
        'UPDATE messages SET local_file_path = NULL, updated_at = NOW() WHERE id = $1',
        [row.id]
      );
      try {
        await fs.unlink(fullPath);
      } catch (err: unknown) {
        if (!(err && typeof err === 'object' && 'code' in err && (err as { code?: string }).code === 'ENOENT')) {
          console.warn(`[messageService] failed to unlink ${fullPath}:`, err);
        }
      }
      cleaned++;
    }
    return cleaned;
  }
}
