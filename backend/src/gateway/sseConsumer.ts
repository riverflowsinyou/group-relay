import fs from 'node:fs/promises';
import path from 'node:path';
import type pg from 'pg';
import type { AccountService } from '../accounts/accountService.js';
import type { MessageService } from '../messages/messageService.js';
import type { WsHub } from '../ws/wsHub.js';

export interface ParsedGatewayEvent {
  eventId: number;
  type:
    | 'message'
    | 'message_sent'
    | 'message_failed'
    | 'member_joined'
    | 'member_left'
    | 'account_status';
  [key: string]: unknown;
}

export type MemberEventListener = (evt: {
  type: 'member_joined' | 'member_left';
  gatewayGroupId: string;
  platformUserId: string;
}) => void;

export class GatewaySseConsumer {
  private abortController: AbortController | null = null;
  private stopped = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private retryFailedTimer: NodeJS.Timeout | null = null;
  private memberListeners = new Set<MemberEventListener>();
  private inMemoryFallbackQueue: ParsedGatewayEvent[] = [];

  // Hook for tests to inject DB failure during SSE event processing (A2 requirement)
  public testInjectDbFailureOnce = false;

  constructor(
    private readonly pool: pg.Pool,
    private readonly gatewayUrl: string,
    private readonly accountService: AccountService,
    private readonly messageService: MessageService,
    private readonly wsHub: WsHub,
    private readonly dataDir: string
  ) {}

  public onMemberEvent(cb: MemberEventListener): () => void {
    this.memberListeners.add(cb);
    return () => this.memberListeners.delete(cb);
  }

  public start(): void {
    if (this.abortController) return;
    this.stopped = false;
    void this.loadPersistedFailedEvents().catch((err) => {
      console.error('[sseConsumer] failed loading persisted failed events:', err);
    });
    void this.connectLoop();
    this.retryFailedTimer = setInterval(() => {
      if (!this.stopped) {
        void this.retryFailedEvents().catch(() => {});
      }
    }, 2000);
  }

  public stop(): void {
    this.stopped = true;
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.retryFailedTimer) {
      clearInterval(this.retryFailedTimer);
      this.retryFailedTimer = null;
    }
  }

  private async getSafeSinceCursor(): Promise<number> {
    try {
      const res = await this.pool.query<{ last_event_id: string }>(
        "SELECT last_event_id::text FROM gateway_cursors WHERE name = 'main'"
      );
      const last = Number(res.rows[0]?.last_event_id ?? 0);
      // Rewind slightly on reconnect to catch any events that arrived out-of-order within the 1s window;
      // duplicates are cleanly filtered by processed_gateway_events.
      return Math.max(0, last - 50);
    } catch {
      return 0;
    }
  }

  private async connectLoop(): Promise<void> {
    let backoffMs = 200;
    while (!this.stopped) {
      try {
        const since = await this.getSafeSinceCursor();
        const url = `${this.gatewayUrl}/events?since=${since}`;
        this.abortController = new AbortController();

        const resp = await fetch(url, {
          headers: { Accept: 'text/event-stream' },
          signal: this.abortController.signal,
        });

        if (!resp.ok || !resp.body) {
          throw new Error(`SSE connect failed with status ${resp.status}`);
        }

        backoffMs = 200; // reset backoff after successful connect
        const reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (!this.stopped) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });

          // Parse SSE frames separated by double newline
          let sepIdx = buffer.indexOf('\n\n');
          while (sepIdx !== -1) {
            const rawFrame = buffer.slice(0, sepIdx);
            buffer = buffer.slice(sepIdx + 2);
            await this.processRawFrame(rawFrame);
            sepIdx = buffer.indexOf('\n\n');
          }
        }
      } catch (err) {
        if (this.stopped) break;
        if (!(err instanceof Error && err.name === 'AbortError')) {
          console.warn(`[sseConsumer] stream disconnected, reconnecting in ${backoffMs}ms:`, err);
        }
      } finally {
        this.abortController = null;
      }

      if (!this.stopped) {
        await new Promise<void>((resolve) => {
          this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            resolve();
          }, backoffMs);
        });
        backoffMs = Math.min(backoffMs * 2, 2000);
      }
    }
  }

  private async processRawFrame(rawFrame: string): Promise<void> {
    const lines = rawFrame.split(/\r?\n/);
    let dataLines: string[] = [];
    for (const line of lines) {
      if (!line || line.startsWith(':')) continue;
      if (line.startsWith('data:')) {
        dataLines.push(line.slice(5).trim());
      }
    }
    if (dataLines.length === 0) return;

    const jsonStr = dataLines.join('\n');
    let evt: ParsedGatewayEvent;
    try {
      evt = JSON.parse(jsonStr) as ParsedGatewayEvent;
    } catch (err) {
      console.warn('[sseConsumer] invalid SSE JSON frame:', err);
      return;
    }

    if (typeof evt.eventId !== 'number' || typeof evt.type !== 'string') return;
    await this.handleEventSafely(evt);
  }

  public async handleEventSafely(evt: ParsedGatewayEvent): Promise<void> {
    try {
      if (this.testInjectDbFailureOnce) {
        this.testInjectDbFailureOnce = false;
        throw new Error('Simulated DB write failure during gateway event processing');
      }

      // Check dedup by eventId
      const existing = await this.pool.query<{ event_id: string }>(
        'SELECT event_id::text FROM processed_gateway_events WHERE event_id = $1',
        [evt.eventId]
      );
      if (existing.rows.length > 0) return;

      await this.dispatchEvent(evt);

      // Record processed eventId and advance cursor monotonically
      await this.pool.query(
        `INSERT INTO processed_gateway_events (event_id, event_type)
         VALUES ($1, $2)
         ON CONFLICT (event_id) DO NOTHING`,
        [evt.eventId, evt.type]
      );
      await this.pool.query(
        `UPDATE gateway_cursors
         SET last_event_id = GREATEST(last_event_id, $1), updated_at = NOW()
         WHERE name = 'main'`,
        [evt.eventId]
      );
    } catch (err) {
      // A2: Never interrupt SSE processing and never lose event content on DB failure; emit inconsistency WS event!
      const errMsg = err instanceof Error ? err.message : String(err);
      console.error(`[sseConsumer] failed to process event ${evt.eventId} (${evt.type}):`, errMsg);

      // 1. Preserve event content locally in memory + disk JSONL so it is NEVER lost
      this.inMemoryFallbackQueue.push(evt);
      try {
        await fs.mkdir(this.dataDir, { recursive: true });
        await fs.appendFile(
          path.join(this.dataDir, 'failed-gateway-events.jsonl'),
          JSON.stringify({ at: new Date().toISOString(), error: errMsg, event: evt }) + '\n',
          'utf8'
        );
      } catch (diskErr) {
        console.error('[sseConsumer] failed writing local DLQ file:', diskErr);
      }

      // 2. Also try storing in failed_gateway_events table if DB is reachable
      try {
        await this.pool.query(
          `INSERT INTO failed_gateway_events (event_id, event_type, payload, error_message)
           VALUES ($1, $2, $3::jsonb, $4)`,
          [evt.eventId, evt.type, JSON.stringify(evt), errMsg]
        );
      } catch {
        // DB itself may be down; disk + in-memory queue keeps it safe
      }

      // 3. Emit inconsistency WS event so operators see it immediately
      await this.wsHub.publish('inconsistency', {
        kind: 'gateway_event_db_failure',
        ref: String(evt.eventId),
        message: `Failed to persist gateway event #${evt.eventId} (${evt.type}): ${errMsg}`,
      });
    }
  }

  /**
   * After a restart, re-queue events whose processing previously failed so their content is never lost:
   * 1) unresolved rows in failed_gateway_events, 2) the local JSONL dead-letter file (written even when DB is down).
   */
  private async loadPersistedFailedEvents(): Promise<void> {
    const seen = new Set(this.inMemoryFallbackQueue.map((e) => e.eventId));
    try {
      const res = await this.pool.query<{ payload: ParsedGatewayEvent }>(
        'SELECT payload FROM failed_gateway_events WHERE resolved = FALSE ORDER BY event_id ASC'
      );
      for (const r of res.rows) {
        if (!seen.has(r.payload.eventId)) {
          seen.add(r.payload.eventId);
          this.inMemoryFallbackQueue.push(r.payload);
        }
      }
    } catch {
      // DB unavailable: fall back to disk file below
    }
    try {
      const raw = await fs.readFile(path.join(this.dataDir, 'failed-gateway-events.jsonl'), 'utf8');
      for (const line of raw.split('\n')) {
        if (!line.trim()) continue;
        try {
          const rec = JSON.parse(line) as { event?: ParsedGatewayEvent };
          if (rec.event && typeof rec.event.eventId === 'number' && !seen.has(rec.event.eventId)) {
            seen.add(rec.event.eventId);
            this.inMemoryFallbackQueue.push(rec.event);
          }
        } catch {
          // skip malformed line
        }
      }
    } catch {
      // no local DLQ file
    }
  }

  private async retryFailedEvents(): Promise<void> {
    if (this.inMemoryFallbackQueue.length === 0) return;
    const pending = this.inMemoryFallbackQueue.splice(0, this.inMemoryFallbackQueue.length);
    for (const evt of pending) {
      try {
        const existing = await this.pool.query(
          'SELECT event_id FROM processed_gateway_events WHERE event_id = $1',
          [evt.eventId]
        );
        if (existing.rows.length > 0) {
          await this.pool.query(
            'UPDATE failed_gateway_events SET resolved = TRUE WHERE event_id = $1',
            [evt.eventId]
          );
          continue;
        }
        await this.dispatchEvent(evt);
        await this.pool.query(
          `INSERT INTO processed_gateway_events (event_id, event_type)
           VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [evt.eventId, evt.type]
        );
        await this.pool.query(
          `UPDATE failed_gateway_events SET resolved = TRUE WHERE event_id = $1`,
          [evt.eventId]
        );
      } catch {
        // Still failing -> keep in queue
        this.inMemoryFallbackQueue.push(evt);
      }
    }
  }

  private async dispatchEvent(evt: ParsedGatewayEvent): Promise<void> {
    switch (evt.type) {
      case 'message':
        await this.messageService.handleInboundMessage({
          groupId: String(evt.groupId),
          msgId: String(evt.msgId),
          senderPlatformUserId: String(evt.senderPlatformUserId),
          text: String(evt.text ?? ''),
          sentAt: String(evt.sentAt || new Date().toISOString()),
          mediaUrl: typeof evt.mediaUrl === 'string' ? evt.mediaUrl : undefined,
        });
        break;

      case 'message_sent':
        await this.messageService.handleMessageSent(
          String(evt.clientMsgId),
          String(evt.msgId),
          String(evt.sentAt || new Date().toISOString())
        );
        break;

      case 'message_failed':
        await this.messageService.handleMessageFailed(String(evt.clientMsgId), String(evt.code));
        break;

      case 'account_status': {
        const status = evt.status;
        if (status === 'suspended' || status === 'session_expired') {
          await this.accountService.enterTerminalState(String(evt.accountId), status);
        }
        break;
      }

      case 'member_joined': {
        const gatewayGroupId = String(evt.groupId);
        const platformUserId = String(evt.platformUserId);
        await this.handleMemberJoined(gatewayGroupId, platformUserId);
        for (const cb of this.memberListeners) {
          try {
            cb({ type: 'member_joined', gatewayGroupId, platformUserId });
          } catch {
            // ignore
          }
        }
        break;
      }

      case 'member_left': {
        const gatewayGroupId = String(evt.groupId);
        const platformUserId = String(evt.platformUserId);
        await this.handleMemberLeft(gatewayGroupId, platformUserId);
        for (const cb of this.memberListeners) {
          try {
            cb({ type: 'member_left', gatewayGroupId, platformUserId });
          } catch {
            // ignore
          }
        }
        break;
      }
    }
  }

  private async handleMemberJoined(gatewayGroupId: string, platformUserId: string): Promise<void> {
    const groupRes = await this.pool.query<{ id: string }>(
      'SELECT id FROM groups WHERE gateway_group_id = $1',
      [gatewayGroupId]
    );
    const group = groupRes.rows[0];
    if (!group) return;

    const accRes = await this.pool.query<{ id: string }>(
      'SELECT id FROM accounts WHERE platform_user_id = $1',
      [platformUserId]
    );
    const acc = accRes.rows[0];
    if (!acc) return; // External user, not a managed service account

    await this.pool.query(
      `INSERT INTO group_members (group_id, account_id, platform_user_id, role)
       VALUES ($1, $2, $3, 'member')
       ON CONFLICT (group_id, account_id) DO NOTHING`,
      [group.id, acc.id, platformUserId]
    );
  }

  private async handleMemberLeft(gatewayGroupId: string, platformUserId: string): Promise<void> {
    const groupRes = await this.pool.query<{ id: string }>(
      'SELECT id FROM groups WHERE gateway_group_id = $1',
      [gatewayGroupId]
    );
    const group = groupRes.rows[0];
    if (!group) return;

    await this.pool.query(
      'DELETE FROM group_members WHERE group_id = $1 AND platform_user_id = $2',
      [group.id, platformUserId]
    );
  }
}
