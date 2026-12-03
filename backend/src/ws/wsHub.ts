import type pg from 'pg';
import type http from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import type { WsEventFrame } from '@group-relay/shared';
import type { AuthService } from '../auth/authService.js';

export type WsEventType = WsEventFrame['type'];

interface AuthenticatedSocket {
  ws: WebSocket;
  lastSentSeq: number;
  authenticated: boolean;
}

export class WsHub {
  private wss: WebSocketServer | null = null;
  private clients = new Set<AuthenticatedSocket>();

  constructor(
    private readonly pool: pg.Pool,
    private readonly authService: AuthService
  ) {}

  public attach(server: http.Server): void {
    this.wss = new WebSocketServer({ server, path: '/ws' });
    this.wss.on('connection', (ws) => {
      const client: AuthenticatedSocket = {
        ws,
        lastSentSeq: 0,
        authenticated: false,
      };
      this.clients.add(client);

      const authTimer = setTimeout(() => {
        if (!client.authenticated && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'auth', success: false, error: 'UNAUTHORIZED' }));
          ws.close(4001, 'Auth timeout');
        }
      }, 10000);

      ws.on('message', async (data) => {
        try {
          const msg = JSON.parse(data.toString()) as {
            type?: string;
            accessToken?: string;
            sinceSeq?: number;
          };
          if (msg.type !== 'auth' || typeof msg.accessToken !== 'string') {
            return;
          }
          await this.authService.verifyAccessToken(msg.accessToken);
          clearTimeout(authTimer);
          client.authenticated = true;
          ws.send(JSON.stringify({ type: 'auth', success: true }));

          if (typeof msg.sinceSeq === 'number' && Number.isFinite(msg.sinceSeq) && msg.sinceSeq >= 0) {
            client.lastSentSeq = msg.sinceSeq;
            const missed = await this.pool.query<{ seq: string; type: WsEventType; payload: unknown }>(
              'SELECT seq::text, type, payload FROM ws_events WHERE seq > $1 ORDER BY seq ASC LIMIT 2000',
              [msg.sinceSeq]
            );
            for (const row of missed.rows) {
              const seq = Number(row.seq);
              if (seq > client.lastSentSeq && ws.readyState === WebSocket.OPEN) {
                client.lastSentSeq = seq;
                ws.send(JSON.stringify({ seq, type: row.type, payload: row.payload }));
              }
            }
          }
        } catch {
          clearTimeout(authTimer);
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'auth', success: false, error: 'UNAUTHORIZED' }));
            ws.close(4001, 'Unauthorized');
          }
        }
      });

      ws.on('close', () => {
        clearTimeout(authTimer);
        this.clients.delete(client);
      });
    });
  }

  /**
   * Insert WS event inside an existing DB transaction so callers only broadcast AFTER commit.
   */
  public async insertEventInTx(
    client: pg.PoolClient,
    type: WsEventType,
    payload: Record<string, unknown>
  ): Promise<WsEventFrame<Record<string, unknown>>> {
    const res = await client.query<{ seq: string }>(
      'INSERT INTO ws_events (type, payload) VALUES ($1, $2::jsonb) RETURNING seq::text',
      [type, JSON.stringify(payload)]
    );
    const seq = Number(res.rows[0].seq);
    return { seq, type, payload };
  }

  /**
   * Persist and immediately broadcast a WS event.
   */
  public async publish(
    type: WsEventType,
    payload: Record<string, unknown>
  ): Promise<WsEventFrame<Record<string, unknown>>> {
    try {
      const res = await this.pool.query<{ seq: string }>(
        'INSERT INTO ws_events (type, payload) VALUES ($1, $2::jsonb) RETURNING seq::text',
        [type, JSON.stringify(payload)]
      );
      const seq = Number(res.rows[0].seq);
      const frame: WsEventFrame<Record<string, unknown>> = { seq, type, payload };
      this.broadcast(frame);
      return frame;
    } catch (err) {
      // DB itself is failing: push a transient frame (seq = null) that does NOT advance
      // any client's seq cursor, so later replay via sinceSeq is unaffected.
      const raw = JSON.stringify({ seq: null, transient: true, type, payload });
      for (const client of this.clients) {
        if (client.authenticated && client.ws.readyState === WebSocket.OPEN) {
          client.ws.send(raw);
        }
      }
      console.error('[wsHub] DB insert failed, broadcasted transient frame:', err);
      return { seq: -1, type, payload };
    }
  }

  public broadcast(frame: WsEventFrame<unknown>): void {
    const raw = JSON.stringify(frame);
    for (const client of this.clients) {
      if (!client.authenticated || client.ws.readyState !== WebSocket.OPEN) continue;
      if (frame.seq <= client.lastSentSeq) continue;
      client.lastSentSeq = frame.seq;
      client.ws.send(raw);
    }
  }

  public broadcastAll(frames: Array<WsEventFrame<unknown>>): void {
    for (const f of frames) {
      this.broadcast(f);
    }
  }

  public close(): Promise<void> {
    return new Promise((resolve) => {
      if (!this.wss) return resolve();
      for (const c of this.clients) {
        c.ws.close();
      }
      this.clients.clear();
      this.wss.close(() => resolve());
    });
  }
}
