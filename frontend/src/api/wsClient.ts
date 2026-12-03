import type { WsEventFrame } from '@group-relay/shared';
import { getAccessToken, refreshAccessToken } from './client';

export type WsConnectionState = 'disconnected' | 'connecting' | 'connected';
type WsEventHandler = (frame: WsEventFrame<Record<string, unknown>>) => void;
type WsStateHandler = (state: WsConnectionState) => void;

const LAST_SEQ_KEY = 'group_relay_last_ws_seq';

export class RealtimeWsClient {
  private ws: WebSocket | null = null;
  private running = false;
  private reconnectTimer: number | null = null;
  private backoffMs = 400;
  private lastSeq = 0;
  private seenSeqs = new Set<number>();
  private state: WsConnectionState = 'disconnected';
  private listeners = new Set<WsEventHandler>();
  private stateListeners = new Set<WsStateHandler>();

  constructor() {
    const saved = sessionStorage.getItem(LAST_SEQ_KEY);
    if (saved && Number.isFinite(Number(saved))) {
      this.lastSeq = Number(saved);
    }
  }

  public getState(): WsConnectionState {
    return this.state;
  }

  private setState(next: WsConnectionState): void {
    this.state = next;
    for (const cb of this.stateListeners) cb(next);
  }

  public subscribe(cb: WsEventHandler): () => void {
    this.listeners.add(cb);
    return () => this.listeners.delete(cb);
  }

  public subscribeState(cb: WsStateHandler): () => void {
    this.stateListeners.add(cb);
    cb(this.state);
    return () => this.stateListeners.delete(cb);
  }

  public start(): void {
    if (this.running) return;
    this.running = true;
    this.connect();
  }

  public stop(): void {
    this.running = false;
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
    this.setState('disconnected');
  }

  private connect(): void {
    if (!this.running) return;
    const token = getAccessToken();
    if (!token) return;

    this.setState('connecting');
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${proto}//${window.location.host}/ws`;
    const ws = new WebSocket(wsUrl);
    this.ws = ws;

    ws.onopen = () => {
      const authMsg: Record<string, unknown> = {
        type: 'auth',
        accessToken: getAccessToken() || token,
      };
      if (this.lastSeq > 0) {
        authMsg.sinceSeq = this.lastSeq;
      }
      ws.send(JSON.stringify(authMsg));
    };

    ws.onmessage = async (event) => {
      try {
        const data = JSON.parse(String(event.data)) as Record<string, unknown>;
        if (data.type === 'auth') {
          if (data.success) {
            this.backoffMs = 400;
            this.setState('connected');
          } else {
            // Try refreshing token before next reconnect
            await refreshAccessToken();
            ws.close();
          }
          return;
        }

        if (data.transient === true && typeof data.type === 'string') {
          // Transient frame (server DB unavailable): deliver but never track seq
          const frame = { ...data, seq: -Date.now() } as unknown as WsEventFrame<Record<string, unknown>>;
          for (const cb of this.listeners) cb(frame);
          return;
        }

        if (typeof data.seq === 'number' && typeof data.type === 'string') {
          if (this.seenSeqs.has(data.seq)) return;
          this.seenSeqs.add(data.seq);
          if (this.seenSeqs.size > 5000) {
            // Prune oldest entries
            const arr = Array.from(this.seenSeqs).sort((a, b) => a - b);
            this.seenSeqs = new Set(arr.slice(-2500));
          }
          if (data.seq > this.lastSeq) {
            this.lastSeq = data.seq;
            sessionStorage.setItem(LAST_SEQ_KEY, String(this.lastSeq));
          }

          const frame = data as unknown as WsEventFrame<Record<string, unknown>>;
          for (const cb of this.listeners) {
            cb(frame);
          }
        }
      } catch {
        // Ignore malformed frame
      }
    };

    ws.onclose = () => {
      this.ws = null;
      this.setState('disconnected');
      if (this.running) {
        const delay = this.backoffMs;
        this.backoffMs = Math.min(this.backoffMs * 1.5, 2000);
        this.reconnectTimer = window.setTimeout(() => {
          this.reconnectTimer = null;
          this.connect();
        }, delay);
      }
    };

    ws.onerror = () => {
      // onclose will schedule reconnect
    };
  }
}

export const wsClient = new RealtimeWsClient();
