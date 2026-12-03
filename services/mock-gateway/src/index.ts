import http, { IncomingMessage, ServerResponse } from 'node:http';
import crypto from 'node:crypto';
import { URL } from 'node:url';

export interface GatewayEvent {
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

interface AccountState {
  accountId: string;
  platformUserId: string;
  online: boolean;
  terminal: 'suspended' | 'session_expired' | null;
  rateLimitedUntil: number;
  rateLimitSeconds: number;
}

interface InviteState {
  inviteLink: string;
  groupId: string;
  readyAt: number;
  readyAfterMs: number;
  expired: boolean;
}

interface GroupMessageRecord {
  msgId: string;
  clientMsgId?: string;
  senderPlatformUserId: string;
  text: string;
  sentAt: string;
  mediaUrl?: string;
}

interface GroupState {
  groupId: string;
  creatorAccountId: string;
  creatorPlatformUserId: string;
  ownerLeft: boolean;
  writeForbidden: boolean;
  members: Set<string>; // platformUserIds
  admins: Set<string>; // platformUserIds (promoted)
  messages: GroupMessageRecord[];
  byClientId: Map<string, GroupMessageRecord[]>;
}

export interface TraceEntry {
  id: number;
  timestamp: string;
  tsMs: number;
  service: 'mock-gateway';
  kind: 'http' | 'sse';
  method?: string;
  path?: string;
  status?: number;
  durationMs?: number;
  requestBody?: unknown;
  responseBody?: unknown;
  eventType?: string;
  eventData?: unknown;
}

export interface FaultConfig {
  global503: boolean;
  byClientId503: boolean;
  duplicateEvents: boolean;
  outOfOrderEvents: boolean;
  sendDelayMs: [number, number]; // [min, max] for 202 response
  messageSentDelayMs: [number, number]; // [min, max] for message_sent SSE
  joinEventDelayMs: [number, number];
  kickDelayMs: [number, number];
  inviteReadyAfterMs: number;
  nextInviteExpired: boolean;
  nextSendFaults: Array<{
    accountId?: string;
    groupId?: string;
    type:
      | 'RATE_LIMITED'
      | 'ACCOUNT_SUSPENDED'
      | 'SESSION_EXPIRED'
      | 'GROUP_WRITE_FORBIDDEN'
      | 'SENDER_NOT_IN_GROUP'
      | 'ACCOUNT_OFFLINE'
      | 'NETWORK_TIMEOUT_DELIVERED'
      | 'NETWORK_TIMEOUT_LOST'
      | 'ASYNC_FAILED_GROUP_FORBIDDEN'
      | 'ASYNC_FAILED_ACCOUNT_SUSPENDED'
      | '503';
    retryAfterSeconds?: number;
    deliverAfterMs?: number;
  }>;
  nextJoinFaults: Array<{
    accountId?: string;
    type: 'INVITE_NOT_READY' | 'INVITE_EXPIRED' | 'NEVER_JOIN';
    readyAfterMs?: number;
  }>;
  nextPromoteFaults: Array<{
    type: 'NOT_MEMBER_YET';
  }>;
  nextLeaveFaults: Array<{
    accountId?: string;
    type: '500';
  }>;
  nextKickFaults: Array<{
    type: 'NETWORK_TIMEOUT_KICKED' | 'NETWORK_TIMEOUT_NOT_KICKED' | 'OWNER_LEFT' | 'NO_PERMISSION';
  }>;
}

function defaultFaults(): FaultConfig {
  return {
    global503: false,
    byClientId503: false,
    duplicateEvents: false,
    outOfOrderEvents: false,
    sendDelayMs: [10, 40],
    messageSentDelayMs: [50, 150],
    joinEventDelayMs: [80, 180],
    kickDelayMs: [50, 150],
    inviteReadyAfterMs: 0,
    nextInviteExpired: false,
    nextSendFaults: [],
    nextJoinFaults: [],
    nextPromoteFaults: [],
    nextLeaveFaults: [],
    nextKickFaults: [],
  };
}

function randRange([min, max]: [number, number]): number {
  if (max <= min) return min;
  return Math.floor(min + Math.random() * (max - min));
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

export class MockGatewayServer {
  private accounts = new Map<string, AccountState>();
  private platformUserToAccount = new Map<string, string>();
  private groups = new Map<string, GroupState>();
  private invites = new Map<string, InviteState>();
  private mediaStore = new Map<string, { contentType: string; data: Buffer; expired: boolean }>();
  private events: GatewayEvent[] = [];
  private nextEventId = 1;
  private sseClients = new Set<ServerResponse>();
  private faults: FaultConfig = defaultFaults();
  private traces: TraceEntry[] = [];
  private nextTraceId = 1;
  private server: http.Server;

  // Metrics for tests to inspect gateway behavior
  public stats = {
    sendCalls: [] as Array<{ accountId: string; groupId: string; clientMsgId: string; text: string; at: number }>,
    promoteCalls: 0,
    kickCalls: 0,
  };

  constructor() {
    this.server = http.createServer((req, res) => {
      void this.handleRequest(req, res).catch((err) => {
        console.error('[mock-gateway] unhandled error:', err);
        if (!res.headersSent) {
          sendJson(res, 500, { code: 'INTERNAL_ERROR', message: String(err) });
        }
      });
    });
  }

  public reset(): void {
    this.accounts.clear();
    this.platformUserToAccount.clear();
    this.groups.clear();
    this.invites.clear();
    this.mediaStore.clear();
    this.events = [];
    this.nextEventId = 1;
    this.faults = defaultFaults();
    this.traces = [];
    this.nextTraceId = 1;
    this.stats = { sendCalls: [], promoteCalls: 0, kickCalls: 0 };
  }

  private pushTrace(entry: Omit<TraceEntry, 'id'>): void {
    this.traces.push({ id: this.nextTraceId++, ...entry });
    if (this.traces.length > 600) {
      this.traces.splice(0, this.traces.length - 600);
    }
  }

  private getOrCreateAccount(accountId: string): AccountState {
    let acc = this.accounts.get(accountId);
    if (!acc) {
      const platformUserId = `pu_${accountId}`;
      acc = {
        accountId,
        platformUserId,
        online: false,
        terminal: null,
        rateLimitedUntil: 0,
        rateLimitSeconds: 0,
      };
      this.accounts.set(accountId, acc);
      this.platformUserToAccount.set(platformUserId, accountId);
    }
    return acc;
  }

  private emitEvent(type: GatewayEvent['type'], payload: Record<string, unknown>): GatewayEvent {
    const eventId = this.nextEventId++;
    const evt: GatewayEvent = { eventId, type, ...payload };
    this.events.push(evt);
    const now = Date.now();
    this.pushTrace({
      timestamp: new Date(now).toISOString(),
      tsMs: now,
      service: 'mock-gateway',
      kind: 'sse',
      eventType: type,
      eventData: evt,
    });
    this.broadcastSse(evt);
    return evt;
  }

  private writeSseFrame(res: ServerResponse, evt: GatewayEvent): void {
    if (res.writableEnded || res.destroyed) return;
    res.write(`id: ${evt.eventId}\nevent: ${evt.type}\ndata: ${JSON.stringify(evt)}\n\n`);
  }

  private broadcastSse(evt: GatewayEvent): void {
    const deliver = (targetEvt: GatewayEvent) => {
      for (const client of this.sseClients) {
        this.writeSseFrame(client, targetEvt);
        if (this.faults.duplicateEvents) {
          setTimeout(() => this.writeSseFrame(client, targetEvt), 15);
        }
      }
    };

    if (this.faults.outOfOrderEvents) {
      const delay = evt.eventId % 2 === 1 ? 120 : 10;
      setTimeout(() => deliver(evt), delay);
    } else {
      deliver(evt);
    }
  }

  private checkAccountOperational(
    acc: AccountState,
    res: ServerResponse,
    opts?: { allowOffline?: boolean }
  ): boolean {
    if (acc.terminal === 'suspended') {
      sendJson(res, 403, { code: 'ACCOUNT_SUSPENDED', message: 'Account suspended' });
      return false;
    }
    if (acc.terminal === 'session_expired') {
      sendJson(res, 401, { code: 'SESSION_EXPIRED', message: 'Session expired' });
      return false;
    }
    if (!opts?.allowOffline && !acc.online) {
      sendJson(res, 409, { code: 'ACCOUNT_OFFLINE', message: 'Account offline' });
      return false;
    }
    return true;
  }

  private forceAccountTerminal(accountId: string, status: 'suspended' | 'session_expired', pushEvent = true): void {
    const acc = this.getOrCreateAccount(accountId);
    acc.terminal = status;
    acc.online = false;
    if (pushEvent) {
      this.emitEvent('account_status', { accountId, status });
    }
    for (const group of this.groups.values()) {
      if (group.members.has(acc.platformUserId)) {
        group.members.delete(acc.platformUserId);
        group.admins.delete(acc.platformUserId);
        if (group.creatorPlatformUserId === acc.platformUserId) {
          group.ownerLeft = true;
        }
        this.emitEvent('member_left', {
          groupId: group.groupId,
          platformUserId: acc.platformUserId,
        });
      }
    }
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url || '/', 'http://localhost');
    const path = url.pathname;
    const method = req.method || 'GET';

    // Admin endpoints are never blocked by global503
    if (path.startsWith('/admin/')) {
      return this.handleAdmin(method, path, req, res);
    }

    if (path === '/health' && method === 'GET') {
      return sendJson(res, 200, { ok: true, service: 'mock-gateway' });
    }

    // Attach lightweight HTTP trace recorder for all gateway API requests (excluding SSE stream)
    const shouldTrace = path !== '/events';
    const traceStart = Date.now();
    let capturedReqBody: unknown = undefined;
    let capturedStatus = 200;
    const origWriteHead = res.writeHead.bind(res);
    const origEnd = res.end.bind(res);
    if (shouldTrace) {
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
            respBody = text.slice(0, 500);
          }
        }
        this.pushTrace({
          timestamp: new Date(traceStart).toISOString(),
          tsMs: traceStart,
          service: 'mock-gateway',
          kind: 'http',
          method,
          path: url.pathname + url.search,
          status: capturedStatus,
          durationMs: Date.now() - traceStart,
          requestBody: capturedReqBody,
          responseBody: respBody,
        });
        return (origEnd as any)(chunk, ...args);
      }) as typeof res.end;
    }

    const readTrackedBody = async () => {
      const b = await readJsonBody(req);
      capturedReqBody = b;
      return b;
    };

    if (this.faults.global503 && path !== '/events') {
      return sendJson(res, 503, { code: 'SERVICE_UNAVAILABLE', message: 'Gateway temporarily unavailable' });
    }

    // SSE event stream: GET /events?since=<eventId>
    if (method === 'GET' && path === '/events') {
      const sinceParam = url.searchParams.get('since');
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      res.write(': connected\n\n');

      if (sinceParam !== null) {
        const since = Number(sinceParam);
        if (Number.isFinite(since)) {
          for (const evt of this.events) {
            if (evt.eventId > since) {
              this.writeSseFrame(res, evt);
              if (this.faults.duplicateEvents) {
                this.writeSseFrame(res, evt);
              }
            }
          }
        }
      }

      this.sseClients.add(res);
      const keepAlive = setInterval(() => {
        if (!res.writableEnded && !res.destroyed) {
          res.write(': ping\n\n');
        }
      }, 15000);

      req.on('close', () => {
        clearInterval(keepAlive);
        this.sseClients.delete(res);
      });
      return;
    }

    // GET /media/:id
    const mediaMatch = path.match(/^\/media\/([^/]+)$/);
    if (method === 'GET' && mediaMatch) {
      const media = this.mediaStore.get(mediaMatch[1]);
      if (!media || media.expired) {
        return sendJson(res, 404, { code: 'NOT_FOUND', message: 'Media not found or expired' });
      }
      res.writeHead(200, {
        'Content-Type': media.contentType,
        'Content-Length': media.data.length,
      });
      res.end(media.data);
      return;
    }

    // POST /accounts/:accountId/connect
    const connectMatch = path.match(/^\/accounts\/([^/]+)\/connect$/);
    if (method === 'POST' && connectMatch) {
      const accountId = decodeURIComponent(connectMatch[1]);
      const acc = this.getOrCreateAccount(accountId);
      if (!this.checkAccountOperational(acc, res, { allowOffline: true })) return;
      acc.online = true;
      return sendJson(res, 200, { platformUserId: acc.platformUserId });
    }

    // POST /accounts/:accountId/disconnect
    const disconnectMatch = path.match(/^\/accounts\/([^/]+)\/disconnect$/);
    if (method === 'POST' && disconnectMatch) {
      const accountId = decodeURIComponent(disconnectMatch[1]);
      const acc = this.getOrCreateAccount(accountId);
      if (!this.checkAccountOperational(acc, res, { allowOffline: true })) return;
      acc.online = false;
      return sendJson(res, 200, { disconnected: true });
    }

    // POST /groups
    if (method === 'POST' && path === '/groups') {
      const body = await readTrackedBody();
      const creatorAccountId = String(body.creatorAccountId || '');
      const acc = this.getOrCreateAccount(creatorAccountId);
      if (!this.checkAccountOperational(acc, res)) return;

      const groupId = `gw_grp_${crypto.randomBytes(6).toString('hex')}`;
      const group: GroupState = {
        groupId,
        creatorAccountId,
        creatorPlatformUserId: acc.platformUserId,
        ownerLeft: false,
        writeForbidden: false,
        members: new Set([acc.platformUserId]),
        admins: new Set(),
        messages: [],
        byClientId: new Map(),
      };
      this.groups.set(groupId, group);
      return sendJson(res, 200, { groupId });
    }

    // POST /groups/:groupId/invite
    const inviteMatch = path.match(/^\/groups\/([^/]+)\/invite$/);
    if (method === 'POST' && inviteMatch) {
      const groupId = decodeURIComponent(inviteMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const inviteLink = `inv_${crypto.randomBytes(8).toString('hex')}`;
      const readyAfterMs = this.faults.inviteReadyAfterMs;
      const expired = this.faults.nextInviteExpired;
      this.faults.nextInviteExpired = false;

      this.invites.set(inviteLink, {
        inviteLink,
        groupId,
        readyAt: Date.now() + readyAfterMs,
        readyAfterMs,
        expired,
      });
      return sendJson(res, 200, { inviteLink, readyAfterMs });
    }

    // POST /groups/:groupId/join
    const joinMatch = path.match(/^\/groups\/([^/]+)\/join$/);
    if (method === 'POST' && joinMatch) {
      const groupId = decodeURIComponent(joinMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const body = await readTrackedBody();
      const accountId = String(body.accountId || '');
      const inviteLink = String(body.inviteLink || '');
      const acc = this.getOrCreateAccount(accountId);
      if (!this.checkAccountOperational(acc, res)) return;

      // Check injected join faults
      const faultIdx = this.faults.nextJoinFaults.findIndex(
        (f) => !f.accountId || f.accountId === accountId
      );
      let injectedFault = faultIdx >= 0 ? this.faults.nextJoinFaults.splice(faultIdx, 1)[0] : null;
      if (injectedFault?.type === 'INVITE_NOT_READY') {
        return sendJson(res, 409, {
          code: 'INVITE_NOT_READY',
          message: 'Invite link not ready yet',
          readyAfterMs: injectedFault.readyAfterMs ?? 200,
        });
      }
      if (injectedFault?.type === 'INVITE_EXPIRED') {
        return sendJson(res, 410, { code: 'INVITE_EXPIRED', message: 'Invite link expired' });
      }

      const invite = this.invites.get(inviteLink);
      if (!invite || invite.groupId !== groupId || invite.expired) {
        return sendJson(res, 410, { code: 'INVITE_EXPIRED', message: 'Invite link expired' });
      }
      if (Date.now() < invite.readyAt) {
        return sendJson(res, 409, {
          code: 'INVITE_NOT_READY',
          message: 'Invite link not ready yet',
          readyAfterMs: Math.max(50, invite.readyAt - Date.now()),
        });
      }
      if (group.members.has(acc.platformUserId)) {
        return sendJson(res, 409, { code: 'ALREADY_MEMBER', message: 'Already in group' });
      }

      sendJson(res, 202, { accepted: true });

      if (injectedFault?.type === 'NEVER_JOIN') {
        return; // Simulate join never completing
      }

      const delay = randRange(this.faults.joinEventDelayMs);
      setTimeout(() => {
        if (acc.terminal || !acc.online) return;
        group.members.add(acc.platformUserId);
        this.emitEvent('member_joined', {
          groupId: group.groupId,
          platformUserId: acc.platformUserId,
        });
      }, delay);
      return;
    }

    // POST /groups/:groupId/promote
    const promoteMatch = path.match(/^\/groups\/([^/]+)\/promote$/);
    if (method === 'POST' && promoteMatch) {
      this.stats.promoteCalls++;
      const groupId = decodeURIComponent(promoteMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const body = await readTrackedBody();
      const byAccountId = String(body.byAccountId || '');
      const accountId = String(body.accountId || '');
      const byAcc = this.getOrCreateAccount(byAccountId);
      if (!this.checkAccountOperational(byAcc, res)) return;
      const targetAcc = this.getOrCreateAccount(accountId);

      if (byAcc.platformUserId !== group.creatorPlatformUserId || group.ownerLeft) {
        return sendJson(res, 403, { code: 'NO_PERMISSION', message: 'Only creator can promote' });
      }

      if (this.faults.nextPromoteFaults.length > 0) {
        this.faults.nextPromoteFaults.shift();
        return sendJson(res, 409, { code: 'NOT_MEMBER_YET', message: 'Target is not a member yet' });
      }

      if (!group.members.has(targetAcc.platformUserId)) {
        return sendJson(res, 409, { code: 'NOT_MEMBER_YET', message: 'Target is not a member yet' });
      }
      group.admins.add(targetAcc.platformUserId);
      return sendJson(res, 200, {});
    }

    // POST /groups/:groupId/kick
    const kickMatch = path.match(/^\/groups\/([^/]+)\/kick$/);
    if (method === 'POST' && kickMatch) {
      this.stats.kickCalls++;
      const groupId = decodeURIComponent(kickMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const body = await readTrackedBody();
      const byAccountId = String(body.byAccountId || '');
      const targetPlatformUserId = String(body.targetPlatformUserId || '');
      const byAcc = this.getOrCreateAccount(byAccountId);
      if (!this.checkAccountOperational(byAcc, res)) return;

      if (group.ownerLeft) {
        return sendJson(res, 409, { code: 'OWNER_LEFT', message: 'Group owner has left' });
      }
      const isAuthorized =
        byAcc.platformUserId === group.creatorPlatformUserId ||
        group.admins.has(byAcc.platformUserId);
      if (!isAuthorized) {
        return sendJson(res, 403, { code: 'NO_PERMISSION', message: 'No permission to kick' });
      }

      const kickFault = this.faults.nextKickFaults.shift();
      if (kickFault) {
        if (kickFault.type === 'OWNER_LEFT') {
          return sendJson(res, 409, { code: 'OWNER_LEFT', message: 'Group owner has left (injected)' });
        }
        if (kickFault.type === 'NO_PERMISSION') {
          return sendJson(res, 403, { code: 'NO_PERMISSION', message: 'No permission to kick (injected)' });
        }
        if (kickFault.type === 'NETWORK_TIMEOUT_KICKED') {
          setTimeout(() => {
            group.members.delete(targetPlatformUserId);
            group.admins.delete(targetPlatformUserId);
            this.emitEvent('member_left', { groupId: group.groupId, platformUserId: targetPlatformUserId });
          }, 400);
        }
        return sendJson(res, 504, { code: 'NETWORK_TIMEOUT', message: 'Kick timed out' });
      }

      await sleep(randRange(this.faults.kickDelayMs));
      group.members.delete(targetPlatformUserId);
      group.admins.delete(targetPlatformUserId);
      sendJson(res, 200, { kicked: true });
      setTimeout(() => {
        this.emitEvent('member_left', { groupId: group.groupId, platformUserId: targetPlatformUserId });
      }, 30);
      return;
    }

    // POST /groups/:groupId/leave
    const leaveMatch = path.match(/^\/groups\/([^/]+)\/leave$/);
    if (method === 'POST' && leaveMatch) {
      const groupId = decodeURIComponent(leaveMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const body = await readTrackedBody();
      const accountId = String(body.accountId || '');
      const acc = this.getOrCreateAccount(accountId);
      if (!this.checkAccountOperational(acc, res)) return;

      const leaveFaultIdx = this.faults.nextLeaveFaults.findIndex(
        (f) => !f.accountId || f.accountId === accountId
      );
      if (leaveFaultIdx >= 0) {
        this.faults.nextLeaveFaults.splice(leaveFaultIdx, 1);
        return sendJson(res, 500, { code: 'LEAVE_FAILED', message: 'Failed to leave group' });
      }

      group.members.delete(acc.platformUserId);
      group.admins.delete(acc.platformUserId);
      if (acc.platformUserId === group.creatorPlatformUserId) {
        group.ownerLeft = true;
      }
      sendJson(res, 200, { left: true });
      setTimeout(() => {
        this.emitEvent('member_left', { groupId: group.groupId, platformUserId: acc.platformUserId });
      }, 30);
      return;
    }

    // GET /groups/:groupId/members
    const membersMatch = path.match(/^\/groups\/([^/]+)\/members$/);
    if (method === 'GET' && membersMatch) {
      const groupId = decodeURIComponent(membersMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });
      return sendJson(
        res,
        200,
        Array.from(group.members).map((platformUserId) => ({ platformUserId }))
      );
    }

    // GET /groups/:groupId/messages/by-client-id/:clientMsgId
    const byClientMatch = path.match(/^\/groups\/([^/]+)\/messages\/by-client-id\/([^/]+)$/);
    if (method === 'GET' && byClientMatch) {
      if (this.faults.byClientId503) {
        return sendJson(res, 503, { code: 'SERVICE_UNAVAILABLE', message: 'Lookup unavailable' });
      }
      const groupId = decodeURIComponent(byClientMatch[1]);
      const clientMsgId = decodeURIComponent(byClientMatch[2]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'NOT_FOUND', message: 'Not found' });
      const list = group.byClientId.get(clientMsgId);
      if (!list || list.length === 0) {
        return sendJson(res, 404, { code: 'NOT_FOUND', message: 'Message not found' });
      }
      const earliest = list[0];
      return sendJson(res, 200, { msgId: earliest.msgId, sentAt: earliest.sentAt });
    }

    // POST /groups/:groupId/send
    const sendMatch = path.match(/^\/groups\/([^/]+)\/send$/);
    if (method === 'POST' && sendMatch) {
      const groupId = decodeURIComponent(sendMatch[1]);
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const body = await readTrackedBody();
      const accountId = String(body.accountId || '');
      const clientMsgId = String(body.clientMsgId || '');
      const text = String(body.text || '');
      const acc = this.getOrCreateAccount(accountId);

      this.stats.sendCalls.push({ accountId, groupId, clientMsgId, text, at: Date.now() });

      // Check injected send faults
      const faultIdx = this.faults.nextSendFaults.findIndex(
        (f) => (!f.accountId || f.accountId === accountId) && (!f.groupId || f.groupId === groupId)
      );
      const fault = faultIdx >= 0 ? this.faults.nextSendFaults.splice(faultIdx, 1)[0] : null;

      if (fault) {
        if (fault.type === '503') {
          return sendJson(res, 503, { code: 'SERVICE_UNAVAILABLE', message: 'Temporarily unavailable' });
        }
        if (fault.type === 'RATE_LIMITED') {
          const secs = fault.retryAfterSeconds ?? 2;
          acc.rateLimitSeconds = secs;
          acc.rateLimitedUntil = Date.now() + secs * 1000;
          return sendJson(res, 429, {
            code: 'RATE_LIMITED',
            message: 'Account rate limited',
            retryAfterSeconds: secs,
          });
        }
        if (fault.type === 'ACCOUNT_SUSPENDED') {
          this.forceAccountTerminal(accountId, 'suspended', false);
          return sendJson(res, 403, { code: 'ACCOUNT_SUSPENDED', message: 'Account suspended' });
        }
        if (fault.type === 'SESSION_EXPIRED') {
          this.forceAccountTerminal(accountId, 'session_expired', false);
          return sendJson(res, 401, { code: 'SESSION_EXPIRED', message: 'Session expired' });
        }
        if (fault.type === 'GROUP_WRITE_FORBIDDEN') {
          group.writeForbidden = true;
          return sendJson(res, 403, { code: 'GROUP_WRITE_FORBIDDEN', message: 'Group write forbidden' });
        }
        if (fault.type === 'SENDER_NOT_IN_GROUP') {
          return sendJson(res, 403, { code: 'SENDER_NOT_IN_GROUP', message: 'Sender not in group' });
        }
        if (fault.type === 'ACCOUNT_OFFLINE') {
          return sendJson(res, 409, { code: 'ACCOUNT_OFFLINE', message: 'Account offline' });
        }
        if (fault.type === 'NETWORK_TIMEOUT_LOST') {
          return sendJson(res, 504, { code: 'NETWORK_TIMEOUT', message: 'Gateway timeout' });
        }
        if (fault.type === 'NETWORK_TIMEOUT_DELIVERED') {
          sendJson(res, 504, { code: 'NETWORK_TIMEOUT', message: 'Gateway timeout' });
          const deliverAfter = fault.deliverAfterMs ?? 1200;
          setTimeout(() => {
            this.deliverMessage(group, acc.platformUserId, clientMsgId, text);
          }, deliverAfter);
          return;
        }
        if (fault.type === 'ASYNC_FAILED_GROUP_FORBIDDEN') {
          group.writeForbidden = true;
          sendJson(res, 202, { accepted: true });
          setTimeout(() => {
            this.emitEvent('message_failed', { clientMsgId, code: 'GROUP_WRITE_FORBIDDEN' });
          }, 80);
          return;
        }
        if (fault.type === 'ASYNC_FAILED_ACCOUNT_SUSPENDED') {
          sendJson(res, 202, { accepted: true });
          setTimeout(() => {
            this.forceAccountTerminal(accountId, 'suspended', true);
            this.emitEvent('message_failed', { clientMsgId, code: 'ACCOUNT_SUSPENDED' });
          }, 80);
          return;
        }
      }

      if (!this.checkAccountOperational(acc, res)) return;

      // Active rate limit check: hitting send during cooldown resets timer!
      if (Date.now() < acc.rateLimitedUntil) {
        const secs = acc.rateLimitSeconds || 2;
        acc.rateLimitedUntil = Date.now() + secs * 1000;
        return sendJson(res, 429, {
          code: 'RATE_LIMITED',
          message: 'Account rate limited (timer reset)',
          retryAfterSeconds: secs,
        });
      }

      if (group.writeForbidden) {
        return sendJson(res, 403, { code: 'GROUP_WRITE_FORBIDDEN', message: 'Group write forbidden' });
      }
      if (!group.members.has(acc.platformUserId)) {
        return sendJson(res, 403, { code: 'SENDER_NOT_IN_GROUP', message: 'Sender not in group' });
      }

      await sleep(randRange(this.faults.sendDelayMs));
      sendJson(res, 202, { accepted: true });

      const deliverDelay = randRange(this.faults.messageSentDelayMs);
      setTimeout(() => {
        this.deliverMessage(group, acc.platformUserId, clientMsgId, text);
      }, deliverDelay);
      return;
    }

    sendJson(res, 404, { code: 'NOT_FOUND', message: `Unknown route: ${method} ${path}` });
  }

  private deliverMessage(
    group: GroupState,
    senderPlatformUserId: string,
    clientMsgId: string,
    text: string
  ): void {
    const msgId = `msg_${crypto.randomBytes(6).toString('hex')}`;
    const sentAt = new Date().toISOString();
    const record: GroupMessageRecord = {
      msgId,
      clientMsgId,
      senderPlatformUserId,
      text,
      sentAt,
    };
    group.messages.push(record);
    const list = group.byClientId.get(clientMsgId) || [];
    list.push(record);
    group.byClientId.set(clientMsgId, list);

    this.emitEvent('message_sent', { clientMsgId, msgId, sentAt });
    this.emitEvent('message', {
      groupId: group.groupId,
      msgId,
      senderPlatformUserId,
      text,
      sentAt,
    });
  }

  private async handleAdmin(
    method: string,
    path: string,
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    if (method === 'POST' && path === '/admin/reset') {
      this.reset();
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'GET' && path === '/admin/stats') {
      const groupSummary = Array.from(this.groups.values()).map((g) => ({
        groupId: g.groupId,
        members: Array.from(g.members),
        admins: Array.from(g.admins),
        messageCount: g.messages.length,
        ownerLeft: g.ownerLeft,
        writeForbidden: g.writeForbidden,
      }));
      return sendJson(res, 200, {
        stats: this.stats,
        eventCount: this.events.length,
        groups: groupSummary,
      });
    }

    if (method === 'POST' && path === '/admin/faults') {
      const body = await readJsonBody(req);
      Object.assign(this.faults, body);
      return sendJson(res, 200, { ok: true, faults: this.faults });
    }

    if (method === 'POST' && path === '/admin/inject-message') {
      const body = await readJsonBody(req);
      const groupId = String(body.groupId || '');
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });

      const senderPlatformUserId = String(body.senderPlatformUserId || `ext_user_${crypto.randomBytes(3).toString('hex')}`);
      const text = String(body.text || 'Hello from external user');
      const msgId = String(body.msgId || `msg_${crypto.randomBytes(6).toString('hex')}`);
      const sentAt = String(body.sentAt || new Date().toISOString());

      // Ensure external sender is in group members so kick_user can target them
      if (!group.members.has(senderPlatformUserId) && body.addAsMember !== false) {
        group.members.add(senderPlatformUserId);
        this.emitEvent('member_joined', { groupId, platformUserId: senderPlatformUserId });
      }

      let mediaUrl: string | undefined;
      if (body.withMedia || body.mediaContent) {
        const mediaId = `med_${crypto.randomBytes(6).toString('hex')}`;
        const content = Buffer.from(String(body.mediaContent || 'sample-media-binary-payload'), 'utf8');
        this.mediaStore.set(mediaId, {
          contentType: String(body.mediaContentType || 'text/plain'),
          data: content,
          expired: false,
        });
        mediaUrl = `/media/${mediaId}`;
      }

      const record: GroupMessageRecord = { msgId, senderPlatformUserId, text, sentAt, mediaUrl };
      group.messages.push(record);

      const evt = this.emitEvent('message', {
        groupId,
        msgId,
        senderPlatformUserId,
        text,
        sentAt,
        ...(mediaUrl ? { mediaUrl } : {}),
      });
      return sendJson(res, 200, { ok: true, msgId, eventId: evt.eventId, mediaUrl, senderPlatformUserId });
    }

    if (method === 'POST' && path === '/admin/account-status') {
      const body = await readJsonBody(req);
      const accountId = String(body.accountId || '');
      const status = body.status as 'suspended' | 'session_expired';
      if (status !== 'suspended' && status !== 'session_expired') {
        return sendJson(res, 400, { code: 'BAD_REQUEST', message: 'Invalid terminal status' });
      }
      this.forceAccountTerminal(accountId, status, true);
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && path === '/admin/group-forbidden') {
      const body = await readJsonBody(req);
      const group = this.groups.get(String(body.groupId || ''));
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });
      group.writeForbidden = Boolean(body.forbidden ?? true);
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'GET' && path === '/admin/traces') {
      return sendJson(res, 200, { traces: this.traces });
    }

    if (method === 'DELETE' && path === '/admin/traces') {
      this.traces = [];
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && path === '/admin/backfill-offline-message') {
      const body = await readJsonBody(req);
      const groupId = String(body.groupId || '');
      const group = this.groups.get(groupId);
      if (!group) return sendJson(res, 404, { code: 'GROUP_NOT_FOUND', message: 'Group not found' });
      const accountId = String(body.accountId || 'acc-1');
      const acc = this.getOrCreateAccount(accountId);
      const msgId = String(body.msgId || `msg_backfill_${crypto.randomBytes(5).toString('hex')}`);
      const sentAt = String(body.sentAt || new Date(Date.now() - 3600_000).toISOString());
      const text = String(body.text || 'Historical message from offline account');
      const evt = this.emitEvent('message', {
        groupId,
        msgId,
        senderPlatformUserId: acc.platformUserId,
        text,
        sentAt,
      });
      return sendJson(res, 200, { ok: true, msgId, eventId: evt.eventId, sentAt });
    }

    if (method === 'POST' && path === '/admin/expire-media') {
      const body = await readJsonBody(req);
      const mediaId = String(body.mediaId || '');
      const media = this.mediaStore.get(mediaId);
      if (!media) return sendJson(res, 404, { code: 'NOT_FOUND', message: 'Media not found' });
      media.expired = true;
      return sendJson(res, 200, { ok: true });
    }

    if (method === 'POST' && path === '/admin/disconnect-sse') {
      for (const client of this.sseClients) {
        client.end();
      }
      this.sseClients.clear();
      return sendJson(res, 200, { ok: true });
    }

    sendJson(res, 404, { code: 'NOT_FOUND', message: `Unknown admin route: ${method} ${path}` });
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
    for (const client of this.sseClients) {
      client.end();
    }
    this.sseClients.clear();
    return new Promise((resolve) => this.server.close(() => resolve()));
  }
}

// Run standalone if executed directly
const isMain = process.argv[1] && import.meta.url.endsWith(process.argv[1].replace(/\\/g, '/'));
if (isMain || process.env.MOCK_GATEWAY_STANDALONE === '1') {
  const port = Number(process.env.MOCK_GATEWAY_PORT || 4001);
  const gw = new MockGatewayServer();
  gw.listen(port).then((p) => {
    console.log(`[mock-gateway] listening on http://127.0.0.1:${p}`);
  });
}
