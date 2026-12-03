import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { MockGatewayServer } from '../../services/mock-gateway/src/index.js';
import { MockAgentServer } from '../../services/mock-agent/src/index.js';
import { loadConfig } from '../src/config.js';
import { createPool, seedDatabase } from '../src/db/pool.js';
import { EXPECTED_SCHEMA_VERSION, runMigrations } from '../src/db/migrations.js';
import { createBackendRuntime, type BackendRuntime } from '../src/app.js';

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:5432/group_relay';

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor<T>(
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs = 10000,
  intervalMs = 80
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms${lastErr ? `: ${String(lastErr)}` : ''}`);
}

describe('Group Relay Platform Integration Tests', () => {
  let gateway: MockGatewayServer;
  let agent: MockAgentServer;
  let gatewayUrl: string;
  let agentUrl: string;
  let runtime: BackendRuntime;
  let baseUrl: string;
  let wsBaseUrl: string;
  let tmpDir: string;

  async function apiFetch(
    p: string,
    opts: RequestInit & { token?: string; cookie?: string } = {}
  ): Promise<{ status: number; json: any; setCookie: string | null }> {
    const headers: Record<string, string> = {};
    if (opts.body) headers['Content-Type'] = 'application/json';
    if (opts.token) headers['Authorization'] = `Bearer ${opts.token}`;
    if (opts.cookie) headers['Cookie'] = opts.cookie;
    const resp = await fetch(`${baseUrl}${p}`, {
      ...opts,
      headers: { ...headers, ...(opts.headers as Record<string, string> | undefined) },
    });
    const text = await resp.text();
    let json: any = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = text;
    }
    const setCookie = resp.headers.get('set-cookie');
    return { status: resp.status, json, setCookie };
  }

  async function loginAs(username: string, password: string): Promise<{ token: string; cookie: string }> {
    const res = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
    });
    expect(res.status).toBe(200);
    expect(res.json.accessToken).toBeTruthy();
    expect(res.json.refreshToken).toBeUndefined(); // B3: refresh token NEVER in body!
    expect(res.setCookie).toContain('refresh_token=');
    expect(res.setCookie?.toLowerCase()).toContain('httponly');
    const cookie = res.setCookie!.split(';')[0];
    return { token: res.json.accessToken, cookie };
  }

  async function resetDbAndStartRuntime(configOverrides?: Record<string, unknown>) {
    if (runtime) {
      await runtime.stop();
    }
    gateway.reset();
    agent.reset();

    const pool = createPool(DATABASE_URL);
    try {
      await runMigrations(pool);
      await pool.query(`
        TRUNCATE TABLE
          ws_events, sequence_run_steps, sequence_runs, sequences,
          agent_tool_executions, agent_idempotency_keys, agent_pending_triggers,
          agent_run_steps, agent_runs, failed_gateway_events, processed_gateway_events,
          messages, jobs, group_members, groups, refresh_tokens, auth_sessions, accounts
        RESTART IDENTITY CASCADE;
        UPDATE gateway_cursors SET last_event_id = 0 WHERE name = 'main';
      `);
      await seedDatabase(pool);
    } finally {
      await pool.end();
    }

    const cfg = loadConfig({
      port: 0,
      databaseUrl: DATABASE_URL,
      gatewayUrl,
      agentUrl,
      mediaDir: path.join(tmpDir, 'media'),
      dataDir: path.join(tmpDir, 'data'),
      agentTurnTimeoutMs: 2500,
      agentAuditTimeoutMs: 1200,
      agentWallClockMs: 20000,
      ...(configOverrides as any),
    });
    runtime = await createBackendRuntime(cfg);
    const port = await runtime.start(0);
    baseUrl = `http://127.0.0.1:${port}`;
    wsBaseUrl = `ws://127.0.0.1:${port}/ws`;
  }

  async function connectAccounts(token: string, ids: string[]) {
    for (const id of ids) {
      const res = await apiFetch(`/api/accounts/${id}/connect`, { method: 'POST', token });
      expect(res.status).toBe(200);
      expect(res.json.status).toBe('online');
      expect(res.json.platformUserId).toBeTruthy();
    }
  }

  async function createActiveGroup(token: string, creator = 'acc-1', members = ['acc-2', 'acc-3']) {
    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: creator, memberAccountIds: members }),
    });
    expect(createRes.status).toBe(202);
    const jobId = createRes.json.jobId as string;

    const job = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    expect(job.status).toBe('finished');
    expect(job.errors).toEqual([]);

    const groupRes = await apiFetch(`/api/groups/${job.groupId}`, { token });
    expect(groupRes.status).toBe(200);
    return groupRes.json as {
      id: string;
      gatewayGroupId: string;
      status: string;
      members: Array<{ accountId: string; platformUserId: string; role: string }>;
    };
  }

  beforeAll(async () => {
    tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'group-relay-test-'));
    gateway = new MockGatewayServer();
    agent = new MockAgentServer();
    const gwPort = await gateway.listen(0);
    const agPort = await agent.listen(0);
    gatewayUrl = `http://127.0.0.1:${gwPort}`;
    agentUrl = `http://127.0.0.1:${agPort}`;
  });

  afterAll(async () => {
    if (runtime) await runtime.stop();
    await gateway.close();
    await agent.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  });

  beforeEach(async () => {
    await resetDbAndStartRuntime();
  });

  // ---------------------------------------------------------------
  // A0 + B3: Migrations, Schema Check, Auth, RBAC, Refresh Reuse, Logout
  // ---------------------------------------------------------------
  it('A0: refuses to start when DB schema is behind, and migration is idempotent', async () => {
    // Health check works on running instance
    const health = await apiFetch('/api/health');
    expect(health.status).toBe(200);
    expect(health.json).toEqual({ ok: true, schemaVersion: EXPECTED_SCHEMA_VERSION });

    // Migration is idempotent
    const pool = createPool(DATABASE_URL);
    try {
      const v1 = await runMigrations(pool);
      const v2 = await runMigrations(pool);
      expect(v1).toBe(EXPECTED_SCHEMA_VERSION);
      expect(v2).toBe(EXPECTED_SCHEMA_VERSION);

      // Simulate DB schema behind code
      await pool.query('DELETE FROM schema_migrations WHERE version = $1', [EXPECTED_SCHEMA_VERSION]);
      const cfg = loadConfig({ port: 0, databaseUrl: DATABASE_URL, gatewayUrl, agentUrl });
      await expect(createBackendRuntime(cfg, { pool })).rejects.toThrow(/behind expected version/i);

      // Restore migration version
      await pool.query(
        "INSERT INTO schema_migrations (version, name) VALUES ($1, '001_initial_schema') ON CONFLICT DO NOTHING",
        [EXPECTED_SCHEMA_VERSION]
      );
    } finally {
      await pool.end();
    }
  });

  it('A0 + B3: viewer gets 403 on writes; refresh rotation & reuse revokes whole session; logout invalidates access token', async () => {
    const viewer = await loginAs('viewer', 'viewer');
    const writeAttempt = await apiFetch('/api/accounts/acc-1/connect', {
      method: 'POST',
      token: viewer.token,
    });
    expect(writeAttempt.status).toBe(403);
    expect(writeAttempt.json.error.code).toBe('FORBIDDEN');
    expect(writeAttempt.json.error.requestId).toBeTruthy();

    // Viewer can read
    const readAttempt = await apiFetch('/api/accounts', { token: viewer.token });
    expect(readAttempt.status).toBe(200);

    // Refresh token rotation & reuse detection (B3)
    const admin1 = await loginAs('admin', 'admin');
    const r1 = await apiFetch('/api/auth/refresh', { method: 'POST', cookie: admin1.cookie });
    expect(r1.status).toBe(200);
    const newAccess = r1.json.accessToken as string;
    const newCookie = r1.setCookie!.split(';')[0];
    expect(newCookie).not.toBe(admin1.cookie);

    // New access token works before reuse
    expect((await apiFetch('/api/accounts', { token: newAccess })).status).toBe(200);

    // Reusing OLD refresh cookie triggers 401 and revokes ENTIRE session!
    const reuseRes = await apiFetch('/api/auth/refresh', { method: 'POST', cookie: admin1.cookie });
    expect(reuseRes.status).toBe(401);
    expect(reuseRes.json.error.code).toBe('UNAUTHORIZED');

    // Both newRefresh and newAccess are immediately invalid!
    expect((await apiFetch('/api/accounts', { token: newAccess })).status).toBe(401);
    expect((await apiFetch('/api/auth/refresh', { method: 'POST', cookie: newCookie })).status).toBe(401);

    // Logout immediately invalidates access token
    const admin2 = await loginAs('admin', 'admin');
    expect((await apiFetch('/api/accounts', { token: admin2.token })).status).toBe(200);
    const logoutRes = await apiFetch('/api/auth/logout', {
      method: 'POST',
      token: admin2.token,
      cookie: admin2.cookie,
    });
    expect(logoutRes.status).toBe(200);
    expect((await apiFetch('/api/accounts', { token: admin2.token })).status).toBe(401);
  });

  // ---------------------------------------------------------------
  // A1: Account State Machine, CAS, Atomic Terminal Effects
  // ---------------------------------------------------------------
  it('A1: enforces transition matrix, CAS concurrency, and atomic terminal side effects', async () => {
    const { token } = await loginAs('admin', 'admin');

    // 404 on unknown account
    const notFound = await apiFetch('/api/accounts/non-existent/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'idle', to: 'online' }),
    });
    expect(notFound.status).toBe(404);
    expect(notFound.json.error.code).toBe('ACCOUNT_NOT_FOUND');

    // Illegal transition (self transition idle -> idle)
    const illegal = await apiFetch('/api/accounts/acc-1/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'idle', to: 'idle' }),
    });
    expect(illegal.status).toBe(409);
    expect(illegal.json.error.code).toBe('ILLEGAL_TRANSITION');

    await connectAccounts(token, ['acc-1', 'acc-2']);

    // Concurrent CAS transitions from online -> disconnected and online -> idle: exactly 1 wins, 1 gets CAS_CONFLICT!
    const [t1, t2] = await Promise.all([
      apiFetch('/api/accounts/acc-1/transition', {
        method: 'POST',
        token,
        body: JSON.stringify({ expectedFrom: 'online', to: 'disconnected' }),
      }),
      apiFetch('/api/accounts/acc-1/transition', {
        method: 'POST',
        token,
        body: JSON.stringify({ expectedFrom: 'online', to: 'idle' }),
      }),
    ]);
    const statuses = [t1.status, t2.status].sort();
    expect(statuses).toEqual([200, 409]);
    const failed = t1.status === 409 ? t1 : t2;
    expect(failed.json.error.code).toBe('CAS_CONFLICT');

    // Reconnect acc-1, create group, rate-limit acc-2 with a queued message, then suspend acc-2
    await connectAccounts(token, ['acc-1']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2']);

    // Force rate limit on acc-2 so next send stays queued
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-2', type: 'RATE_LIMITED', retryAfterSeconds: 30 }],
      }),
    });
    const sendRes = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'Queued before terminal' }),
    });
    expect(sendRes.status).toBe(202);
    const clientMsgId = sendRes.json.clientMsgId as string;

    // Wait until acc-2 becomes rate_limited
    await waitFor(async () => {
      const list = (await apiFetch('/api/accounts', { token })).json;
      return list.find((a: any) => a.id === 'acc-2')?.status === 'rate_limited';
    });

    // Transition acc-2 to suspended -> atomic side effects!
    const termRes = await apiFetch('/api/accounts/acc-2/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'rate_limited', to: 'suspended' }),
    });
    expect(termRes.status).toBe(200);
    expect(termRes.json.status).toBe('suspended');

    // Verify acc-2 removed from group_members and queued message cancelled with ACCOUNT_TERMINAL
    const gAfter = (await apiFetch(`/api/groups/${group.id}`, { token })).json;
    expect(gAfter.members.some((m: any) => m.accountId === 'acc-2')).toBe(false);

    const msgs = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
    const cancelled = msgs.find((m: any) => m.clientMsgId === clientMsgId);
    expect(cancelled.deliveryStatus).toBe('cancelled');
    expect(cancelled.failCode).toBe('ACCOUNT_TERMINAL');

    // Cannot recover terminal account via connect
    const reconnectSuspended = await apiFetch('/api/accounts/acc-2/connect', { method: 'POST', token });
    expect(reconnectSuspended.status).toBe(409);
  });

  // ---------------------------------------------------------------
  // S1, S2, S3, S4, A2, A3, B2: Gateway, Rate Limit, 504, Duplicate SSE, Leave-All
  // ---------------------------------------------------------------
  it('S1 + S2 + S3 + S4 + A2: accepted->sent, duplicate SSE dedup, own echo no agent, rate limit auto-recovery, 504 retry', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2', 'acc-3']);

    // Inject invite/join/promote edge cases (B2 & A2): INVITE_NOT_READY, INVITE_EXPIRED, NOT_MEMBER_YET
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        duplicateEvents: true, // S2: every SSE event pushed twice!
        messageSentDelayMs: [250, 300],
        nextJoinFaults: [
          { accountId: 'acc-2', type: 'INVITE_NOT_READY', readyAfterMs: 120 },
          { accountId: 'acc-3', type: 'INVITE_EXPIRED' },
        ],
        nextPromoteFaults: [{ type: 'NOT_MEMBER_YET' }],
      }),
    });

    const group = await createActiveGroup(token, 'acc-1', ['acc-2', 'acc-3']);
    expect(group.members.find((m) => m.accountId === 'acc-1')?.role).toBe('creator');
    expect(group.members.find((m) => m.accountId === 'acc-2')?.role).toBe('admin');
    expect(group.members.find((m) => m.accountId === 'acc-3')?.role).toBe('member');
    expect(gateway.stats.promoteCalls).toBeLessThanOrEqual(2);

    // Enable agent to verify S3 (own echo does NOT trigger agent!)
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true }),
    });

    // S1: Send message -> accepted first, then sent
    const send1 = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-1', text: 'Hello S1' }),
    });
    expect(send1.status).toBe(202);
    const cid1 = send1.json.clientMsgId as string;

    const acceptedRow = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === cid1);
      return m && (m.deliveryStatus === 'accepted' || m.deliveryStatus === 'sent') ? m : null;
    });
    expect(['accepted', 'sent']).toContain(acceptedRow.deliveryStatus);

    const sentRow = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === cid1);
      return m?.deliveryStatus === 'sent' ? m : null;
    });
    expect(sentRow.isOwn).toBe(true);
    expect(sentRow.msgId).toBeTruthy();

    // Wait briefly to confirm S2 (no duplicate row) and S3 (no agent run triggered by own message!)
    await sleep(300);
    const timelineAfterS1 = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
    expect(timelineAfterS1.filter((x: any) => x.text === 'Hello S1')).toHaveLength(1);
    const runsAfterOwn = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
    expect(runsAfterOwn).toHaveLength(0);

    // S4: Rate limited (2s) -> no gateway send during cooldown, auto-recovers and sends queued messages in order!
    const callsBeforeRateLimit = gateway.stats.sendCalls.filter((c) => c.accountId === 'acc-2').length;
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-2', type: 'RATE_LIMITED', retryAfterSeconds: 2 }],
      }),
    });
    const rlSend1 = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'RL-First' }),
    });
    const rlSend2 = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'RL-Second' }),
    });
    expect(rlSend1.status).toBe(202);
    expect(rlSend2.status).toBe(202);

    await waitFor(async () => {
      const accs = (await apiFetch('/api/accounts', { token })).json;
      return accs.find((a: any) => a.id === 'acc-2')?.status === 'rate_limited';
    });
    // Mid-cooldown: gateway should only have received the 1 initial call that triggered 429
    await sleep(600);
    const callsDuringCooldown = gateway.stats.sendCalls.filter((c) => c.accountId === 'acc-2').length;
    expect(callsDuringCooldown).toBe(callsBeforeRateLimit + 1);

    // After cooldown expires (~2s): account recovers to online and both messages become 'sent'
    await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m1 = items.find((x: any) => x.clientMsgId === rlSend1.json.clientMsgId);
      const m2 = items.find((x: any) => x.clientMsgId === rlSend2.json.clientMsgId);
      return m1?.deliveryStatus === 'sent' && m2?.deliveryStatus === 'sent';
    }, 8000);

    // A2 504 NETWORK_TIMEOUT (lost) -> waits >2s to confirm 404, retries ONCE with same clientMsgId, succeeds!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-3', type: 'NETWORK_TIMEOUT_LOST' }],
      }),
    });
    const timeoutSend = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-3', text: 'Recover from 504 lost' }),
    });
    const tCid = timeoutSend.json.clientMsgId as string;

    const recovered = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === tCid);
      return m?.deliveryStatus === 'sent' ? m : null;
    }, 6000);
    expect(recovered.deliveryStatus).toBe('sent');

    // A2 DB write failure during SSE processing -> emits inconsistency WS event without stopping stream
    const ws = new WebSocket(wsBaseUrl);
    const wsEvents: any[] = [];
    await new Promise<void>((resolve) => {
      ws.on('open', () => ws.send(JSON.stringify({ type: 'auth', accessToken: token })));
      ws.on('message', (raw) => {
        const frame = JSON.parse(raw.toString());
        if (frame.type === 'auth' && frame.success) resolve();
        else wsEvents.push(frame);
      });
    });

    runtime.sseConsumer.testInjectDbFailureOnce = true;
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_db_fail_user',
        text: 'Message during DB hiccup',
      }),
    });

    const incEvt = await waitFor(async () => wsEvents.find((e) => e.type === 'inconsistency'));
    expect(incEvt.payload.kind).toBe('gateway_event_db_failure');
    ws.close();
  });

  // ---------------------------------------------------------------
  // B2: leave-all partial failure (creator must NOT leave) & full success
  // ---------------------------------------------------------------
  it('B2: leave-all keeps creator when non-creator fails, then succeeds on retry', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2', 'acc-3']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2', 'acc-3']);

    // Inject leave 500 for acc-2
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ nextLeaveFaults: [{ accountId: 'acc-2', type: '500' }] }),
    });

    const leave1 = await apiFetch(`/api/groups/${group.id}/leave-all`, { method: 'POST', token });
    expect(leave1.status).toBe(202);
    const job1 = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${leave1.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    expect(job1.status).toBe('failed');
    expect(job1.errors).toEqual([{ step: 'leave:acc-2', code: 'LEAVE_FAILED' }]);

    // acc-3 left, acc-2 & creator acc-1 remain members!
    const gMid = (await apiFetch(`/api/groups/${group.id}`, { token })).json;
    expect(gMid.status).toBe('active');
    const remIds = gMid.members.map((m: any) => m.accountId).sort();
    expect(remIds).toEqual(['acc-1', 'acc-2']);

    // Retry leave-all -> succeeds, group status = 'left', members = []
    const leave2 = await apiFetch(`/api/groups/${group.id}/leave-all`, { method: 'POST', token });
    const job2 = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${leave2.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    expect(job2.status).toBe('finished');
    const gEnd = (await apiFetch(`/api/groups/${group.id}`, { token })).json;
    expect(gEnd.status).toBe('left');
    expect(gEnd.members).toEqual([]);
  });

  // ---------------------------------------------------------------
  // A4 + B4: Cursor Pagination without duplicates/omissions & WS sinceSeq Replay
  // ---------------------------------------------------------------
  it('A4 + B4: cursor pagination is stable under concurrent inserts & WS replays missed events via sinceSeq', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2']);

    // Inject 10 messages
    for (let i = 1; i <= 10; i++) {
      await fetch(`${gatewayUrl}/admin/inject-message`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          groupId: group.gatewayGroupId,
          senderPlatformUserId: 'ext_pager',
          text: `PageMsg-${i}`,
          sentAt: new Date(Date.now() + i * 10).toISOString(),
        }),
      });
    }
    await waitFor(async () => {
      const r = await apiFetch(`/api/groups/${group.id}/messages?limit=50`, { token });
      return r.json.items.length === 10;
    });

    // Fetch first page of 4
    const page1 = (await apiFetch(`/api/groups/${group.id}/messages?limit=4`, { token })).json;
    expect(page1.items).toHaveLength(4);
    expect(page1.nextCursor).toBeTruthy();

    // Concurrently insert 2 brand-new messages while paginating older!
    for (let i = 11; i <= 12; i++) {
      await fetch(`${gatewayUrl}/admin/inject-message`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          groupId: group.gatewayGroupId,
          senderPlatformUserId: 'ext_pager',
          text: `PageMsg-${i}`,
          sentAt: new Date(Date.now() + 5000 + i * 10).toISOString(),
        }),
      });
    }
    await sleep(150);

    // Fetch remaining older pages using cursor
    const page2 = (
      await apiFetch(`/api/groups/${group.id}/messages?limit=4&before=${encodeURIComponent(page1.nextCursor)}`, {
        token,
      })
    ).json;
    const page3 = (
      await apiFetch(`/api/groups/${group.id}/messages?limit=4&before=${encodeURIComponent(page2.nextCursor)}`, {
        token,
      })
    ).json;

    const combinedTexts = [...page1.items, ...page2.items, ...page3.items].map((m: any) => m.text);
    // Exact original 10 messages, zero duplicates, zero omissions!
    expect(combinedTexts).toHaveLength(10);
    expect(new Set(combinedTexts).size).toBe(10);
    expect(page3.nextCursor).toBeNull();

    // B4: WS sinceSeq replay
    const ws1 = new WebSocket(wsBaseUrl);
    let lastSeq = 0;
    await new Promise<void>((resolve) => {
      ws1.on('open', () => ws1.send(JSON.stringify({ type: 'auth', accessToken: token, sinceSeq: 0 })));
      ws1.on('message', (raw) => {
        const f = JSON.parse(raw.toString());
        if (typeof f.seq === 'number' && f.seq > lastSeq) lastSeq = f.seq;
        if (f.type === 'auth' && f.success) setTimeout(resolve, 100);
      });
    });
    ws1.close();

    // Trigger an event while WS is disconnected
    await apiFetch('/api/accounts/acc-2/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'online', to: 'disconnected' }),
    });

    // Reconnect with sinceSeq = lastSeq -> must receive missed account_status_changed!
    const ws2 = new WebSocket(wsBaseUrl);
    const replayed: any[] = [];
    await new Promise<void>((resolve) => {
      ws2.on('open', () =>
        ws2.send(JSON.stringify({ type: 'auth', accessToken: token, sinceSeq: lastSeq }))
      );
      ws2.on('message', (raw) => {
        const f = JSON.parse(raw.toString());
        if (typeof f.seq === 'number') {
          replayed.push(f);
          if (f.type === 'account_status_changed' && f.payload.accountId === 'acc-2') resolve();
        }
      });
    });
    expect(replayed.some((e) => e.type === 'account_status_changed' && e.payload.to === 'disconnected')).toBe(true);
    ws2.close();
  });

  // ---------------------------------------------------------------
  // S5, S6, A5: Agent Runner — Idempotency, Bad JSON, Audit Blocked, Kick Policy
  // ---------------------------------------------------------------
  it('S5: Agent send_message 504 late-delivered + retry same idempotency_key produces 1 gateway message and 1 audit', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2']);
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true }),
    });

    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 's5_retry_same_key', auditMode: 'pass' }),
    });
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [
          { groupId: group.gatewayGroupId, type: 'NETWORK_TIMEOUT_DELIVERED', deliverAfterMs: 1200 },
        ],
      }),
    });

    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_s5',
        text: 'Trigger S5',
      }),
    });

    const finishedRun = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs[0]?.status !== 'running' ? runs[0] : null;
    }, 15000);

    expect(finishedRun.status).toBe('finished');
    expect(finishedRun.endReason).toBe('final');

    // Exactly 1 send call to gateway and 1 audit call!
    const gwSends = gateway.stats.sendCalls.filter((c) => c.groupId === group.gatewayGroupId);
    expect(gwSends).toHaveLength(1);
    expect(agent.stats.auditCalls).toHaveLength(1);
  });

  it('S6 + A5: handles bad JSON + unknown tool, 3x protocol errors, audit_blocked, and kick_user policy', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2']);
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true, autoKickEnabled: false }),
    });

    // 1) S6: bad JSON -> unknown tool -> finish
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 's6_bad_json_and_unknown_tool' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_s6', text: 'Trigger S6' }),
    });

    const runS6 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs[0]?.status !== 'running' ? runs[0] : null;
    });
    expect(runS6.status).toBe('finished');
    const detailS6 = (await apiFetch(`/api/agent-runs/${runS6.id}`, { token })).json;
    expect(detailS6.steps[0].kind).toBe('protocol_error');
    expect(detailS6.steps[0].errorCode).toBe('BAD_JSON');
    expect(detailS6.steps[0].toolUseId).toBeNull();
    expect(detailS6.steps[0].rawResponse).toContain('```json');
    expect(detailS6.steps[1].errorCode).toBe('UNKNOWN_TOOL');
    expect(detailS6.steps[2].kind).toBe('final');

    // 2) 3 consecutive bad JSON -> protocol_errors
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'three_bad_json' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_proto3', text: 'Trigger 3x bad JSON' }),
    });
    const runProto = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 2 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(runProto.status).toBe('failed');
    expect(runProto.endReason).toBe('protocol_errors');

    // 3) Audit 500 x3 -> blocked (audit_blocked)
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'default', auditMode: '500' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_audit', text: 'Trigger audit block' }),
    });
    const runBlocked = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 3 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(runBlocked.status).toBe('blocked');
    expect(runBlocked.endReason).toBe('audit_blocked');

    // 4) kick_user denied when autoKickEnabled=false -> POLICY_DENIED
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'kick_trigger_sender', auditMode: 'pass' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_spammer', text: 'spam!' }),
    });
    const runPolicy = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 4 && runs[0].status !== 'running' ? runs[0] : null;
    });
    const detailPolicy = (await apiFetch(`/api/agent-runs/${runPolicy.id}`, { token })).json;
    expect(detailPolicy.steps[0].errorCode).toBe('POLICY_DENIED');
    expect(gateway.stats.kickCalls).toBe(0);
  });

  // ---------------------------------------------------------------
  // S7, S8, B1: Sequences — Preflight, varSources, Concurrency, Execution
  // ---------------------------------------------------------------
  it('S7 + S8 + B1: sequence preflight 422, concurrent start 201+409, varSources inheritance, and execution', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2', 'acc-3']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2', 'acc-3']);

    const seqCreate = await apiFetch('/api/sequences', {
      method: 'POST',
      token,
      body: JSON.stringify({
        name: 'B1 Test Sequence',
        steps: [
          { index: 1, accountRole: 'admin', text: '{event} at {time}', delaySeconds: 0 },
          { index: 2, accountRole: 'member', text: '{event} docs at {location}', delaySeconds: 1 },
          { index: 3, accountRole: 'member', text: 'Final {event} {location} {missingKey}', delaySeconds: 1 },
        ],
      }),
    });
    expect(seqCreate.status).toBe(201);
    const seqId = seqCreate.json.id as string;

    // S8: Unresolved placeholder at step 3 -> 422 with stepIndex=3 and key='missingKey', zero messages sent!
    const preflightFail = await apiFetch(`/api/groups/${group.id}/sequence-runs`, {
      method: 'POST',
      token,
      body: JSON.stringify({
        sequenceId: seqId,
        vars: { event: 'Launch', time: '10:00', location: '' }, // empty string in vars = unset!
        stepVars: { '2': { location: 'Drive/Q4' } },
      }),
    });
    expect(preflightFail.status).toBe(422);
    expect(preflightFail.json.error.code).toBe('UNRESOLVED_PLACEHOLDER');
    expect(preflightFail.json.error.stepIndex).toBe(3);
    expect(preflightFail.json.error.key).toBe('missingKey');
    expect(gateway.stats.sendCalls).toHaveLength(0);

    // S7: Concurrent starts -> exactly one 201 and one 409 SEQUENCE_ALREADY_RUNNING!
    const validPayload = JSON.stringify({
      sequenceId: seqId,
      vars: { event: 'Launch', time: '10:00' },
      stepVars: {
        '2': { location: 'Drive/Q4', event: '' }, // empty string in stepVars = unchanged!
        '3': { missingKey: 'OK' },
      },
    });
    const [s1, s2] = await Promise.all([
      apiFetch(`/api/groups/${group.id}/sequence-runs`, { method: 'POST', token, body: validPayload }),
      apiFetch(`/api/groups/${group.id}/sequence-runs`, { method: 'POST', token, body: validPayload }),
    ]);
    expect([s1.status, s2.status].sort()).toEqual([201, 409]);
    const winner = s1.status === 201 ? s1 : s2;
    const loser = s1.status === 409 ? s1 : s2;
    expect(loser.json.error.code).toBe('SEQUENCE_ALREADY_RUNNING');

    const runId = winner.json.runId as string;

    // Wait for all 3 steps to complete
    const completed = await waitFor(async () => {
      const r = await apiFetch(`/api/sequence-runs/${runId}`, { token });
      return r.json.status === 'finished' ? r.json : null;
    }, 10000);

    expect(completed.steps).toHaveLength(3);
    expect(completed.steps[0].status).toBe('sent');
    expect(completed.steps[0].varSources).toEqual({ event: 'default', time: 'default' });
    expect(completed.steps[1].varSources).toEqual({ event: 'default', location: 'step:2' });
    expect(completed.steps[2].varSources).toEqual({
      event: 'default',
      location: 'step:2',
      missingKey: 'step:3',
    });
  });

  // ---------------------------------------------------------------
  // C1: Media file download & retention cleanup
  // ---------------------------------------------------------------
  it('C1: downloads mediaUrl to localFilePath and cleans up expired media safely', async () => {
    const { token } = await loginAs('admin', 'admin');
    await connectAccounts(token, ['acc-1', 'acc-2']);
    const group = await createActiveGroup(token, 'acc-1', ['acc-2']);

    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_media_user',
        text: 'Check attached file',
        withMedia: true,
        mediaContent: 'hello-media-bytes',
        mediaContentType: 'text/plain',
      }),
    });

    const msgWithMedia = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      return items.find((m: any) => m.localFilePath);
    });
    expect(msgWithMedia.localFilePath).toBeTruthy();
    const absPath = path.resolve(process.cwd(), msgWithMedia.localFilePath);
    const content = await fs.readFile(absPath, 'utf8');
    expect(content).toBe('hello-media-bytes');

    // Age message sent_at beyond 30 days and run cleanup
    await runtime.pool.query(
      "UPDATE messages SET sent_at = NOW() - interval '35 days' WHERE msg_id = $1",
      [msgWithMedia.msgId]
    );
    const cleaned = await runtime.messageService.cleanupExpiredMedia(30);
    expect(cleaned).toBe(1);

    // File deleted AND DB pointer cleared (no dangling record!)
    await expect(fs.stat(absPath)).rejects.toThrow();
    const itemsAfter = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
    const afterRow = itemsAfter.find((m: any) => m.msgId === msgWithMedia.msgId);
    expect(afterRow.localFilePath).toBeNull();
  });
});
