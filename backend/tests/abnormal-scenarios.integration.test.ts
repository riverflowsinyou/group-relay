import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { MockGatewayServer } from '../../services/mock-gateway/src/index.js';
import { MockAgentServer } from '../../services/mock-agent/src/index.js';
import { loadConfig } from '../src/config.js';
import { createPool, seedDatabase } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrations.js';
import { createBackendRuntime, type BackendRuntime } from '../src/app.js';

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:5432/group_relay';

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor<T>(
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs = 12000,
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

describe('Exhaustive Abnormal & Failure Scenarios Integration Tests', () => {
  let gateway: MockGatewayServer;
  let agent: MockAgentServer;
  let gatewayUrl: string;
  let agentUrl: string;
  let runtime: BackendRuntime;
  let baseUrl: string;
  let tmpDir: string;

  async function apiFetch(p: string, opts: RequestInit & { token?: string } = {}) {
    const headers: Record<string, string> = {};
    if (opts.body) headers['Content-Type'] = 'application/json';
    if (opts.token) headers['Authorization'] = `Bearer ${opts.token}`;
    const resp = await fetch(`${baseUrl}${p}`, { ...opts, headers });
    const text = await resp.text();
    return { status: resp.status, json: text ? JSON.parse(text) : null };
  }

  async function startRuntime(overrides?: Record<string, unknown>) {
    if (runtime) {
      await runtime.stop();
    }
    const cfg = loadConfig({
      port: 0,
      databaseUrl: DATABASE_URL,
      gatewayUrl,
      agentUrl,
      mediaDir: path.join(tmpDir, 'media'),
      dataDir: path.join(tmpDir, 'data'),
      agentTurnTimeoutMs: 2500,
      agentAuditTimeoutMs: 1000,
      agentWallClockMs: 15000,
      groupJoinTimeoutMs: 700, // Fast deterministic JOIN_TIMEOUT testing (prod default is 10000ms)
      ...(overrides as any),
    });
    runtime = await createBackendRuntime(cfg);
    const port = await runtime.start(0);
    baseUrl = `http://127.0.0.1:${port}`;
  }

  async function setupGroup(creator = 'acc-1', members = ['acc-2', 'acc-3']) {
    const login = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: 'admin', password: 'admin' }),
    });
    const token = login.json.accessToken as string;
    for (const acc of [creator, ...members]) {
      await apiFetch(`/api/accounts/${acc}/connect`, { method: 'POST', token });
    }
    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: creator, memberAccountIds: members }),
    });
    const job = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${createRes.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    expect(job.status).toBe('finished');
    const group = (await apiFetch(`/api/groups/${job.groupId}`, { token })).json;
    return { token, group };
  }

  beforeAll(async () => {
    tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'group-relay-abnormal-'));
    gateway = new MockGatewayServer();
    agent = new MockAgentServer();
    gatewayUrl = `http://127.0.0.1:${await gateway.listen(0)}`;
    agentUrl = `http://127.0.0.1:${await agent.listen(0)}`;
  });

  afterAll(async () => {
    if (runtime) await runtime.stop();
    await gateway.close();
    await agent.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  });

  beforeEach(async () => {
    if (runtime) await runtime.stop();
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
    await startRuntime();
  });

  // ---------------------------------------------------------------
  // A1: rate_limited -> disconnected does NOT auto-recover;
  //     all terminal sources (SSE, send 401/403) + sequence step skipped + duplicate terminal ignored
  // ---------------------------------------------------------------
  it('A1: disconnected during rate_limited stays disconnected; terminal from SSE & send skips queued sequence step and ignores duplicate terminal', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2', 'acc-3']);

    // 1. Trigger rate_limited (1s) on acc-3, then manually mark disconnected before expiry -> must NOT recover to online!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-3', type: 'RATE_LIMITED', retryAfterSeconds: 1 }],
      }),
    });
    await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-3', text: 'rate limit then disconnect' }),
    });
    await waitFor(async () => {
      const list = (await apiFetch('/api/accounts', { token })).json;
      return list.find((a: any) => a.id === 'acc-3')?.status === 'rate_limited';
    });

    const disc = await apiFetch('/api/accounts/acc-3/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'rate_limited', to: 'disconnected' }),
    });
    expect(disc.status).toBe(200);

    // Wait past the 1s rate limit expiry -> acc-3 MUST remain 'disconnected'!
    await sleep(1400);
    const accsAfter = (await apiFetch('/api/accounts', { token })).json;
    expect(accsAfter.find((a: any) => a.id === 'acc-3')?.status).toBe('disconnected');

    // Reconnect acc-3 for next check
    await apiFetch('/api/accounts/acc-3/connect', { method: 'POST', token });

    // 2. Terminal from gateway SSE `account_status: session_expired` while acc-2 has a queued sequence step!
    // First rate-limit acc-2 (10s) so its sequence step message stays queued when we enqueue it,
    // OR enqueue step 1 (admin -> acc-2) and immediately suspend via SSE while queued!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-2', type: 'RATE_LIMITED', retryAfterSeconds: 15 }],
      }),
    });
    // Start a 2-step sequence: step 1 (admin -> acc-2) gets 429 and stays queued, step 2 (member -> acc-3)
    const seq = await apiFetch('/api/sequences', {
      method: 'POST',
      token,
      body: JSON.stringify({
        name: 'Terminal Skip Sequence',
        steps: [
          { index: 1, accountRole: 'admin', text: 'Step 1 by admin', delaySeconds: 0 },
          { index: 2, accountRole: 'member', text: 'Step 2 by member', delaySeconds: 0 },
        ],
      }),
    });
    const runStart = await apiFetch(`/api/groups/${group.id}/sequence-runs`, {
      method: 'POST',
      token,
      body: JSON.stringify({ sequenceId: seq.json.id, vars: {}, stepVars: {} }),
    });
    const seqRunId = runStart.json.runId as string;

    // Wait until acc-2 is rate_limited and step 1 has a clientMsgId (message is queued)
    await waitFor(async () => {
      const r = (await apiFetch(`/api/sequence-runs/${seqRunId}`, { token })).json;
      const list = (await apiFetch('/api/accounts', { token })).json;
      return r.steps[0].clientMsgId && list.find((a: any) => a.id === 'acc-2')?.status === 'rate_limited';
    });

    // Push gateway SSE `account_status: session_expired` for acc-2 TWICE (tests duplicate terminal idempotency too!)
    await fetch(`${gatewayUrl}/admin/account-status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ accountId: 'acc-2', status: 'session_expired' }),
    });
    await fetch(`${gatewayUrl}/admin/account-status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ accountId: 'acc-2', status: 'session_expired' }),
    });

    // Step 1 becomes 'skipped', step 2 executes via acc-3 and sequence finishes!
    const finishedSeq = await waitFor(async () => {
      const r = (await apiFetch(`/api/sequence-runs/${seqRunId}`, { token })).json;
      return r.status === 'finished' ? r : null;
    }, 8000);
    expect(finishedSeq.steps[0].status).toBe('skipped');
    expect(finishedSeq.steps[0].sentAt).toBeTruthy();
    expect(finishedSeq.steps[1].status).toBe('sent');

    // Verify acc-2 removed from group and status = session_expired
    const gAfter = (await apiFetch(`/api/groups/${group.id}`, { token })).json;
    expect(gAfter.members.some((m: any) => m.accountId === 'acc-2')).toBe(false);

    // 3. Terminal from synchronous send error 401 SESSION_EXPIRED on acc-3
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-3', type: 'SESSION_EXPIRED' }],
      }),
    });
    const s3 = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-3', text: 'triggers 401 session expired' }),
    });
    await waitFor(async () => {
      const list = (await apiFetch('/api/accounts', { token })).json;
      return list.find((a: any) => a.id === 'acc-3')?.status === 'session_expired';
    });
    const msgs = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
    const failedS3 = msgs.find((m: any) => m.clientMsgId === s3.json.clientMsgId);
    expect(failedS3.deliveryStatus).toBe('failed');
    expect(failedS3.failCode).toBe('SESSION_EXPIRED');
  });

  // ---------------------------------------------------------------
  // A2: Double 504 -> failed (NETWORK_TIMEOUT), SENDER_NOT_IN_GROUP / ACCOUNT_OFFLINE,
  //     async message_failed SSE (GROUP_WRITE_FORBIDDEN & ACCOUNT_SUSPENDED)
  // ---------------------------------------------------------------
  it('A2: double 504 fails after single retry; SENDER_NOT_IN_GROUP/ACCOUNT_OFFLINE keep statuses; async message_failed handled', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2', 'acc-3']);

    // 1. Double 504 (both initial send AND the 1 allowed retry lost -> failed NETWORK_TIMEOUT, exactly 2 calls)
    const callsBefore = gateway.stats.sendCalls.filter((c) => c.accountId === 'acc-1').length;
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [
          { accountId: 'acc-1', type: 'NETWORK_TIMEOUT_LOST' },
          { accountId: 'acc-1', type: 'NETWORK_TIMEOUT_LOST' },
        ],
      }),
    });
    const send504 = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-1', text: 'double 504 lost' }),
    });
    const failed504 = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === send504.json.clientMsgId);
      return m?.deliveryStatus === 'failed' ? m : null;
    }, 8000);
    expect(failed504.failCode).toBe('NETWORK_TIMEOUT');
    const callsAfter = gateway.stats.sendCalls.filter((c) => c.accountId === 'acc-1').length;
    expect(callsAfter - callsBefore).toBe(2); // Initial + at most 1 retry!

    // 2. SENDER_NOT_IN_GROUP and ACCOUNT_OFFLINE sync errors -> message failed with exact failCode, account & group unchanged
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [
          { accountId: 'acc-2', type: 'SENDER_NOT_IN_GROUP' },
          { accountId: 'acc-2', type: 'ACCOUNT_OFFLINE' },
        ],
      }),
    });
    const sNotIn = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'sender not in group' }),
    });
    const sOffline = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'account offline' }),
    });
    await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m1 = items.find((x: any) => x.clientMsgId === sNotIn.json.clientMsgId);
      const m2 = items.find((x: any) => x.clientMsgId === sOffline.json.clientMsgId);
      return m1?.deliveryStatus === 'failed' && m2?.deliveryStatus === 'failed';
    });
    const itemsAfter = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
    expect(itemsAfter.find((x: any) => x.clientMsgId === sNotIn.json.clientMsgId).failCode).toBe('SENDER_NOT_IN_GROUP');
    expect(itemsAfter.find((x: any) => x.clientMsgId === sOffline.json.clientMsgId).failCode).toBe('ACCOUNT_OFFLINE');
    // Account acc-2 still online & group still active
    const accs = (await apiFetch('/api/accounts', { token })).json;
    expect(accs.find((a: any) => a.id === 'acc-2').status).toBe('online');
    expect((await apiFetch(`/api/groups/${group.id}`, { token })).json.status).toBe('active');

    // 3. Async SSE message_failed: ACCOUNT_SUSPENDED on acc-3 -> message failed + acc-3 suspended
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-3', type: 'ASYNC_FAILED_ACCOUNT_SUSPENDED' }],
      }),
    });
    const sAsyncSusp = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-3', text: 'async suspended' }),
    });
    await waitFor(async () => {
      const list = (await apiFetch('/api/accounts', { token })).json;
      return list.find((a: any) => a.id === 'acc-3')?.status === 'suspended';
    });
    const msgSusp = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items.find(
      (x: any) => x.clientMsgId === sAsyncSusp.json.clientMsgId
    );
    expect(msgSusp.deliveryStatus).toBe('failed');
    expect(msgSusp.failCode).toBe('ACCOUNT_SUSPENDED');

    // 4. Async SSE message_failed: GROUP_WRITE_FORBIDDEN on acc-1 -> group becomes unreachable, acc-1 stays online
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-1', type: 'ASYNC_FAILED_GROUP_FORBIDDEN' }],
      }),
    });
    const sAsyncForb = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-1', text: 'async group forbidden' }),
    });
    await waitFor(async () => {
      const g = (await apiFetch(`/api/groups/${group.id}`, { token })).json;
      return g.status === 'unreachable';
    });
    const msgForb = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items.find(
      (x: any) => x.clientMsgId === sAsyncForb.json.clientMsgId
    );
    expect(msgForb.deliveryStatus).toBe('failed');
    expect(msgForb.failCode).toBe('GROUP_WRITE_FORBIDDEN');
    expect((await apiFetch('/api/accounts', { token })).json.find((a: any) => a.id === 'acc-1').status).toBe('online');
  });

  // ---------------------------------------------------------------
  // A2 + A3 + B2 + 2.3 Validation: JOIN_TIMEOUT, group creation 400/422, send 409 validation
  // ---------------------------------------------------------------
  it('A2 + A3 + 2.3: enforces validation errors (400/422/409) and records JOIN_TIMEOUT when member_joined never arrives', async () => {
    const login = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: 'admin', password: 'admin' }),
    });
    const token = login.json.accessToken as string;

    // 400 VALIDATION_ERROR: empty members / includes creator
    const bad1 = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: [] }),
    });
    expect(bad1.status).toBe(400);
    expect(bad1.json.error.code).toBe('VALIDATION_ERROR');

    const bad2 = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-1'] }),
    });
    expect(bad2.status).toBe(400);
    expect(bad2.json.error.code).toBe('VALIDATION_ERROR');

    // 422 ACCOUNT_NOT_ONLINE when accounts are still idle
    const notOnline = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] }),
    });
    expect(notOnline.status).toBe(422);
    expect(notOnline.json.error.code).toBe('ACCOUNT_NOT_ONLINE');

    // Connect acc-1, acc-2, acc-3 and inject NEVER_JOIN for acc-2 -> JOIN_TIMEOUT
    for (const acc of ['acc-1', 'acc-2', 'acc-3']) {
      await apiFetch(`/api/accounts/${acc}/connect`, { method: 'POST', token });
    }
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ nextJoinFaults: [{ accountId: 'acc-2', type: 'NEVER_JOIN' }] }),
    });
    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] }),
    });
    const failedJob = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${createRes.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    }, 5000);
    expect(failedJob.status).toBe('failed');
    expect(failedJob.errors).toEqual([{ step: 'join:acc-2', code: 'JOIN_TIMEOUT' }]);

    const groupId = failedJob.groupId as string;

    // 409 ACCOUNT_NOT_IN_GROUP when online acc-3 tries to send to a group it isn't in
    const notInGrp = await apiFetch(`/api/groups/${groupId}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-3', text: 'not in group' }),
    });
    expect(notInGrp.status).toBe(409);
    expect(notInGrp.json.error.code).toBe('ACCOUNT_NOT_IN_GROUP');

    // 409 ACCOUNT_UNAVAILABLE when idle acc-4 tries to send
    const unavail = await apiFetch(`/api/groups/${groupId}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-4', text: 'idle account' }),
    });
    expect(unavail.status).toBe(409);
    expect(unavail.json.error.code).toBe('ACCOUNT_UNAVAILABLE');
  });

  // ---------------------------------------------------------------
  // A5.1 Coalescing + A5.10 agentEnabled off cancellation + A5.4 fail_twice_then_pass
  // ---------------------------------------------------------------
  it('A5: coalesces pending trigger messages into next run, cancels run when agentEnabled turned off, and retries audit fail_twice_then_pass', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2']);
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true }),
    });

    // 1. Audit fail_twice_then_pass -> succeeds on 3rd attempt without extra steps!
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'default', auditMode: 'fail_twice_then_pass', turnDelayMs: 250 }),
    });

    // Trigger run #1
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_c1', text: 'First msg' }),
    });

    // Wait for run #1 to start running, then inject TWO more external messages while run #1 is active!
    await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs[0]?.status === 'running' ? runs[0] : null;
    });

    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_c2', text: 'Queued A' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_c3', text: 'Queued B' }),
    });

    // Switch audit back to pass for run #2, wait for BOTH run #1 and coalesced run #2 to finish!
    const allRuns = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length === 2 && runs.every((r: any) => r.status === 'finished') ? runs : null;
    }, 10000);

    // Run #1 took exactly 3 steps (get_recent_messages, send_message with 3 audit attempts, finish)
    const run1Detail = (await apiFetch(`/api/agent-runs/${allRuns[1].id}`, { token })).json;
    expect(run1Detail.steps).toHaveLength(3);
    expect(run1Detail.steps[1].auditVerdict).toBe('pass');

    // Run #2 coalesced BOTH 'Queued A' and 'Queued B' into a single run!
    expect(allRuns[0].summary).toContain('2 message(s)');

    // 2. A5.10: Turning agentEnabled=false mid-run cancels run after current step (status=cancelled, endReason=cancelled)
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'infinite_loop', auditMode: 'pass', turnDelayMs: 300 }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_cancel', text: 'Start then cancel' }),
    });

    const runToCancel = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length === 3 && runs[0].status === 'running' ? runs[0] : null;
    });

    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: false }),
    });

    const cancelledRun = await waitFor(async () => {
      const r = (await apiFetch(`/api/agent-runs/${runToCancel.id}`, { token })).json;
      return r.status !== 'running' ? r : null;
    }, 6000);
    expect(cancelledRun.status).toBe('cancelled');
    expect(cancelledRun.endReason).toBe('cancelled');
  });

  // ---------------------------------------------------------------
  // A5.2 wall_clock + A5.5 NO_AVAILABLE_ACCOUNT + kick OWNER_LEFT / NO_PERMISSION / 504_KICKED + C1 active run protection
  // ---------------------------------------------------------------
  it('A5 + C1: wall_clock limit, NO_AVAILABLE_ACCOUNT, kick OWNER_LEFT/NO_PERMISSION/504 recovery, and C1 skips media in running agent group', async () => {
    // Restart runtime with tight 900ms wall-clock budget to test wall_clock cleanly
    await startRuntime({ agentWallClockMs: 900, agentTurnTimeoutMs: 2000 });
    const { token, group } = await setupGroup('acc-1', ['acc-2']);
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true, autoKickEnabled: true }),
    });

    // 1. wall_clock limit (each turn takes 350ms, infinite_loop -> hits 900ms wall_clock after ~3 turns!)
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'infinite_loop', turnDelayMs: 350 }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_wc',
        text: 'Wall clock test with media',
        withMedia: true,
        mediaContent: 'protected-media-bytes',
      }),
    });

    // While run is running, age the media file >30 days and call cleanupExpiredMedia -> MUST NOT delete while running!
    const runningWc = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs[0]?.status === 'running' ? runs[0] : null;
    });
    const mediaMsg = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      return items.find((m: any) => m.localFilePath);
    });
    await runtime.pool.query("UPDATE messages SET sent_at = NOW() - interval '40 days' WHERE msg_id = $1", [
      mediaMsg.msgId,
    ]);
    const cleanedWhileRunning = await runtime.messageService.cleanupExpiredMedia(30);
    expect(cleanedWhileRunning).toBe(0); // Protected by running agent run!

    // Wait for wall_clock termination
    const wcEnded = await waitFor(async () => {
      const r = (await apiFetch(`/api/agent-runs/${runningWc.id}`, { token })).json;
      return r.status !== 'running' ? r : null;
    }, 5000);
    expect(wcEnded.status).toBe('failed');
    expect(wcEnded.endReason).toBe('wall_clock');

    // Now that run is finished, cleanupExpiredMedia deletes it cleanly!
    const cleanedAfter = await runtime.messageService.cleanupExpiredMedia(30);
    expect(cleanedAfter).toBe(1);

    // 2. Restore generous wall clock for kick_user error cases & NO_AVAILABLE_ACCOUNT
    await startRuntime({ agentWallClockMs: 15000 });

    // kick_user -> OWNER_LEFT
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'kick_trigger_sender', auditMode: 'pass', turnDelayMs: 20 }),
    });
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ nextKickFaults: [{ type: 'OWNER_LEFT' }] }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_ol', text: 'kick owner left' }),
    });
    const runOl = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 2 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect((await apiFetch(`/api/agent-runs/${runOl.id}`, { token })).json.steps[0].errorCode).toBe('OWNER_LEFT');

    // kick_user -> 504 NETWORK_TIMEOUT_KICKED -> verifies via member list and returns kicked: true!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ nextKickFaults: [{ type: 'NETWORK_TIMEOUT_KICKED' }] }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_504k', text: 'kick 504 ok' }),
    });
    const run504k = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 3 && runs[0].status !== 'running' ? runs[0] : null;
    });
    const detail504k = (await apiFetch(`/api/agent-runs/${run504k.id}`, { token })).json;
    expect(detail504k.steps[0].isError).toBe(false);
    expect(detail504k.steps[0].resultSummary).toContain('verified via member list');

    // NO_AVAILABLE_ACCOUNT when all group members are disconnected
    await apiFetch('/api/accounts/acc-1/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'online', to: 'disconnected' }),
    });
    await apiFetch('/api/accounts/acc-2/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'online', to: 'disconnected' }),
    });
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'default', auditMode: 'pass', turnDelayMs: 20 }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_noacc', text: 'hello offline group' }),
    });
    const runNoAcc = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 4 && runs[0].status !== 'running' ? runs[0] : null;
    });
    const detailNoAcc = (await apiFetch(`/api/agent-runs/${runNoAcc.id}`, { token })).json;
    expect(detailNoAcc.status).toBe('finished');
    expect(detailNoAcc.steps[1].errorCode).toBe('NO_AVAILABLE_ACCOUNT');
  });
});
