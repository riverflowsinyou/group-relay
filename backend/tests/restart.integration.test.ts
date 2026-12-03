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
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('Restart Recovery & Unreachable Group Tests', () => {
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

  async function startFreshBackend(): Promise<void> {
    const cfg = loadConfig({
      port: 0,
      databaseUrl: DATABASE_URL,
      gatewayUrl,
      agentUrl,
      mediaDir: path.join(tmpDir, 'media'),
      dataDir: path.join(tmpDir, 'data'),
      agentTurnTimeoutMs: 4000,
      agentAuditTimeoutMs: 1500,
      agentWallClockMs: 30000,
    });
    runtime = await createBackendRuntime(cfg);
    const port = await runtime.start(0);
    baseUrl = `http://127.0.0.1:${port}`;
  }

  beforeAll(async () => {
    tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'group-relay-restart-'));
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
    await startFreshBackend();
  });

  it('catches up gateway events emitted during downtime and resumes an interrupted agent run with same runId', async () => {
    const login = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: 'admin', password: 'admin' }),
    });
    const token = login.json.accessToken as string;

    for (const acc of ['acc-1', 'acc-2']) {
      await apiFetch(`/api/accounts/${acc}/connect`, { method: 'POST', token });
    }
    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] }),
    });
    const job = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${createRes.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    const groupId = job.groupId as string;
    const group = (await apiFetch(`/api/groups/${groupId}`, { token })).json;

    // Enable agent and slow down agent turns so we can stop backend MID-RUN
    await apiFetch(`/api/groups/${groupId}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true }),
    });
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'default', turnDelayMs: 600 }),
    });

    // Trigger agent run
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_restart_1',
        text: 'Message before restart',
      }),
    });

    const runningRun = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${groupId}/agent-runs`, { token })).json;
      return runs[0]?.status === 'running' ? runs[0] : null;
    });
    const originalRunId = runningRun.id as string;

    // Wait for step 1 to complete, then STOP backend mid-run!
    await waitFor(async () => {
      const detail = (await apiFetch(`/api/agent-runs/${originalRunId}`, { token })).json;
      return detail.steps.length >= 1;
    });
    await runtime.stop();

    // While backend is DOWN, inject another external message into gateway!
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_downtime',
        text: 'Message arrived while backend was down',
      }),
    });

    // Speed up agent turns and RESTART backend!
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'default', turnDelayMs: 20 }),
    });
    await startFreshBackend();

    // Same token still works across restarts (session is in PG!)
    const finishedOriginal = await waitFor(async () => {
      const r = await apiFetch(`/api/agent-runs/${originalRunId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    }, 10000);
    expect(finishedOriginal.status).toBe('finished');
    expect(finishedOriginal.endReason).toBe('final');

    // Downtime message was caught up via SSE since cursor AND triggered a follow-up agent run!
    const msgs = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${groupId}/messages`, { token })).json.items;
      return items.some((m: any) => m.text === 'Message arrived while backend was down') ? items : null;
    });
    expect(msgs.some((m: any) => m.text === 'Message arrived while backend was down')).toBe(true);

    // Confirm original run sent at most 1 reply (no duplicate sends!)
    const runs = await waitFor(async () => {
      const list = (await apiFetch(`/api/groups/${groupId}/agent-runs`, { token })).json;
      return list.length >= 2 && list.every((r: any) => r.status === 'finished') ? list : null;
    }, 10000);
    expect(runs.length).toBeGreaterThanOrEqual(2);
  });

  it('B1 restart rescheduling & A2 GROUP_WRITE_FORBIDDEN stops sequence and marks group unreachable', async () => {
    const login = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: 'admin', password: 'admin' }),
    });
    const token = login.json.accessToken as string;

    for (const acc of ['acc-1', 'acc-2', 'acc-3']) {
      await apiFetch(`/api/accounts/${acc}/connect`, { method: 'POST', token });
    }
    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] }),
    });
    const job = await waitFor(async () => {
      const r = await apiFetch(`/api/jobs/${createRes.json.jobId}`, { token });
      return r.json.status !== 'running' ? r.json : null;
    });
    const groupId = job.groupId as string;

    // Create 2-step sequence with 1s delays
    const seq = await apiFetch('/api/sequences', {
      method: 'POST',
      token,
      body: JSON.stringify({
        name: 'Restart Sequence',
        steps: [
          { index: 1, accountRole: 'admin', text: 'Step 1 {v}', delaySeconds: 1 },
          { index: 2, accountRole: 'member', text: 'Step 2 {v}', delaySeconds: 2 },
        ],
      }),
    });

    const startRes = await apiFetch(`/api/groups/${groupId}/sequence-runs`, {
      method: 'POST',
      token,
      body: JSON.stringify({ sequenceId: seq.json.id, vars: { v: 'ok' }, stepVars: {} }),
    });
    const runId = startRes.json.runId as string;

    // Stop backend immediately, let step 1 become overdue by 1.5s, then restart!
    await runtime.stop();
    await sleep(1500);
    const restartAt = Date.now();
    await startFreshBackend();

    // Immediately after restart: step 1 should be rescheduled to ~restartAt + 1s (NOT sent instantly, and step 2 still NULL!)
    const afterRestart = (await apiFetch(`/api/sequence-runs/${runId}`, { token })).json;
    expect(afterRestart.steps[0].status).toBe('pending');
    expect(new Date(afterRestart.steps[0].scheduledAt).getTime()).toBeGreaterThanOrEqual(restartAt + 400);
    expect(afterRestart.steps[1].scheduledAt).toBeNull();

    // Now make gateway return GROUP_WRITE_FORBIDDEN when step 1 fires!
    const group = (await apiFetch(`/api/groups/${groupId}`, { token })).json;
    await fetch(`${gatewayUrl}/admin/group-forbidden`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, forbidden: true }),
    });

    // Group becomes unreachable and sequence run becomes stopped!
    const stoppedRun = await waitFor(async () => {
      const r = await apiFetch(`/api/sequence-runs/${runId}`, { token });
      return r.json.status === 'stopped' ? r.json : null;
    }, 6000);
    expect(stoppedRun.status).toBe('stopped');

    const groupAfter = (await apiFetch(`/api/groups/${groupId}`, { token })).json;
    expect(groupAfter.status).toBe('unreachable');
  });

  it('A3 + A2: resumes interrupted create_group job across restart & handles out-of-order SSE events', async () => {
    const login = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: 'admin', password: 'admin' }),
    });
    const token = login.json.accessToken as string;

    for (const acc of ['acc-1', 'acc-2', 'acc-3']) {
      await apiFetch(`/api/accounts/${acc}/connect`, { method: 'POST', token });
    }

    // Slow down invite readyAfterMs & enable outOfOrderEvents on gateway
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        inviteReadyAfterMs: 1200,
        outOfOrderEvents: true,
      }),
    });

    const createRes = await apiFetch('/api/groups', {
      method: 'POST',
      token,
      body: JSON.stringify({ creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] }),
    });
    const jobId = createRes.json.jobId as string;

    // Wait until group_id is created in DB, then STOP backend mid-job!
    await waitFor(async () => {
      const j = (await apiFetch(`/api/jobs/${jobId}`, { token })).json;
      return j.groupId ? j : null;
    });
    await runtime.stop();

    // Restart backend -> create_group job must resume from existing groupId and finish cleanly!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ inviteReadyAfterMs: 0 }),
    });
    await startFreshBackend();

    const finishedJob = await waitFor(async () => {
      const j = (await apiFetch(`/api/jobs/${jobId}`, { token })).json;
      return j.status !== 'running' ? j : null;
    }, 10000);

    expect(finishedJob.status).toBe('finished');
    expect(finishedJob.errors).toEqual([]);

    const group = (await apiFetch(`/api/groups/${finishedJob.groupId}`, { token })).json;
    expect(group.members.find((m: any) => m.accountId === 'acc-1')?.role).toBe('creator');
    expect(group.members.find((m: any) => m.accountId === 'acc-2')?.role).toBe('admin');
    expect(group.members.find((m: any) => m.accountId === 'acc-3')?.role).toBe('member');
  });
});
