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

describe('Requirement Edge Cases Integration Tests', () => {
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
    const group = (await apiFetch(`/api/groups/${job.groupId}`, { token })).json;
    return { token, group };
  }

  beforeAll(async () => {
    tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'group-relay-edge-'));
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

    const cfg = loadConfig({
      port: 0,
      databaseUrl: DATABASE_URL,
      gatewayUrl,
      agentUrl,
      mediaDir: path.join(tmpDir, 'media'),
      dataDir: path.join(tmpDir, 'data'),
      agentTurnTimeoutMs: 1200,
      agentAuditTimeoutMs: 800,
      agentWallClockMs: 15000,
    });
    runtime = await createBackendRuntime(cfg);
    const port = await runtime.start(0);
    baseUrl = `http://127.0.0.1:${port}`;
  });

  it('A2: 504 keeps unknown while by-client-id returns 503, then resolves within 2s after recovery', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2']);

    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        byClientId503: true,
        nextSendFaults: [
          { accountId: 'acc-1', type: 'NETWORK_TIMEOUT_DELIVERED', deliverAfterMs: 100 },
        ],
      }),
    });

    const sendRes = await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-1', text: '504 + 503 lookup' }),
    });
    const clientMsgId = sendRes.json.clientMsgId as string;

    // Wait for message to hit 504 -> unknown
    await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === clientMsgId);
      return m?.deliveryStatus === 'unknown' || m?.deliveryStatus === 'sent' ? m : null;
    });

    // Recover by-client-id from 503 -> must resolve to 'sent' within 2s!
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ byClientId503: false }),
    });

    const resolved = await waitFor(async () => {
      const items = (await apiFetch(`/api/groups/${group.id}/messages`, { token })).json.items;
      const m = items.find((x: any) => x.clientMsgId === clientMsgId);
      return m?.deliveryStatus === 'sent' ? m : null;
    }, 2500);
    expect(resolved.deliveryStatus).toBe('sent');
  });

  it('A5: handles duplicate_tool_use_id, invalid_input, huge_limit, end_turn_direct, slow_timeout, infinite_loop, and autoKickEnabled=true', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2']);
    await apiFetch(`/api/groups/${group.id}`, {
      method: 'PATCH',
      token,
      body: JSON.stringify({ agentEnabled: true, autoKickEnabled: true }),
    });

    // 1. duplicate_tool_use_id
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'duplicate_tool_use_id' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_1', text: 'dup id' }),
    });
    const r1 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs[0]?.status !== 'running' ? runs[0] : null;
    });
    expect(r1.status).toBe('finished');
    const d1 = (await apiFetch(`/api/agent-runs/${r1.id}`, { token })).json;
    expect(d1.steps.some((s: any) => s.errorCode === 'DUPLICATE_TOOL_USE_ID')).toBe(true);

    // 2. invalid_input
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'invalid_input' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_2', text: 'bad input' }),
    });
    const r2 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 2 && runs[0].status !== 'running' ? runs[0] : null;
    });
    const d2 = (await apiFetch(`/api/agent-runs/${r2.id}`, { token })).json;
    expect(d2.steps.some((s: any) => s.errorCode === 'INVALID_INPUT')).toBe(true);

    // 3. huge_limit (100000 -> capped at 50) + end_turn_direct
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'huge_limit' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_3', text: 'huge' }),
    });
    const r3 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 3 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(r3.status).toBe('finished');

    // 4. autoKickEnabled = true -> kick_user actually kicks external user!
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'kick_trigger_sender' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_bad_actor', text: 'spam!' }),
    });
    const r4 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 4 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(r4.status).toBe('finished');
    expect(gateway.stats.kickCalls).toBe(1);

    // 5. infinite_loop -> stops cleanly with budget_exhausted at step 12
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'infinite_loop' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_loop', text: 'loop' }),
    });
    const r5 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 5 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(r5.status).toBe('failed');
    expect(r5.endReason).toBe('budget_exhausted');
    const d5 = (await apiFetch(`/api/agent-runs/${r5.id}`, { token })).json;
    expect(d5.steps).toHaveLength(12);

    // 6. slow_timeout -> 3x TURN_TIMEOUT -> protocol_errors
    await fetch(`${agentUrl}/admin/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: 'slow_timeout' }),
    });
    await fetch(`${gatewayUrl}/admin/inject-message`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ groupId: group.gatewayGroupId, senderPlatformUserId: 'ext_slow', text: 'slow' }),
    });
    const r6 = await waitFor(async () => {
      const runs = (await apiFetch(`/api/groups/${group.id}/agent-runs`, { token })).json;
      return runs.length >= 6 && runs[0].status !== 'running' ? runs[0] : null;
    });
    expect(r6.status).toBe('failed');
    expect(r6.endReason).toBe('protocol_errors');
    const d6 = (await apiFetch(`/api/agent-runs/${r6.id}`, { token })).json;
    expect(d6.steps[0].errorCode).toBe('TURN_TIMEOUT');
  });

  it('B1: sequence skips missing role with timestamp and defers rate_limited account without skipping', async () => {
    const { token, group } = await setupGroup('acc-1', ['acc-2']);
    // Note: acc-2 is 'admin' and acc-1 is 'creator'. There is NO 'member' account in this group!
    // Also rate-limit acc-2 for 2 seconds so step 1 (admin) must defer rather than skip.
    await fetch(`${gatewayUrl}/admin/faults`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        nextSendFaults: [{ accountId: 'acc-2', type: 'RATE_LIMITED', retryAfterSeconds: 2 }],
      }),
    });
    await apiFetch(`/api/groups/${group.id}/send`, {
      method: 'POST',
      token,
      body: JSON.stringify({ accountId: 'acc-2', text: 'trigger 429' }),
    });
    await waitFor(async () => {
      const accs = (await apiFetch('/api/accounts', { token })).json;
      return accs.find((a: any) => a.id === 'acc-2')?.status === 'rate_limited';
    });
    // Disconnect acc-1 so acc-2 is the ONLY admin/creator candidate (and is rate_limited)
    await apiFetch('/api/accounts/acc-1/transition', {
      method: 'POST',
      token,
      body: JSON.stringify({ expectedFrom: 'online', to: 'disconnected' }),
    });

    const seq = await apiFetch('/api/sequences', {
      method: 'POST',
      token,
      body: JSON.stringify({
        name: 'Defer & Skip Sequence',
        steps: [
          { index: 1, accountRole: 'admin', text: 'Admin step {x}', delaySeconds: 0 },
          { index: 2, accountRole: 'member', text: 'Member step {x}', delaySeconds: 0 },
        ],
      }),
    });

    const startRes = await apiFetch(`/api/groups/${group.id}/sequence-runs`, {
      method: 'POST',
      token,
      body: JSON.stringify({ sequenceId: seq.json.id, vars: { x: '1' }, stepVars: {} }),
    });
    const runId = startRes.json.runId as string;

    // Step 1 must NOT be skipped during rate-limit cooldown; after cooldown expires, step 1 sends and step 2 skips!
    const finished = await waitFor(async () => {
      const r = await apiFetch(`/api/sequence-runs/${runId}`, { token });
      return r.json.status === 'finished' ? r.json : null;
    }, 8000);

    expect(finished.steps[0].status).toBe('sent');
    expect(finished.steps[1].status).toBe('skipped');
    expect(finished.steps[1].sentAt).toBeTruthy();
  });
});
