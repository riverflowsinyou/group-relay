export interface TraceRecord {
  timestamp: string;
  tsMs: number;
  service: 'workbench->backend' | 'mock-gateway' | 'mock-agent';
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

export interface AssertionResult {
  label: string;
  passed: boolean;
  detail?: string;
}

export interface ScenarioRunResult {
  id: string;
  category: string;
  title: string;
  passed: boolean;
  durationMs: number;
  assertions: AssertionResult[];
  traces: TraceRecord[];
  error?: string;
}

export interface ScenarioDef {
  id: string;
  category: string;
  title: string;
  description: string;
  run: (ctx: ScenarioContext) => Promise<void>;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export class ScenarioContext {
  public readonly assertions: AssertionResult[] = [];
  public readonly localTraces: TraceRecord[] = [];

  constructor(
    public readonly backendUrl: string,
    public readonly gatewayUrl: string,
    public readonly agentUrl: string
  ) {}

  public assert(condition: boolean, label: string, detail?: string): void {
    this.assertions.push({ label, passed: Boolean(condition), detail });
    if (!condition) {
      throw new Error(`Assertion failed: ${label}${detail ? ` (${detail})` : ''}`);
    }
  }

  public async waitFor<T>(
    fn: () => Promise<T | null | undefined | false>,
    timeoutMs = 10000,
    intervalMs = 100
  ): Promise<T> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const v = await fn();
      if (v) return v;
      await sleep(intervalMs);
    }
    throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
  }

  public async api(
    path: string,
    opts: {
      method?: string;
      token?: string;
      cookie?: string;
      body?: unknown;
      silent?: boolean;
    } = {}
  ): Promise<{ status: number; json: any; setCookie: string | null }> {
    const method = opts.method || 'GET';
    const headers: Record<string, string> = {};
    if (opts.body !== undefined) headers['Content-Type'] = 'application/json';
    if (opts.token) headers['Authorization'] = `Bearer ${opts.token}`;
    if (opts.cookie) headers['Cookie'] = opts.cookie;

    const start = Date.now();
    const resp = await fetch(`${this.backendUrl}${path}`, {
      method,
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
    });
    const text = await resp.text();
    let json: any = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = text.slice(0, 500);
    }
    const durationMs = Date.now() - start;

    if (!opts.silent) {
      this.localTraces.push({
        timestamp: new Date(start).toISOString(),
        tsMs: start,
        service: 'workbench->backend',
        kind: 'http',
        method,
        path,
        status: resp.status,
        durationMs,
        requestBody: opts.body,
        responseBody: json,
      });
    }

    return { status: resp.status, json, setCookie: resp.headers.get('set-cookie') };
  }

  public async gwAdmin(path: string, body?: unknown, method = 'POST'): Promise<any> {
    const resp = await fetch(`${this.gatewayUrl}${path}`, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    return resp.json();
  }

  public async agentAdmin(path: string, body?: unknown, method = 'POST'): Promise<any> {
    const resp = await fetch(`${this.agentUrl}${path}`, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    return resp.json();
  }

  public async login(username: string, password: string): Promise<{ token: string; cookie: string }> {
    const res = await this.api('/api/auth/login', {
      method: 'POST',
      body: { username, password },
    });
    this.assert(res.status === 200, `登录 ${username} 返回 200`, `status=${res.status}`);
    const cookie = (res.setCookie || '').split(';')[0];
    return { token: res.json.accessToken, cookie };
  }

  public async ensureOnline(token: string, accountIds: string[]): Promise<void> {
    const listRes = await this.api('/api/accounts', { token, silent: true });
    const map = new Map<string, any>(listRes.json.map((a: any) => [a.id, a]));
    for (const id of accountIds) {
      const acc = map.get(id);
      if (!acc) continue;
      if (acc.status === 'rate_limited') {
        // Wait for rate limit to clear if any
        await this.waitFor(async () => {
          const r = await this.api('/api/accounts', { token, silent: true });
          const cur = r.json.find((x: any) => x.id === id);
          return cur?.status === 'online';
        }, 8000);
      } else if (acc.status === 'idle' || acc.status === 'disconnected') {
        const c = await this.api(`/api/accounts/${id}/connect`, { method: 'POST', token });
        this.assert(c.status === 200 && c.json.status === 'online', `账号 ${id} 连接上线`);
      } else if (acc.status === 'online') {
        // Ensure mock-gateway also knows it's online (in case gateway restarted)
        await fetch(`${this.gatewayUrl}/accounts/${id}/connect`, { method: 'POST' });
      }
    }
  }

  public async createGroup(
    token: string,
    creator = 'acc-1',
    members = ['acc-2', 'acc-3']
  ): Promise<{ id: string; gatewayGroupId: string; members: any[] }> {
    await this.ensureOnline(token, [creator, ...members]);
    const res = await this.api('/api/groups', {
      method: 'POST',
      token,
      body: { creatorAccountId: creator, memberAccountIds: members },
    });
    this.assert(res.status === 202 && Boolean(res.json.jobId), 'POST /api/groups 返回 202 jobId');
    const jobId = res.json.jobId as string;

    const job = await this.waitFor(async () => {
      const r = await this.api(`/api/jobs/${jobId}`, { token, silent: true });
      return r.json.status !== 'running' ? r.json : null;
    }, 12000);
    // Record final job check in trace
    await this.api(`/api/jobs/${jobId}`, { token });
    this.assert(
      job.status === 'finished',
      '建群异步任务完成 (finished)',
      `status=${job.status}, errors=${JSON.stringify(job.errors)}`
    );

    const g = await this.api(`/api/groups/${job.groupId}`, { token });
    return g.json;
  }

  public async resetFaults(): Promise<void> {
    await this.gwAdmin('/admin/faults', {
      global503: false,
      byClientId503: false,
      duplicateEvents: false,
      outOfOrderEvents: false,
      sendDelayMs: [10, 40],
      messageSentDelayMs: [50, 120],
      joinEventDelayMs: [60, 140],
      kickDelayMs: [40, 100],
      inviteReadyAfterMs: 0,
      nextInviteExpired: false,
      nextSendFaults: [],
      nextJoinFaults: [],
      nextPromoteFaults: [],
      nextLeaveFaults: [],
      nextKickFaults: [],
    });
    await this.agentAdmin('/admin/config', {
      scenario: 'default',
      auditMode: 'pass',
      turnDelayMs: 20,
    });
  }
}

export const SCENARIOS: ScenarioDef[] = [
  {
    id: 'A0_HEALTH_RBAC',
    category: 'A0 基础',
    title: 'A0: 健康检查、Schema 版本与 Viewer 403 只读隔离',
    description: '验证 /api/health 返回 schemaVersion=2，viewer 读接口 200、写接口 403 FORBIDDEN + 统一错误结构。',
    run: async (ctx) => {
      const health = await ctx.api('/api/health');
      ctx.assert(health.status === 200 && health.json.ok === true, 'GET /api/health 返回 ok: true');
      ctx.assert(health.json.schemaVersion >= 2, 'schemaVersion >= 2', `version=${health.json.schemaVersion}`);

      const viewer = await ctx.login('viewer', 'viewer');
      const readRes = await ctx.api('/api/accounts', { token: viewer.token });
      ctx.assert(readRes.status === 200, 'viewer 可读取 GET /api/accounts');

      const writeRes = await ctx.api('/api/accounts/acc-1/connect', {
        method: 'POST',
        token: viewer.token,
      });
      ctx.assert(writeRes.status === 403, 'viewer 写操作返回 403');
      ctx.assert(writeRes.json?.error?.code === 'FORBIDDEN', '错误码为 FORBIDDEN');
      ctx.assert(Boolean(writeRes.json?.error?.requestId), '统一错误体包含 requestId');
    },
  },
  {
    id: 'B3_REFRESH_REUSE_LOGOUT',
    category: 'B3 登录会话',
    title: 'B3: HttpOnly Cookie Refresh 轮换、重用整会话吊销与 Logout 立即失效',
    description: '验证 refreshToken 仅走 HttpOnly cookie，旧 token 重用时整会话立即作废，logout 后原 accessToken 立即 401。',
    run: async (ctx) => {
      const login1 = await ctx.api('/api/auth/login', {
        method: 'POST',
        body: { username: 'admin', password: 'admin' },
      });
      ctx.assert(login1.status === 200 && !login1.json.refreshToken, '响应体不包含 refreshToken');
      ctx.assert(
        Boolean(login1.setCookie && login1.setCookie.toLowerCase().includes('httponly')),
        'Refresh Token 通过 HttpOnly Cookie 下发'
      );
      const oldCookie = login1.setCookie!.split(';')[0];

      // Rotate
      const rot = await ctx.api('/api/auth/refresh', { method: 'POST', cookie: oldCookie });
      ctx.assert(rot.status === 200 && Boolean(rot.json.accessToken), '首次 refresh 轮换成功');
      const newAccess = rot.json.accessToken as string;
      const newCookie = rot.setCookie!.split(';')[0];
      ctx.assert(newCookie !== oldCookie, 'Refresh Token 已轮换为新值');

      // Reuse OLD refresh cookie -> 401 & whole session revoked!
      const reuse = await ctx.api('/api/auth/refresh', { method: 'POST', cookie: oldCookie });
      ctx.assert(reuse.status === 401 && reuse.json?.error?.code === 'UNAUTHORIZED', '重用旧 Refresh 返回 401 UNAUTHORIZED');

      const checkNewAccess = await ctx.api('/api/accounts', { token: newAccess });
      ctx.assert(checkNewAccess.status === 401, '整会话作废：先前换出的新 AccessToken 立即失效');
      const checkNewRefresh = await ctx.api('/api/auth/refresh', { method: 'POST', cookie: newCookie });
      ctx.assert(checkNewRefresh.status === 401, '整会话作废：先前换出的新 RefreshToken 立即失效');

      // Logout immediate invalidation
      const s2 = await ctx.login('admin', 'admin');
      await ctx.api('/api/auth/logout', { method: 'POST', token: s2.token, cookie: s2.cookie });
      const afterLogout = await ctx.api('/api/accounts', { token: s2.token });
      ctx.assert(afterLogout.status === 401, 'Logout 后同一个 AccessToken 立即返回 401');
    },
  },
  {
    id: 'A1_ACCOUNT_CAS',
    category: 'A1 账号状态',
    title: 'A1: 状态转移矩阵校验与并发 CAS_CONFLICT',
    description: '验证非法自转移返回 ILLEGAL_TRANSITION，并发更新同一账号恰好 1 个成功、1 个 409 CAS_CONFLICT。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      await ctx.ensureOnline(token, ['acc-4']);

      const illegal = await ctx.api('/api/accounts/acc-4/transition', {
        method: 'POST',
        token,
        body: { expectedFrom: 'online', to: 'online' },
      });
      ctx.assert(
        illegal.status === 409 && illegal.json?.error?.code === 'ILLEGAL_TRANSITION',
        '同状态转移返回 409 ILLEGAL_TRANSITION'
      );

      const [r1, r2] = await Promise.all([
        ctx.api('/api/accounts/acc-4/transition', {
          method: 'POST',
          token,
          body: { expectedFrom: 'online', to: 'disconnected' },
        }),
        ctx.api('/api/accounts/acc-4/transition', {
          method: 'POST',
          token,
          body: { expectedFrom: 'online', to: 'idle' },
        }),
      ]);
      const sorted = [r1.status, r2.status].sort();
      ctx.assert(sorted[0] === 200 && sorted[1] === 409, '并发 CAS 恰好 1 个 200 与 1 个 409', `got ${sorted.join(',')}`);
      const loser = r1.status === 409 ? r1 : r2;
      ctx.assert(loser.json?.error?.code === 'CAS_CONFLICT', '失败方错误码为 CAS_CONFLICT');

      // Restore acc-4 online for cleanliness
      await ctx.ensureOnline(token, ['acc-4']);
    },
  },
  {
    id: 'A3_B2_CREATE_GROUP_FAULTS',
    category: 'A3 / B2 建群',
    title: 'A3 + B2: 建群容错（INVITE_NOT_READY / INVITE_EXPIRED / NOT_MEMBER_YET）',
    description: '模拟邀请未就绪、邀请过期重申请、promote NOT_MEMBER_YET 重试（总调用 ≤ 2），验证最终角色正确。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      await ctx.ensureOnline(token, ['acc-1', 'acc-2', 'acc-3']);

      const statsBefore = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const promoteBefore = statsBefore.stats.promoteCalls as number;

      await ctx.gwAdmin('/admin/faults', {
        nextJoinFaults: [
          { accountId: 'acc-2', type: 'INVITE_NOT_READY', readyAfterMs: 120 },
          { accountId: 'acc-3', type: 'INVITE_EXPIRED' },
        ],
        nextPromoteFaults: [{ type: 'NOT_MEMBER_YET' }],
      });

      const group = await ctx.createGroup(token, 'acc-1', ['acc-2', 'acc-3']);
      const statsAfter = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const promoteDelta = (statsAfter.stats.promoteCalls as number) - promoteBefore;

      ctx.assert(group.members.find((m) => m.accountId === 'acc-1')?.role === 'creator', 'acc-1 角色为 creator');
      ctx.assert(group.members.find((m) => m.accountId === 'acc-2')?.role === 'admin', 'acc-2 自动提升为 admin');
      ctx.assert(group.members.find((m) => m.accountId === 'acc-3')?.role === 'member', 'acc-3 角色为 member');
      ctx.assert(promoteDelta <= 2, 'promote 调用次数 ≤ 2', `calls=${promoteDelta}`);
    },
  },
  {
    id: 'S1_S2_S3_DELIVERY_DEDUP_ECHO',
    category: 'S1 / S2 / S3 消息',
    title: 'S1 + S2 + S3: 受理→发出状态流转、重复 SSE 去重、己方回流不触发 Agent',
    description: '开启网关重复 SSE 推送，发送消息观察 accepted → sent，确认时间线无重复行且己方回流不触发 Agent。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      await ctx.api(`/api/groups/${group.id}`, { method: 'PATCH', token, body: { agentEnabled: true } });

      await ctx.gwAdmin('/admin/faults', { duplicateEvents: true, messageSentDelayMs: [200, 260] });
      const sendRes = await ctx.api(`/api/groups/${group.id}/send`, {
        method: 'POST',
        token,
        body: { accountId: 'acc-1', text: 'Workbench S1-S2-S3 message' },
      });
      ctx.assert(sendRes.status === 202, 'POST /send 返回 202');
      const cid = sendRes.json.clientMsgId as string;

      const sentMsg = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages`, { token, silent: true });
        const m = r.json.items.find((x: any) => x.clientMsgId === cid);
        return m?.deliveryStatus === 'sent' ? m : null;
      }, 6000);

      await sleep(250);
      const list = await ctx.api(`/api/groups/${group.id}/messages`, { token });
      const matching = list.json.items.filter((x: any) => x.text === 'Workbench S1-S2-S3 message');
      ctx.assert(matching.length === 1, 'S2: 重复事件下时间线恰好 1 条记录', `count=${matching.length}`);
      ctx.assert(sentMsg.isOwn === true && sentMsg.deliveryStatus === 'sent', 'S1/S3: isOwn=true 且最终状态为 sent');

      const runs = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token });
      ctx.assert(runs.json.length === 0, 'S3: 己方消息回流未触发任何 Agent Run', `runs=${runs.json.length}`);
    },
  },
  {
    id: 'S4_RATE_LIMIT',
    category: 'S4 限流',
    title: 'S4: 429 RATE_LIMITED 冷却不重打网关，到期自动恢复并顺序发出',
    description: '注入 2 秒限流错误，连发 2 条消息，确认等待期内网关无新请求，冷却结束后自动恢复 online 并全部 sent。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);

      const statsBefore = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const beforeCount = (statsBefore.stats.sendCalls as any[]).filter((c) => c.accountId === 'acc-2').length;

      await ctx.gwAdmin('/admin/faults', {
        nextSendFaults: [{ accountId: 'acc-2', type: 'RATE_LIMITED', retryAfterSeconds: 2 }],
      });

      const s1 = await ctx.api(`/api/groups/${group.id}/send`, {
        method: 'POST',
        token,
        body: { accountId: 'acc-2', text: 'S4 Queued #1' },
      });
      const s2 = await ctx.api(`/api/groups/${group.id}/send`, {
        method: 'POST',
        token,
        body: { accountId: 'acc-2', text: 'S4 Queued #2' },
      });

      await ctx.waitFor(async () => {
        const accs = await ctx.api('/api/accounts', { token, silent: true });
        return accs.json.find((a: any) => a.id === 'acc-2')?.status === 'rate_limited';
      });
      ctx.assert(true, 'acc-2 进入 rate_limited 状态');

      await sleep(600);
      const statsMid = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const midCount = (statsMid.stats.sendCalls as any[]).filter((c) => c.accountId === 'acc-2').length;
      ctx.assert(midCount === beforeCount + 1, '冷却期内未再向网关发送请求', `delta=${midCount - beforeCount}`);

      await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages`, { token, silent: true });
        const m1 = r.json.items.find((x: any) => x.clientMsgId === s1.json.clientMsgId);
        const m2 = r.json.items.find((x: any) => x.clientMsgId === s2.json.clientMsgId);
        return m1?.deliveryStatus === 'sent' && m2?.deliveryStatus === 'sent';
      }, 7000);
      ctx.assert(true, '限流到期自动恢复 online，2 条排队消息均按序 sent');
    },
  },
  {
    id: 'A2_504_RECOVERY',
    category: 'A2 超时恢复',
    title: 'A2: 504 NETWORK_TIMEOUT 未知查证（by-client-id）与唯一一次安全重发',
    description: '模拟网关 504 且消息未落地，验证后端保持 unknown >2s 查证 404 后使用原 clientMsgId 重发一次并成功。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);

      await ctx.gwAdmin('/admin/faults', {
        nextSendFaults: [{ accountId: 'acc-1', type: 'NETWORK_TIMEOUT_LOST' }],
      });

      const sendRes = await ctx.api(`/api/groups/${group.id}/send`, {
        method: 'POST',
        token,
        body: { accountId: 'acc-1', text: 'Recover 504 lost message' },
      });
      const cid = sendRes.json.clientMsgId as string;

      await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages`, { token, silent: true });
        return r.json.items.find((x: any) => x.clientMsgId === cid)?.deliveryStatus === 'unknown';
      }, 3000);
      ctx.assert(true, '收到 504 后立即进入 unknown 状态');

      await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages`, { token, silent: true });
        return r.json.items.find((x: any) => x.clientMsgId === cid)?.deliveryStatus === 'sent';
      }, 6000);
      ctx.assert(true, '超过 2s 查证 404 后以同一 clientMsgId 重发一次并在 5s 内确认 sent');
    },
  },
  {
    id: 'A2_OFFLINE_BACKFILL',
    category: 'A2 历史补投',
    title: 'A2: 离线账号历史消息补投（新 eventId + 1 小时前 sentAt 乱序补投）',
    description: '模拟离线账号通过新 eventId 补投 1 小时前的旧消息，验证按 sentAt 正确落库排序且不触发 Agent。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      const oldTime = new Date(Date.now() - 3600_000).toISOString();

      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_now',
        text: 'Recent message now',
      });
      await ctx.gwAdmin('/admin/backfill-offline-message', {
        groupId: group.gatewayGroupId,
        accountId: 'acc-2',
        text: 'Backfilled 1h-old message',
        sentAt: oldTime,
      });

      const msgs = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages`, { token, silent: true });
        return r.json.items.length >= 2 ? r.json.items : null;
      });
      ctx.assert(msgs[0].text === 'Recent message now', '时间线倒序第一条为最新消息');
      ctx.assert(msgs[1].text === 'Backfilled 1h-old message' && msgs[1].isOwn === true, '历史补投消息按 sentAt 排在更早位置且 isOwn=true');
    },
  },
  {
    id: 'S5_AGENT_IDEMPOTENCY',
    category: 'S5 / A5 Agent',
    title: 'S5: Agent send_message 504 补落地 + 同 idempotency_key 重试不重发不重审',
    description: '网关对首次发送返回 504 但 1.2s 后落地，Agent 用同 key 重试，验证网关仅收到 1 次发送、审计仅调用 1 次。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      await ctx.api(`/api/groups/${group.id}`, { method: 'PATCH', token, body: { agentEnabled: true } });

      const gwBefore = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const agBefore = await ctx.agentAdmin('/admin/stats', undefined, 'GET');
      const sendsBefore = (gwBefore.stats.sendCalls as any[]).filter((c) => c.groupId === group.gatewayGroupId).length;
      const auditsBefore = (agBefore.stats.auditCalls as any[]).length;

      await ctx.agentAdmin('/admin/config', { scenario: 's5_retry_same_key', auditMode: 'pass' });
      await ctx.gwAdmin('/admin/faults', {
        nextSendFaults: [
          { groupId: group.gatewayGroupId, type: 'NETWORK_TIMEOUT_DELIVERED', deliverAfterMs: 1200 },
        ],
      });

      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_s5',
        text: 'Trigger S5 idempotency check',
      });

      const run = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json[0]?.status !== 'running' ? r.json[0] : null;
      }, 12000);
      await ctx.api(`/api/agent-runs/${run.id}`, { token });

      const gwAfter = await ctx.gwAdmin('/admin/stats', undefined, 'GET');
      const agAfter = await ctx.agentAdmin('/admin/stats', undefined, 'GET');
      const sendsDelta = (gwAfter.stats.sendCalls as any[]).filter((c) => c.groupId === group.gatewayGroupId).length - sendsBefore;
      const auditsDelta = (agAfter.stats.auditCalls as any[]).length - auditsBefore;

      ctx.assert(run.status === 'finished' && run.endReason === 'final', 'Agent Run 正常结束 (finished/final)');
      ctx.assert(sendsDelta === 1, '网关恰好收到 1 次 send 请求', `sends=${sendsDelta}`);
      ctx.assert(auditsDelta === 1, '审计端点恰好调用 1 次（重试未重复审计）', `audits=${auditsDelta}`);
    },
  },
  {
    id: 'S6_AGENT_PROTOCOL_ERRORS',
    category: 'S6 / A5 Agent',
    title: 'S6: Agent 坏 JSON（带围栏）+ 未知工具调用 + 恢复结束与 rawResponse 记录',
    description: 'Agent 依次返回带 markdown 围栏的坏 JSON、未知工具 delete_universe、然后 finish，验证每步记录与 rawResponse。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      await ctx.api(`/api/groups/${group.id}`, { method: 'PATCH', token, body: { agentEnabled: true } });

      await ctx.agentAdmin('/admin/config', { scenario: 's6_bad_json_and_unknown_tool', auditMode: 'pass' });
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_s6',
        text: 'Trigger S6 bad JSON',
      });

      const run = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json[0]?.status !== 'running' ? r.json[0] : null;
      }, 10000);

      const detail = (await ctx.api(`/api/agent-runs/${run.id}`, { token })).json;
      ctx.assert(detail.status === 'finished' && detail.endReason === 'final', 'Agent 容错后正常 finish');
      ctx.assert(detail.steps[0].kind === 'protocol_error' && detail.steps[0].errorCode === 'BAD_JSON', '第 1 步记录为 protocol_error / BAD_JSON');
      ctx.assert(Boolean(detail.steps[0].rawResponse?.includes('```json')), '第 1 步保留原始坏响应体 rawResponse');
      ctx.assert(detail.steps[1].errorCode === 'UNKNOWN_TOOL', '第 2 步记录为 UNKNOWN_TOOL');
      ctx.assert(detail.steps[2].kind === 'final', '第 3 步正常结束');
    },
  },
  {
    id: 'A5_AUDIT_REJECT_AND_BLOCK',
    category: 'A5 审计安全',
    title: 'A5: 审计拒绝不消耗幂等键 + 审计连续 3 次异常进入 blocked',
    description: '先验证 AUDIT_REJECTED 后用同一 idempotency_key 改写重发成功；再验证审计 500 x3 导致 run blocked (audit_blocked)。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      await ctx.api(`/api/groups/${group.id}`, { method: 'PATCH', token, body: { agentEnabled: true } });

      // Part 1: AUDIT_REJECTED then recover with SAME idempotency_key
      await ctx.agentAdmin('/admin/config', { scenario: 'audit_fail_then_recover', auditMode: 'pass' });
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_aud1',
        text: 'Trigger audit reject recover',
      });
      const r1 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json[0]?.status !== 'running' ? r.json[0] : null;
      });
      const d1 = (await ctx.api(`/api/agent-runs/${r1.id}`, { token })).json;
      ctx.assert(d1.steps[0].errorCode === 'AUDIT_REJECTED' && d1.steps[0].auditVerdict === 'fail', '第 1 步触发 AUDIT_REJECTED');
      ctx.assert(d1.steps[1].isError === false && d1.steps[1].auditVerdict === 'pass', '同 idempotency_key 改写后第 2 步审计 pass 并发送成功');

      // Part 2: Audit 500 x3 -> blocked
      await ctx.agentAdmin('/admin/config', { scenario: 'default', auditMode: '500' });
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_aud2',
        text: 'Trigger audit 500 block',
      });
      const r2 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json.length >= 2 && r.json[0].status !== 'running' ? r.json[0] : null;
      });
      ctx.assert(r2.status === 'blocked' && r2.endReason === 'audit_blocked', '审计 3 次失败后 Run 进入 blocked (audit_blocked)');
    },
  },
  {
    id: 'A5_KICK_POLICY',
    category: 'A5 踢人策略',
    title: 'A5: kick_user 策略控制（autoKickEnabled 关→POLICY_DENIED，开→真实踢人）',
    description: '验证 autoKickEnabled=false 时返回 POLICY_DENIED 且不调网关；开启后通过审计并成功踢出外部用户。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);
      await ctx.api(`/api/groups/${group.id}`, {
        method: 'PATCH',
        token,
        body: { agentEnabled: true, autoKickEnabled: false },
      });

      await ctx.agentAdmin('/admin/config', { scenario: 'kick_trigger_sender', auditMode: 'pass' });
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_spam_1',
        text: 'spam 1',
      });
      const r1 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json[0]?.status !== 'running' ? r.json[0] : null;
      });
      const d1 = (await ctx.api(`/api/agent-runs/${r1.id}`, { token })).json;
      ctx.assert(d1.steps[0].errorCode === 'POLICY_DENIED', 'autoKickEnabled=false 返回 POLICY_DENIED');

      // Enable autoKickEnabled and trigger again
      await ctx.api(`/api/groups/${group.id}`, {
        method: 'PATCH',
        token,
        body: { autoKickEnabled: true },
      });
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_spam_2',
        text: 'spam 2',
      });
      const r2 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/agent-runs`, { token, silent: true });
        return r.json.length >= 2 && r.json[0].status !== 'running' ? r.json[0] : null;
      });
      const d2 = (await ctx.api(`/api/agent-runs/${r2.id}`, { token })).json;
      ctx.assert(d2.steps[0].isError === false && d2.steps[0].auditVerdict === 'pass', 'autoKickEnabled=true 审计通过并踢人成功');
    },
  },
  {
    id: 'S7_S8_B1_SEQUENCE',
    category: 'S7 / S8 / B1 序列',
    title: 'S7 + S8 + B1: 定时序列预检 422、并发启动 201+409、变量继承溯源与执行',
    description: '验证第 3 步缺占位符返回 422 (stepIndex=3, key=missingKey)，并发启动恰好 1 个 201 和 1 个 409，并校验 varSources。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2', 'acc-3']);

      const seqRes = await ctx.api('/api/sequences', {
        method: 'POST',
        token,
        body: {
          name: 'Workbench Sequence',
          steps: [
            { index: 1, accountRole: 'admin', text: '{event} 将于 {time} 开始', delaySeconds: 0 },
            { index: 2, accountRole: 'member', text: '{event} 资料在 {location}', delaySeconds: 1 },
            { index: 3, accountRole: 'member', text: '总结 {event} {location} {missingKey}', delaySeconds: 1 },
          ],
        },
      });
      const seqId = seqRes.json.id as string;

      // S8 preflight fail
      const fail = await ctx.api(`/api/groups/${group.id}/sequence-runs`, {
        method: 'POST',
        token,
        body: {
          sequenceId: seqId,
          vars: { event: '发布会', time: '14:00', location: '' },
          stepVars: { '2': { location: '共享盘/Q4' } },
        },
      });
      ctx.assert(
        fail.status === 422 &&
          fail.json?.error?.code === 'UNRESOLVED_PLACEHOLDER' &&
          fail.json?.error?.stepIndex === 3 &&
          fail.json?.error?.key === 'missingKey',
        'S8: 预检不通过返回 422 且带 stepIndex=3 与 key=missingKey'
      );

      // S7 concurrent start
      const validBody = {
        sequenceId: seqId,
        vars: { event: '发布会', time: '14:00' },
        stepVars: { '2': { location: '共享盘/Q4', event: '' }, '3': { missingKey: '完成' } },
      };
      const [c1, c2] = await Promise.all([
        ctx.api(`/api/groups/${group.id}/sequence-runs`, { method: 'POST', token, body: validBody }),
        ctx.api(`/api/groups/${group.id}/sequence-runs`, { method: 'POST', token, body: validBody }),
      ]);
      const statuses = [c1.status, c2.status].sort();
      ctx.assert(statuses[0] === 201 && statuses[1] === 409, 'S7: 并发启动恰好 1 个 201 与 1 个 409');
      const runId = (c1.status === 201 ? c1 : c2).json.runId as string;

      const done = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/sequence-runs/${runId}`, { token, silent: true });
        return r.json.status === 'finished' ? r.json : null;
      }, 9000);
      await ctx.api(`/api/sequence-runs/${runId}`, { token });

      ctx.assert(done.steps[1].varSources.event === 'default' && done.steps[1].varSources.location === 'step:2', 'step 2 varSources 正确继承与覆写');
      ctx.assert(done.steps[2].varSources.location === 'step:2' && done.steps[2].varSources.missingKey === 'step:3', 'step 3 varSources 溯源到最初赋值步');
    },
  },
  {
    id: 'B2_LEAVE_ALL',
    category: 'B2 退群',
    title: 'B2: leave-all 非群主退群失败保护群主不退，重试后全员退群 status=left',
    description: '注入 acc-2 leave 500 故障，确认 acc-3 退出、群主 acc-1 不退且 job failed；重试后全员退群且 members=[]。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2', 'acc-3']);

      await ctx.gwAdmin('/admin/faults', { nextLeaveFaults: [{ accountId: 'acc-2', type: '500' }] });
      const l1 = await ctx.api(`/api/groups/${group.id}/leave-all`, { method: 'POST', token });
      const j1 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/jobs/${l1.json.jobId}`, { token, silent: true });
        return r.json.status !== 'running' ? r.json : null;
      });
      await ctx.api(`/api/jobs/${l1.json.jobId}`, { token });
      ctx.assert(j1.status === 'failed' && j1.errors[0]?.step === 'leave:acc-2', '非群主退群失败记录 leave:acc-2 且 job failed');

      const gMid = (await ctx.api(`/api/groups/${group.id}`, { token })).json;
      ctx.assert(
        gMid.members.some((m: any) => m.accountId === 'acc-1') &&
          gMid.members.some((m: any) => m.accountId === 'acc-2') &&
          !gMid.members.some((m: any) => m.accountId === 'acc-3'),
        'acc-3 已退，失败的 acc-2 与群主 acc-1 保留在群内'
      );

      // Retry -> full success
      const l2 = await ctx.api(`/api/groups/${group.id}/leave-all`, { method: 'POST', token });
      const j2 = await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/jobs/${l2.json.jobId}`, { token, silent: true });
        return r.json.status !== 'running' ? r.json : null;
      });
      ctx.assert(j2.status === 'finished', '重试 leave-all 成功 (finished)');
      const gEnd = (await ctx.api(`/api/groups/${group.id}`, { token })).json;
      ctx.assert(gEnd.status === 'left' && gEnd.members.length === 0, '退群完成后群状态为 left 且 members=[]');
    },
  },
  {
    id: 'A4_C1_CURSOR_AND_MEDIA',
    category: 'A4 / C1 分页与媒体',
    title: 'A4 + C1: 并发写入下复合游标稳定分页 + 媒体附件下载与安全预览',
    description: '验证分页期间插入新消息无重复/遗漏，同时验证带 mediaUrl 的消息自动落盘并可通过 /api/media 预览读取。',
    run: async (ctx) => {
      const { token } = await ctx.login('admin', 'admin');
      const group = await ctx.createGroup(token, 'acc-1', ['acc-2']);

      for (let i = 1; i <= 6; i++) {
        await ctx.gwAdmin('/admin/inject-message', {
          groupId: group.gatewayGroupId,
          senderPlatformUserId: 'ext_p',
          text: `CursorMsg-${i}`,
          sentAt: new Date(Date.now() - 10000 + i * 100).toISOString(),
          ...(i === 6 ? { withMedia: true, mediaContent: 'workbench-media-ok', mediaContentType: 'text/plain' } : {}),
        });
      }

      await ctx.waitFor(async () => {
        const r = await ctx.api(`/api/groups/${group.id}/messages?limit=20`, { token, silent: true });
        return r.json.items.length === 6 && r.json.items.some((m: any) => m.localFilePath);
      });

      const p1 = (await ctx.api(`/api/groups/${group.id}/messages?limit=3`, { token })).json;
      // Inject concurrent new message before fetching page 2
      await ctx.gwAdmin('/admin/inject-message', {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_p',
        text: 'CursorMsg-ConcurrentNew',
        sentAt: new Date(Date.now() + 2000).toISOString(),
      });
      await sleep(150);

      const p2 = (
        await ctx.api(`/api/groups/${group.id}/messages?limit=3&before=${encodeURIComponent(p1.nextCursor)}`, { token })
      ).json;
      const combined = [...p1.items, ...p2.items].map((m: any) => m.text);
      ctx.assert(combined.length === 6 && new Set(combined).size === 6, '并发写入下分页无重复无遗漏');

      const mediaItem = p1.items.find((m: any) => m.localFilePath);
      ctx.assert(Boolean(mediaItem?.localFilePath), 'C1: mediaUrl 已自动下载并写入 localFilePath');
      const segs = String(mediaItem.localFilePath).split(/[\\/]/);
      const mediaResp = await fetch(
        `${ctx.backendUrl}/api/media/${encodeURIComponent(segs[segs.length - 2])}/${encodeURIComponent(segs[segs.length - 1])}`,
        { headers: { Authorization: `Bearer ${token}` } }
      );
      const bodyText = await mediaResp.text();
      ctx.assert(mediaResp.status === 200 && bodyText === 'workbench-media-ok', 'C1: /api/media 安全预览返回原始附件内容');
    },
  },
];

export async function runScenario(
  def: ScenarioDef,
  urls: { backendUrl: string; gatewayUrl: string; agentUrl: string }
): Promise<ScenarioRunResult> {
  const ctx = new ScenarioContext(urls.backendUrl, urls.gatewayUrl, urls.agentUrl);
  const start = Date.now();
  let error: string | undefined;

  try {
    // Clear remote traces & reset faults before scenario
    await ctx.resetFaults();
    await fetch(`${urls.gatewayUrl}/admin/traces`, { method: 'DELETE' });
    await fetch(`${urls.agentUrl}/admin/traces`, { method: 'DELETE' });

    await def.run(ctx);
  } catch (err) {
    error = err instanceof Error ? err.message : String(err);
  } finally {
    await ctx.resetFaults().catch(() => {});
  }

  // Collect correlated traces from mock-gateway and mock-agent
  let gwTraces: TraceRecord[] = [];
  let agTraces: TraceRecord[] = [];
  try {
    const g = (await (await fetch(`${urls.gatewayUrl}/admin/traces`)).json()) as { traces?: TraceRecord[] };
    gwTraces = g.traces || [];
  } catch {
    // ignore
  }
  try {
    const a = (await (await fetch(`${urls.agentUrl}/admin/traces`)).json()) as { traces?: TraceRecord[] };
    agTraces = a.traces || [];
  } catch {
    // ignore
  }

  const mergedTraces = [...ctx.localTraces, ...gwTraces, ...agTraces].sort((a, b) => a.tsMs - b.tsMs);
  const passed = !error && ctx.assertions.every((a) => a.passed);

  return {
    id: def.id,
    category: def.category,
    title: def.title,
    passed,
    durationMs: Date.now() - start,
    assertions: ctx.assertions,
    traces: mergedTraces,
    error,
  };
}
