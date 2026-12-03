import { test, expect } from '@playwright/test';

const BACKEND_URL = process.env.E2E_BACKEND_URL || 'http://127.0.0.1:3000';
const GATEWAY_URL = process.env.E2E_GATEWAY_URL || 'http://127.0.0.1:4001';
const AGENT_URL = process.env.E2E_AGENT_URL || 'http://127.0.0.1:4002';

test.describe('Group Relay Console E2E (C3)', () => {
  test('viewer login sees no write buttons', async ({ page }) => {
    await page.goto('/login');
    await page.getByTestId('login-username').fill('viewer');
    await page.getByTestId('login-password').fill('viewer');
    await page.getByTestId('login-submit').click();

    await expect(page).toHaveURL(/\/accounts/);
    await expect(page.getByText('viewer (viewer)')).toBeVisible();
    // Viewer must NOT see write buttons
    await expect(page.getByRole('button', { name: '重连' })).toHaveCount(0);
    await expect(page.getByRole('button', { name: '标记离线' })).toHaveCount(0);
    await expect(page.getByRole('button', { name: '释放账号' })).toHaveCount(0);
  });

  test('admin login -> open group -> trigger external message -> view agent run steps', async ({
    page,
    request,
  }) => {
    // 1. Reset mock agent config to default
    await request.post(`${AGENT_URL}/admin/config`, { data: { scenario: 'default', auditMode: 'pass' } });

    // 2. Login via UI as admin
    await page.goto('/login');
    await page.getByTestId('login-username').fill('admin');
    await page.getByTestId('login-password').fill('admin');
    await page.getByTestId('login-submit').click();
    await expect(page).toHaveURL(/\/accounts/);

    // 3. Ensure acc-1 and acc-2 are connected via API (or UI) and create a group with agentEnabled=true
    const loginRes = await request.post(`${BACKEND_URL}/api/auth/login`, {
      data: { username: 'admin', password: 'admin' },
    });
    const { accessToken } = (await loginRes.json()) as { accessToken: string };
    const authHeaders = { Authorization: `Bearer ${accessToken}` };

    const accountsRes = await request.get(`${BACKEND_URL}/api/accounts`, { headers: authHeaders });
    const accounts = (await accountsRes.json()) as Array<{ id: string; status: string }>;
    for (const accId of ['acc-1', 'acc-2']) {
      const acc = accounts.find((a) => a.id === accId);
      if (acc && (acc.status === 'idle' || acc.status === 'disconnected')) {
        await request.post(`${BACKEND_URL}/api/accounts/${accId}/connect`, { headers: authHeaders });
      }
    }

    const createRes = await request.post(`${BACKEND_URL}/api/groups`, {
      headers: authHeaders,
      data: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] },
    });
    const { jobId } = (await createRes.json()) as { jobId: string };

    // Wait for create group job to finish
    let groupId = '';
    for (let i = 0; i < 40; i++) {
      const jobRes = await request.get(`${BACKEND_URL}/api/jobs/${jobId}`, { headers: authHeaders });
      const job = (await jobRes.json()) as { status: string; groupId: string | null };
      if (job.status === 'finished' && job.groupId) {
        groupId = job.groupId;
        break;
      }
      await page.waitForTimeout(150);
    }
    expect(groupId).toBeTruthy();

    // Enable Agent on group
    const patchRes = await request.patch(`${BACKEND_URL}/api/groups/${groupId}`, {
      headers: authHeaders,
      data: { agentEnabled: true },
    });
    const group = (await patchRes.json()) as { id: string; gatewayGroupId: string };

    // 4. Navigate to Groups -> Open Group Detail
    await page.getByRole('link', { name: '群组与消息' }).click();
    await expect(page.getByTestId(`open-group-${groupId}`)).toBeVisible();
    await page.getByTestId(`open-group-${groupId}`).click();
    await expect(page).toHaveURL(new RegExp(`/groups/${groupId}`));

    // 5. Inject an external user message into mock-gateway
    await request.post(`${GATEWAY_URL}/admin/inject-message`, {
      data: {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_e2e_user',
        text: 'Hello agent from Playwright E2E!',
      },
    });

    // 6. Wait for external message & agent auto-reply + agent run card to appear in real time
    await expect(page.getByText('Hello agent from Playwright E2E!')).toBeVisible({ timeout: 10000 });
    await expect(page.getByText(/Auto-reply: received/)).toBeVisible({ timeout: 10000 });

    const runLink = page.locator('[data-testid^="agent-run-link-"]').first();
    await expect(runLink).toBeVisible({ timeout: 10000 });
    await runLink.click();

    // 7. Verify Agent Run Detail page displays steps (get_recent_messages, send_message, finish)
    await expect(page).toHaveURL(/\/agent-runs\//);
    await expect(page.getByTestId('agent-run-status')).toHaveText('finished', { timeout: 10000 });
    const stepsTable = page.getByTestId('agent-steps-table');
    await expect(stepsTable).toContainText('get_recent_messages');
    await expect(stepsTable).toContainText('send_message');
    await expect(stepsTable).toContainText('finish');
    await expect(stepsTable).toContainText('pass');
  });

  test('sequences page: preflight failure shows stepIndex & key, preflight modal shows varSources and starts run', async ({
    page,
    request,
  }) => {
    await page.goto('/login');
    await page.getByTestId('login-username').fill('admin');
    await page.getByTestId('login-password').fill('admin');
    await page.getByTestId('login-submit').click();
    await expect(page).toHaveURL(/\/accounts/);

    // Ensure at least one group exists
    const loginRes = await request.post(`${BACKEND_URL}/api/auth/login`, {
      data: { username: 'admin', password: 'admin' },
    });
    const { accessToken } = (await loginRes.json()) as { accessToken: string };
    const authHeaders = { Authorization: `Bearer ${accessToken}` };

    const groupsRes = await request.get(`${BACKEND_URL}/api/groups`, { headers: authHeaders });
    const groups = (await groupsRes.json()) as Array<{ id: string; status: string }>;
    if (groups.filter((g) => g.status === 'active').length === 0) {
      const accountsRes = await request.get(`${BACKEND_URL}/api/accounts`, { headers: authHeaders });
      const accounts = (await accountsRes.json()) as Array<{ id: string; status: string }>;
      for (const accId of ['acc-1', 'acc-2', 'acc-3']) {
        const acc = accounts.find((a) => a.id === accId);
        if (acc && (acc.status === 'idle' || acc.status === 'disconnected')) {
          await request.post(`${BACKEND_URL}/api/accounts/${accId}/connect`, { headers: authHeaders });
        }
      }
      const createRes = await request.post(`${BACKEND_URL}/api/groups`, {
        headers: authHeaders,
        data: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2', 'acc-3'] },
      });
      const { jobId } = (await createRes.json()) as { jobId: string };
      for (let i = 0; i < 40; i++) {
        const jobRes = await request.get(`${BACKEND_URL}/api/jobs/${jobId}`, { headers: authHeaders });
        const job = (await jobRes.json()) as { status: string };
        if (job.status !== 'running') break;
        await page.waitForTimeout(150);
      }
    }

    await page.getByRole('link', { name: '定时序列' }).click();
    await expect(page).toHaveURL(/\/sequences/);

    // Explicitly select the seeded demo sequence by label so prior runs don't affect selection
    const seqSelect = page.locator('select').nth(1);
    await seqSelect.selectOption({ label: '活动开场通知序列 (2 步)' });

    // 1. Trigger preflight with missing vars -> shows UNRESOLVED_PLACEHOLDER with stepIndex & key
    await page.getByTestId('sequence-preflight-btn').click();
    await expect(page.getByTestId('preflight-error')).toContainText('UNRESOLVED_PLACEHOLDER');
    await expect(page.getByTestId('preflight-error')).toContainText('stepIndex: 1');

    // 2. Fill default vars and open preflight modal -> verify varSources and start run
    await page.getByPlaceholder('输入 event').fill('Q4发布会');
    await page.getByPlaceholder('输入 time').fill('15:00');
    await page.getByPlaceholder('输入 location').fill('共享盘/Q4');
    await page.getByTestId('sequence-preflight-btn').click();

    await expect(page.getByTestId('preflight-modal')).toBeVisible();
    await expect(page.getByTestId('preflight-modal')).toContainText('default');
    await page.getByTestId('sequence-start-confirm-btn').click();

    await expect(page.getByTestId('preflight-modal')).toHaveCount(0);
    await expect(page.getByText('Run ').first()).toBeVisible({ timeout: 5000 });
  });

  test('B3: concurrent 401 responses trigger exactly ONE /api/auth/refresh request', async ({
    page,
  }) => {
    await page.goto('/login');
    await page.getByTestId('login-username').fill('admin');
    await page.getByTestId('login-password').fill('admin');
    await page.getByTestId('login-submit').click();
    await expect(page).toHaveURL(/\/accounts/);

    let refreshCount = 0;
    let accounts401Once = true;
    let groups401Once = true;

    page.on('request', (req) => {
      if (req.url().endsWith('/api/auth/refresh') && req.method() === 'POST') {
        refreshCount++;
      }
    });

    await page.route('**/api/accounts', async (route) => {
      if (accounts401Once && route.request().method() === 'GET') {
        accounts401Once = false;
        await route.fulfill({
          status: 401,
          contentType: 'application/json',
          body: JSON.stringify({ error: { code: 'UNAUTHORIZED', message: 'Expired', requestId: 'r1' } }),
        });
        return;
      }
      await route.continue();
    });

    await page.route('**/api/groups', async (route) => {
      if (groups401Once && route.request().method() === 'GET') {
        groups401Once = false;
        await route.fulfill({
          status: 401,
          contentType: 'application/json',
          body: JSON.stringify({ error: { code: 'UNAUTHORIZED', message: 'Expired', requestId: 'r2' } }),
        });
        return;
      }
      await route.continue();
    });

    // Navigating to /groups fires GET /api/groups and GET /api/accounts concurrently!
    await page.getByRole('link', { name: '群组与消息' }).click();
    await expect(page.getByRole('heading', { name: '群组列表' })).toBeVisible({ timeout: 5000 });
    await page.waitForTimeout(300);

    expect(accounts401Once).toBe(false);
    expect(groups401Once).toBe(false);
    expect(refreshCount).toBe(1);
  });

  test('A4 + B4: load-older pagination without duplicates & WS reconnect catches up within 3s', async ({
    page,
    context,
    request,
  }) => {
    await page.goto('/login');
    await page.getByTestId('login-username').fill('admin');
    await page.getByTestId('login-password').fill('admin');
    await page.getByTestId('login-submit').click();
    await expect(page).toHaveURL(/\/accounts/);

    const loginRes = await request.post(`${BACKEND_URL}/api/auth/login`, {
      data: { username: 'admin', password: 'admin' },
    });
    const { accessToken } = (await loginRes.json()) as { accessToken: string };
    const authHeaders = { Authorization: `Bearer ${accessToken}` };

    const accountsRes = await request.get(`${BACKEND_URL}/api/accounts`, { headers: authHeaders });
    const accounts = (await accountsRes.json()) as Array<{ id: string; status: string }>;
    for (const accId of ['acc-1', 'acc-2']) {
      const acc = accounts.find((a) => a.id === accId);
      if (acc && (acc.status === 'idle' || acc.status === 'disconnected')) {
        await request.post(`${BACKEND_URL}/api/accounts/${accId}/connect`, { headers: authHeaders });
      }
    }

    const createRes = await request.post(`${BACKEND_URL}/api/groups`, {
      headers: authHeaders,
      data: { creatorAccountId: 'acc-1', memberAccountIds: ['acc-2'] },
    });
    const { jobId } = (await createRes.json()) as { jobId: string };
    let groupId = '';
    for (let i = 0; i < 40; i++) {
      const jobRes = await request.get(`${BACKEND_URL}/api/jobs/${jobId}`, { headers: authHeaders });
      const job = (await jobRes.json()) as { status: string; groupId: string | null };
      if (job.status === 'finished' && job.groupId) {
        groupId = job.groupId;
        break;
      }
      await page.waitForTimeout(150);
    }
    const groupRes = await request.get(`${BACKEND_URL}/api/groups/${groupId}`, { headers: authHeaders });
    const group = (await groupRes.json()) as { id: string; gatewayGroupId: string };

    // Inject 24 messages with deterministic ascending timestamps (agent is OFF by default)
    const baseTime = Date.now() - 60000;
    for (let i = 1; i <= 24; i++) {
      await request.post(`${GATEWAY_URL}/admin/inject-message`, {
        data: {
          groupId: group.gatewayGroupId,
          senderPlatformUserId: 'ext_hist',
          text: `HistMsg-${String(i).padStart(2, '0')}`,
          sentAt: new Date(baseTime + i * 100).toISOString(),
        },
      });
    }

    await page.goto(`/groups/${groupId}`);
    await expect(page.getByText('HistMsg-24')).toBeVisible({ timeout: 5000 });
    await expect(page.getByTestId('load-older-btn')).toBeVisible();

    // Concurrently inject 2 brand-new messages while user clicks "加载更早"
    await request.post(`${GATEWAY_URL}/admin/inject-message`, {
      data: {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_live',
        text: 'ConcurrentNew-01',
        sentAt: new Date(Date.now()).toISOString(),
      },
    });
    await page.getByTestId('load-older-btn').click();
    await expect(page.getByText('HistMsg-01')).toBeVisible({ timeout: 5000 });
    await expect(page.getByText('ConcurrentNew-01')).toBeVisible({ timeout: 5000 });

    // Ensure no duplicate rendering of HistMsg-05 or HistMsg-24
    await expect(page.getByText('HistMsg-05', { exact: true })).toHaveCount(1);
    await expect(page.getByText('HistMsg-24', { exact: true })).toHaveCount(1);

    // B4: Simulate client network drop -> inject message while offline -> restore -> must appear within 3s without dupes!
    await expect(page.getByText('WS: connected')).toBeVisible({ timeout: 5000 });
    await context.setOffline(true);
    await page.waitForTimeout(300);

    await request.post(`${GATEWAY_URL}/admin/inject-message`, {
      data: {
        groupId: group.gatewayGroupId,
        senderPlatformUserId: 'ext_offline',
        text: 'MissedWhileOffline-B4',
        sentAt: new Date(Date.now() + 500).toISOString(),
      },
    });

    await context.setOffline(false);
    await expect(page.getByText('MissedWhileOffline-B4', { exact: true })).toBeVisible({ timeout: 3000 });
    await expect(page.getByText('MissedWhileOffline-B4', { exact: true })).toHaveCount(1);
  });
});
