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
});
