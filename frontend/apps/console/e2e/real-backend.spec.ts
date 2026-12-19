import { adminToken, expect, isMockMode, test } from './support/test';

/**
 * Real-backend smoke tests. Only run when E2E_BASE_URL points at a started
 * proxy-pool service; all mock-mode specs are skipped in that mode.
 */
test.describe('真实后端冒烟', () => {
  test.skip(isMockMode(), '设置 E2E_BASE_URL 指向已启动的 proxy-pool 服务后运行');

  test('管理员 token 登录后概览与基础接口正常', async ({ page, request }) => {
    const token = adminToken();
    test.skip(!token, '真实后端模式需要设置 E2E_ADMIN_TOKEN');

    // Unauthenticated /readyz is public per contract.
    const ready = await request.get('/readyz');
    expect([200, 503]).toContain(ready.status());

    const status = await request.get('/api/v1/status', {
      headers: { Authorization: `Bearer ${token}` },
    });
    expect(status.status()).toBe(200);
    const body = (await status.json()) as { ok?: boolean; version?: string };
    expect(body.ok).toBe(true);
    expect(typeof body.version).toBe('string');

    await page.goto('/login');
    await page.getByLabel('管理员 token').fill(token!);
    await page.getByRole('button', { name: '登录', exact: true }).click();

    await expect(page).toHaveURL(/\/$/);
    await expect(page.getByRole('heading', { name: '概览', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '服务与健康', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '目录计数', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '监听器', exact: true })).toBeVisible();
  });
});
