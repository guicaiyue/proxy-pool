import { MockApi } from './support/mock-api';
import { AUTH_STORAGE_KEY, adminToken, expect, isMockMode, test } from './support/test';

/**
 * Auth flow — runs in BOTH modes:
 * - mock mode: Auth/API responses come from support/mock-api.ts.
 * - real mode (E2E_BASE_URL): the same UI flow hits the live service; the
 *   valid-token case needs E2E_ADMIN_TOKEN and is skipped otherwise.
 */
test.describe('登录与鉴权', () => {
  let mockApi: MockApi | undefined;

  test.beforeEach(async ({ page }) => {
    mockApi = undefined;
    if (isMockMode()) {
      mockApi = new MockApi();
      await mockApi.install(page);
    }
  });

  test('未登录访问 / 重定向到 /login', async ({ page }) => {
    await page.goto('/');
    await expect(page).toHaveURL(/\/login(\?|$)/);
    await expect(page.getByRole('heading', { name: '登录控制台' })).toBeVisible();
    await expect(page.getByLabel('管理员 token')).toBeVisible();
  });

  test('粘贴无效 token 显示 401 problem 错误', async ({ page }) => {
    await page.goto('/login');
    await page.getByLabel('管理员 token').fill('definitely-invalid-token');
    await page.getByRole('button', { name: '登录', exact: true }).click();

    const alert = page.getByRole('alert');
    await expect(alert).toBeVisible();
    await expect(alert).toContainText('HTTP 401');
    await expect(alert).toContainText('code: unauthenticated');
    await expect(page).toHaveURL(/\/login/);

    // The rejected token must never be persisted.
    const stored = await page.evaluate(
      (key) => window.sessionStorage.getItem(key),
      AUTH_STORAGE_KEY,
    );
    expect(stored).toBeNull();
  });

  test('粘贴有效 token 进入概览', async ({ page }) => {
    const token = adminToken();
    test.skip(!token, '真实后端模式需要设置 E2E_ADMIN_TOKEN');

    await page.goto('/login');
    await page.getByLabel('管理员 token').fill(token!);
    await page.getByRole('button', { name: '登录', exact: true }).click();

    await expect(page).toHaveURL(/\/$/);
    await expect(page.getByRole('heading', { name: '概览' })).toBeVisible();

    const stored = await page.evaluate(
      (key) => window.sessionStorage.getItem(key),
      AUTH_STORAGE_KEY,
    );
    expect(stored).toBe(token);
    // The token must stay out of localStorage and the URL.
    const local = await page.evaluate(
      (key) => window.localStorage.getItem(key),
      AUTH_STORAGE_KEY,
    );
    expect(local).toBeNull();
    expect(page.url()).not.toContain(token!);
  });
});
