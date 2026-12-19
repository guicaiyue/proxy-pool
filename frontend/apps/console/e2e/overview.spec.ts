import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/**
 * Overview page against the mocked API: status + readiness + catalog snapshot
 * summary, engine state and listener table. Mock mode only.
 */
test.describe('概览页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
    await page.goto('/');
  });

  test('渲染 status 与 snapshot 摘要', async ({ page }) => {
    await expect(page.getByRole('heading', { name: '概览', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '服务与健康', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '引擎', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '目录计数', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '监听器', exact: true })).toBeVisible();

    // status: version + health counts
    await expect(page.getByText('1.2.3-e2e', { exact: true })).toBeVisible();
    await expect(page.getByText(/总 4 · healthy 1 · degraded 0 · down 1 · unknown 2 · stale 0/)).toBeVisible();

    // counts card (from status.counts)
    await expect(page.getByTestId('count-nodes').locator('dd')).toHaveText('4');
    await expect(page.getByTestId('count-entries').locator('dd')).toHaveText('1');
    await expect(page.getByTestId('count-sources').locator('dd')).toHaveText('2');

    // engine card (from status.engine)
    await expect(page.getByText('engine-hash-e2e', { exact: true })).toBeVisible();

    // snapshot: listener table + catalog revision
    await expect(page.getByText('catalog revision snap-1')).toBeVisible();
    await expect(page.getByText('香港入口', { exact: true })).toBeVisible();
    await expect(page.getByText('127.0.0.1:18080', { exact: true })).toBeVisible();
    await expect(page.getByText('运行中', { exact: true })).toBeVisible();
    await expect(page.getByText('快照生成于')).toBeVisible();
  });
});
