import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/** Sources page against the mocked sources/runs/operations API. Mock mode only. */
test.describe('来源页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
  });

  test('刷新来源 202 → 进度 → 完成', async ({ page }) => {
    await page.goto('/sources');
    await expect(page.getByRole('heading', { name: '来源', exact: true })).toBeVisible();

    const row = page.getByRole('row').filter({ hasText: 'Mock 订阅' });
    await expect(row).toBeVisible();
    await row.getByRole('button', { name: '刷新', exact: true }).click();

    // POST /sources/1/refresh returns 202 + Operation; the page polls it.
    await expect(page.getByText('刷新来源「Mock 订阅」')).toBeVisible();
    await expect(page.getByText('刷新「Mock 订阅」完成。')).toBeVisible({ timeout: 15_000 });
  });

  test('suspect 运行给出提示并可应用', async ({ page }) => {
    await page.goto('/sources/2');
    await expect(page.getByRole('heading', { name: 'Suspect 订阅', exact: true })).toBeVisible();

    const runRow = page.getByRole('row').filter({ hasText: '#21' });
    await expect(runRow).toContainText('疑似变更待处理');
    await runRow.getByRole('button', { name: '查看并处理' }).click();

    const detail = page.getByTestId('run-detail');
    await expect(detail).toContainText('该运行被标记为疑似变更（节点数可能骤降），尚未应用。');
    await page.getByRole('button', { name: '应用此运行' }).click();

    // POST .../approve returns 202 + Operation; terminal state shows the notice.
    await expect(page.getByText('应用运行 #21 已完成。')).toBeVisible({ timeout: 15_000 });
  });
});
