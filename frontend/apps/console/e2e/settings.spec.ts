import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/** Settings page against the mocked settings API (If-Match + 412). Mock mode only. */
test.describe('设置页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
    await page.goto('/settings');
  });

  test('保存设置，412 冲突后重新加载', async ({ page, mockApi }) => {
    await expect(page.getByRole('heading', { name: '设置', exact: true })).toBeVisible();
    await expect(page.getByTestId('settings-revision')).toHaveText('rev-1');

    const input = page.locator('#setting-probe_concurrency');
    await expect(input).toHaveValue('8');

    // 1) Normal save: PATCH with If-Match "<rev-1>" -> rev-2
    await input.fill('16');
    await page.getByRole('button', { name: '保存更改', exact: true }).click();
    await expect(page.getByText('设置已保存（revision rev-2）。')).toBeVisible();
    await expect(page.getByTestId('settings-revision')).toHaveText('rev-2');

    // 2) Concurrent edit: backend answers 412 with the current revision.
    mockApi.failNextSettingsPatch = true;
    await input.fill('24');
    await page.getByRole('button', { name: '保存更改', exact: true }).click();
    await expect(
      page.getByText('设置已被其他操作修改（412），请重新加载最新设置后再保存。'),
    ).toBeVisible();

    // 3) Reload dismisses the draft and shows the latest server value.
    await page.getByRole('button', { name: '重新加载', exact: true }).click();
    await expect(page.getByTestId('settings-revision')).toHaveText('rev-2');
    await expect(input).toHaveValue('16');
  });
});
