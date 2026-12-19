import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/** Nodes page against the mocked snapshot + node-status API. Mock mode only. */
test.describe('节点页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
    await page.goto('/nodes');
  });

  test('列表展示节点与健康（unknown 显示未测速）与质量层级', async ({ page }) => {
    await expect(page.getByRole('heading', { name: '节点', exact: true })).toBeVisible();
    const table = page.getByRole('table', { name: '节点列表' });
    await expect(table).toBeVisible();

    const unknownRow = table.getByRole('row').filter({ hasText: '节点-未测速' });
    await expect(unknownRow).toContainText('未知');
    await expect(unknownRow).toContainText('未测速');
    await expect(unknownRow).toContainText('T2 普通');

    const healthyRow = table.getByRole('row').filter({ hasText: '节点-健康' });
    await expect(healthyRow).toContainText('健康');
    await expect(healthyRow).toContainText('88 ms');
    await expect(healthyRow).toContainText('203.0.113.10');
    await expect(healthyRow).toContainText('T1 高价值');
    await expect(healthyRow).toContainText('质量分 92.5');
    await expect(healthyRow).toContainText('纯度高、稳定性好');

    const badRow = table.getByRole('row').filter({ hasText: '节点-不可用' });
    await expect(badRow).toContainText('T3 不可用');
    await expect(badRow).toContainText('仅做恢复探测');

    // Missing quality fields degrade gracefully to 未评估.
    const disabledRow = table.getByRole('row').filter({ hasText: '节点-已停用' });
    await expect(disabledRow).toContainText('未评估');
  });

  test('按 tier 筛选与排序', async ({ page }) => {
    const table = page.getByRole('table', { name: '节点列表' });
    await expect(table).toContainText('节点-健康');

    await page.getByLabel('质量层级', { exact: true }).selectOption('1');
    await expect(table).toContainText('节点-健康');
    await expect(table).not.toContainText('节点-未测速');
    await expect(table).not.toContainText('节点-不可用');

    await page.getByRole('button', { name: '清除筛选' }).click();
    await page.getByLabel('质量层级', { exact: true }).selectOption('3');
    await expect(table).toContainText('节点-不可用');
    await expect(table).not.toContainText('节点-健康');

    await page.getByRole('button', { name: '清除筛选' }).click();
    await page.getByRole('button', { name: '按质量层级排序' }).click();
    const rowKeys = await table
      .locator('tbody tr')
      .evaluateAll((rows) => rows.map((row) => row.getAttribute('data-node-key')));
    expect(rowKeys[0]).toBe('nk_healthy');
    expect(rowKeys[rowKeys.length - 1]).toBe('nk_disabled');
  });

  test('打开节点详情并加载出口画像、质量分层与链路优化区块', async ({ page }) => {
    await page.getByRole('button', { name: '查看 节点-健康 详情' }).click();
    const dialog = page.getByRole('dialog', { name: '节点-健康' });
    await expect(dialog).toBeVisible();
    await expect(dialog.getByText('203.0.113.10', { exact: true })).toBeVisible();
    await expect(dialog.getByText('Example Transit', { exact: true })).toBeVisible();
    await expect(dialog.getByText('87 分', { exact: true })).toBeVisible();
    await expect(dialog.getByText('数据中心 ASN')).toBeVisible();
    await expect(dialog).toContainText('来源：节点画像');

    await expect(dialog).toContainText('质量分层');
    await expect(dialog).toContainText('T1 高价值');
    await expect(dialog).toContainText('92.5');
    await expect(dialog).toContainText('纯度高、稳定性好');
    await expect(dialog).toContainText('T1 高频');

    const chainsSection = dialog.locator('section', { hasText: '链路优化' });
    await expect(chainsSection).toContainText('节点优化链路');
    await expect(chainsSection).toContainText('当前前缀：');
    await expect(chainsSection).toContainText('候选数：');
    await expect(chainsSection).toContainText('候选刷新：');
    await expect(chainsSection.getByRole('button', { name: '刷新 节点优化链路 的候选' })).toBeVisible();
    await expect(chainsSection.getByRole('button', { name: '立即探测 节点优化链路' })).toBeVisible();
    await chainsSection.getByRole('button', { name: '立即探测 节点优化链路' }).click();
    await expect(chainsSection.getByText(/候选探测完成/)).toBeVisible({ timeout: 15_000 });
  });

  test('无链路优化的空态提供创建直达，不可用节点提示不换出口', async ({ page }) => {
    await page.getByRole('button', { name: '查看 节点-未测速 详情' }).click();
    let dialog = page.getByRole('dialog', { name: '节点-未测速' });
    await expect(dialog).toBeVisible();
    await expect(dialog.getByRole('link', { name: '创建链路优化' })).toHaveAttribute(
      'href',
      '/chains?mode=node&landing_node_key=nk_unknown',
    );
    await dialog.getByRole('button', { name: '关闭' }).click();

    await page.getByRole('button', { name: '查看 节点-不可用 详情' }).click();
    dialog = page.getByRole('dialog', { name: '节点-不可用' });
    await expect(dialog).toBeVisible();
    await expect(dialog).toContainText('节点不可用，优化不会切换到其他出口');
    await expect(dialog).toContainText('T3 暂停优化');
    await expect(dialog).toContainText('仅做恢复探测，暂停候选优化');
  });
});
