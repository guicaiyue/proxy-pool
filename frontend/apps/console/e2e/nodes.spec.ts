import {
  MOCK_TOKEN,
  NODE_KEYS,
  nodeAccessCandidateFixture,
  nodeAccessFixture,
  unmeasuredNodeAccessHealth,
} from './support/fixtures';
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
    // Effective transit path latency first; the direct health baseline stays
    // visible separately.
    await expect(healthyRow).toContainText('40 ms');
    await expect(healthyRow).toContainText('中转');
    await expect(healthyRow).toContainText('直连基线 88 ms');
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

  test('打开节点详情并加载出口画像、质量分层、自动路径优化与显式链路优化区块', async ({ page }) => {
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

    // Automatic path optimization: no explicit chain is needed to see the path
    // a new connection uses, the direct baseline and the gain.
    const accessSection = dialog.getByTestId('node-access-section');
    await expect(accessSection).toContainText('自动路径优化');
    await expect(accessSection).toContainText('普通端口按落地节点自动选择路径');
    await expect(accessSection.getByTestId('node-access-state')).toHaveText('已优化');
    await expect(accessSection.getByTestId('node-access-reason')).toContainText(
      '中转快于直连',
    );
    await expect(accessSection.getByTestId('node-access-current-path')).toHaveText(
      'nk_unknown → nk_healthy',
    );
    await expect(accessSection.getByTestId('node-access-direct-latency')).toHaveText(
      '280 ms',
    );
    await expect(accessSection.getByTestId('node-access-current-latency')).toHaveText(
      '40 ms',
    );
    await expect(accessSection.getByTestId('node-access-gain')).toHaveText(
      '节省 240 ms · 86%',
    );
    await expect(
      accessSection.locator('[data-access-candidate="node-4-1"]'),
    ).toContainText('当前选中');
    await expect(
      accessSection.locator('[data-access-candidate="node-4-1"]'),
    ).toContainText('EWMA 40 ms · P95 44 ms');
    const unmeasuredCandidate = accessSection.locator(
      '[data-access-candidate="node-4-2"]',
    );
    await expect(unmeasuredCandidate).toContainText('未测');
    await expect(unmeasuredCandidate).not.toContainText('0 ms');

    // Manual measure submits a 202 operation, polls it and refreshes the view.
    await accessSection.getByTestId('node-access-measure-button').click();
    await expect(
      accessSection.getByTestId('node-access-measure-notice'),
    ).toContainText('测路径已完成', { timeout: 15_000 });

    // Explicit chains stay a separate, opt-in section. The managed chain
    // `node-access:nk_healthy` exists in the fixture but must not be listed.
    const chainsSection = dialog.locator('section', { hasText: '显式链路优化' });
    await expect(chainsSection).toContainText('显式链路优化');
    await expect(chainsSection).not.toContainText('node-access:nk_healthy');
    await expect(chainsSection).toContainText('节点优化链路');
    await expect(chainsSection).toContainText('当前前缀：');
    await expect(chainsSection).toContainText('候选数：');
    await expect(chainsSection).toContainText('候选刷新：');
    await expect(chainsSection.getByRole('button', { name: '刷新 节点优化链路 的候选' })).toBeVisible();
    await expect(chainsSection.getByRole('button', { name: '立即探测 节点优化链路' })).toBeVisible();
    await chainsSection.getByRole('button', { name: '立即探测 节点优化链路' }).click();
    await expect(chainsSection.getByText(/候选探测完成/)).toBeVisible({ timeout: 15_000 });
  });

  test('直连未测与不可用节点展示自动优化原因，显式链路空态提供创建入口', async ({ page }) => {
    await page.getByRole('button', { name: '查看 节点-未测速 详情' }).click();
    let dialog = page.getByRole('dialog', { name: '节点-未测速' });
    await expect(dialog).toBeVisible();

    // Direct is current while the transit candidate has never been measured.
    const unknownAccess = dialog.getByTestId('node-access-section');
    await expect(unknownAccess.getByTestId('node-access-state')).toHaveText('直连');
    await expect(unknownAccess.getByTestId('node-access-reason')).toContainText(
      '中转候选尚未测量，暂用直连',
    );
    await expect(unknownAccess.getByTestId('node-access-current-path')).toHaveText(
      '直连落地',
    );
    await expect(unknownAccess.getByTestId('node-access-gain')).toHaveText(
      '暂无可比数据',
    );
    const neverMeasured = unknownAccess.locator('[data-access-candidate="node-5-1"]');
    await expect(neverMeasured).toContainText('未测');
    await expect(neverMeasured).not.toContainText('0 ms');
    await expect(unknownAccess).not.toContainText('最快');

    const unknownChains = dialog.locator('section', { hasText: '显式链路优化' });
    await expect(unknownChains).toContainText(
      '普通端口已自动优化，无需创建链路；显式链路仅用于指定固定路径或高级用法。',
    );
    await expect(dialog.getByRole('link', { name: '创建链路优化' })).toHaveAttribute(
      'href',
      '/chains?mode=node&landing_node_key=nk_unknown',
    );
    await dialog.getByRole('button', { name: '关闭' }).click();

    await page.getByRole('button', { name: '查看 节点-不可用 详情' }).click();
    dialog = page.getByRole('dialog', { name: '节点-不可用' });
    await expect(dialog).toBeVisible();

    const t3Access = dialog.getByTestId('node-access-section');
    await expect(t3Access.getByTestId('node-access-state')).toHaveText('不可用');
    await expect(t3Access.getByTestId('node-access-reason')).toContainText(
      '落地节点直连不可用且无可用中转路径',
    );
    await expect(t3Access.getByTestId('node-access-direct-latency')).toHaveText(
      '直连不可用',
    );
    await expect(t3Access.getByTestId('node-access-current-path')).toHaveText(
      '不可用：无可用路径',
    );

    await expect(dialog).toContainText('节点不可用，优化不会切换到其他出口');
    await expect(dialog).toContainText('T3 暂停优化');
    await expect(dialog).toContainText('仅做恢复探测，暂停候选优化');
  });

  test('自动路径优化展示已停用与待构建状态', async ({ page, mockApi }) => {
    await page.getByRole('button', { name: '查看 节点-已停用 详情' }).click();
    let dialog = page.getByRole('dialog', { name: '节点-已停用' });
    await expect(dialog).toBeVisible();
    let access = dialog.getByTestId('node-access-section');
    await expect(access.getByTestId('node-access-state')).toHaveText('已停用');
    await expect(access.getByTestId('node-access-reason')).toContainText(
      '节点已停用，不参与自动路径优化',
    );
    await dialog.getByRole('button', { name: '关闭' }).click();

    // Engine rebuild in progress: candidates exist but no outbound tag is ready.
    mockApi.nodeAccess[NODE_KEYS.unknown] = nodeAccessFixture({
      node_key: NODE_KEYS.unknown,
      state: 'unmeasured',
      reason_code: 'pending_engine',
      detail: '引擎构建中，候选出站尚未就绪，暂按直连处理',
      demand: true,
      managed: true,
      chain_id: 5,
      chain_enabled: true,
      candidates_updated_at: null,
      current: null,
      direct: null,
      gain_ms: null,
      gain_percent: null,
      measured_at: null,
      candidates: [
        nodeAccessCandidateFixture({
          path_key: 'node-5-1',
          hops: [NODE_KEYS.healthy, NODE_KEYS.unknown],
          prefix: [NODE_KEYS.healthy],
          slot: 1,
          health: unmeasuredNodeAccessHealth(),
        }),
      ],
    });

    await page.getByRole('button', { name: '查看 节点-未测速 详情' }).click();
    dialog = page.getByRole('dialog', { name: '节点-未测速' });
    await expect(dialog).toBeVisible();
    access = dialog.getByTestId('node-access-section');
    await expect(access.getByTestId('node-access-state')).toHaveText('未测');
    await expect(access.getByTestId('node-access-reason')).toContainText(
      '引擎构建中，候选出站尚未就绪',
    );
    await expect(access.getByTestId('node-access-current-path')).toHaveText(
      '未测量（仍按直连）',
    );
    await expect(access.getByTestId('node-access-gain')).toHaveText('暂无可比数据');
    const pendingCandidate = access.locator('[data-access-candidate="node-5-1"]');
    await expect(pendingCandidate).toContainText('未测');
    await expect(pendingCandidate).not.toContainText('0 ms');
  });
});
