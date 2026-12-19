import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/** Chains page against the stateful mocked chains API. Mock mode only. */
test.describe('链路页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
  });

  test('三个 Tab、深链与列表模式徽标', async ({ page }) => {
    await page.goto('/chains');
    await expect(page.getByRole('heading', { name: '链路', exact: true })).toBeVisible();
    await expect(page.getByTestId('chains-summary')).toHaveText(
      '共 3 条链路 · 固定 1 · 自动 1 · 优化 1',
    );

    const fixedTab = page.getByRole('tab', { name: /固定路径/ });
    const autoTab = page.getByRole('tab', { name: /整路径自动/ });
    const nodeTab = page.getByRole('tab', { name: /节点链路优化/ });
    await expect(fixedTab).toHaveAttribute('aria-selected', 'true');

    const table = page.getByRole('table', { name: '链路列表' });
    await expect(table).toContainText('双跳链');
    await expect(table).not.toContainText('自动香港链路');

    const fixedRow = table.getByRole('row').filter({ hasText: '双跳链' });
    await expect(fixedRow).toContainText('固定');
    await expect(fixedRow.getByRole('button', { name: '查看 双跳链 的候选' })).toHaveCount(0);

    await autoTab.click();
    await expect(page).toHaveURL(/mode=auto/);
    await expect(autoTab).toHaveAttribute('aria-selected', 'true');
    const autoRow = table.getByRole('row').filter({ hasText: '自动香港链路' });
    await expect(autoRow).toContainText('自动');
    await expect(autoRow).toContainText('国家 HK');
    await expect(autoRow).toContainText('3');
    await expect(autoRow.getByRole('button', { name: '查看 自动香港链路 的候选' })).toBeVisible();
    await expect(autoRow.getByRole('link', { name: '为 自动香港链路 创建最快代理端口' })).toHaveAttribute(
      'href',
      '/ports?mode=chain&chain_id=2&intent=fastest',
    );

    await nodeTab.click();
    await expect(page).toHaveURL(/mode=node/);
    const nodeRow = table.getByRole('row').filter({ hasText: '节点优化链路' });
    await expect(nodeRow).toContainText('节点优化');
    await expect(nodeRow).toContainText('落地节点：');
    await expect(nodeRow).toContainText('nk_healthy');
    await expect(nodeRow).toContainText('（固定）');
    await expect(nodeRow).toContainText('当前路径：尚未选出候选');
    await expect(nodeRow).toContainText('中转过滤（仅作用于中转）');
    await expect(nodeRow.getByRole('button', { name: '查看 节点优化链路 的候选' })).toBeVisible();
    await expect(nodeRow.getByRole('link', { name: '为 节点优化链路 创建固定落地端口' })).toHaveAttribute(
      'href',
      '/ports?mode=chain&chain_id=3&intent=landing',
    );

    // Deep link reopens the node tab and its landing-prefill dialog.
    await page.goto('/chains?mode=node&landing_node_key=nk_healthy');
    await expect(page.getByRole('tab', { name: /节点链路优化/ })).toHaveAttribute(
      'aria-selected',
      'true',
    );
    const prefillDialog = page.getByRole('dialog', { name: '新建链路' });
    await expect(prefillDialog).toBeVisible();
    await expect(prefillDialog.getByLabel('模式')).toHaveValue('node');
    await expect(prefillDialog.getByLabel(/^落地节点/)).toHaveValue('nk_healthy');
    await prefillDialog.getByRole('button', { name: '取消', exact: true }).click();
  });

  test('新建自动链并回显在列表', async ({ page }) => {
    await page.goto('/chains');
    await expect(page.getByRole('heading', { name: '链路', exact: true })).toBeVisible();

    await page.getByRole('button', { name: '新建链路', exact: true }).click();
    const dialog = page.getByRole('dialog', { name: '新建链路' });
    await expect(dialog).toBeVisible();

    await dialog.getByLabel(/名称/).fill('自动日本链路');
    await dialog.getByLabel('模式').selectOption('auto');
    await dialog.getByLabel('国家/地区').fill('JP, HK');
    await dialog.getByLabel('协议').fill('vmess');
    await dialog.getByLabel('来源 ID').fill('1');
    await dialog.getByLabel('标签').fill('edge');
    await dialog.getByLabel('最少跳数').fill('1');
    await dialog.getByLabel('最多跳数').fill('3');
    await dialog.getByLabel('候选数上限').fill('6');
    await dialog.getByLabel('探测 URL').fill('https://probe.example/204');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    await expect(page.getByText('链路「自动日本链路」已创建。')).toBeVisible();
    await expect(page.getByTestId('chains-summary')).toHaveText(
      '共 4 条链路 · 固定 1 · 自动 2 · 优化 1',
    );
    const table = page.getByRole('table', { name: '链路列表' });
    const row = table.getByRole('row').filter({ hasText: '自动日本链路' });
    await expect(row).toContainText('自动');
    await expect(row).toContainText('国家 JP, HK · 协议 vmess · 来源 #1 · 标签 edge');
    await expect(row).toContainText('rev c3');
  });

  test('新建节点链路：落地必填/禁用不可选、中转过滤、跳数与候选上限', async ({ page }) => {
    await page.goto('/chains?mode=node');
    const table = page.getByRole('table', { name: '链路列表' });
    await expect(table).toContainText('节点优化链路');

    await page.getByRole('button', { name: '新建链路', exact: true }).click();
    const dialog = page.getByRole('dialog', { name: '新建链路' });
    await expect(dialog).toBeVisible();
    await expect(dialog.getByLabel('模式')).toHaveValue('node');
    await expect(dialog).toContainText('估算只决定候选顺序，实测才决定路径；优化只换中转，不改落地');
    await expect(dialog).toContainText('中转过滤：仅作用于中转，不作用于落地节点');

    const landing = dialog.getByLabel(/^落地节点/);
    await expect(landing.locator('option[value="nk_disabled"]')).toBeDisabled();
    await expect(landing.locator('option[value="nk_healthy"]')).toContainText('健康');
    await dialog.getByLabel('搜索落地节点').fill('健康');
    await expect(landing.locator('option:not([value=""])')).toHaveCount(1);
    await landing.selectOption('nk_healthy');

    await dialog.getByLabel(/名称/).fill('节点落地链路');
    await dialog.getByLabel('国家/地区').fill('JP');
    await dialog.getByLabel('最少跳数').fill('1');
    await dialog.getByLabel('最多跳数').fill('2');
    await expect(dialog.getByLabel('最少跳数')).toHaveAttribute('max', '4');
    await expect(dialog.getByLabel('候选数上限')).toHaveAttribute('max', '16');
    await expect(dialog).toContainText('总跳数含落地，1=直连');
    await expect(dialog).toContainText('候选预算');

    // Candidate limit above the node-chain range is rejected before submit.
    await dialog.getByLabel('候选数上限').fill('17');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();
    await expect(dialog.getByText('候选数上限必须在 2–16 之间')).toBeVisible();
    await dialog.getByLabel('候选数上限').fill('16');
    await dialog.getByLabel('探测 URL').fill('https://probe.example/204');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    await expect(page.getByText('链路「节点落地链路」已创建。')).toBeVisible();
    const row = table.getByRole('row').filter({ hasText: '节点落地链路' });
    await expect(row).toContainText('节点优化');
    await expect(row).toContainText('落地节点：');
    await expect(row).toContainText('nk_healthy');
    await expect(row).toContainText('（固定）');
    await expect(row).toContainText('国家 JP');

    // Edit: landing is read-only and the mode cannot be converted.
    await page.getByRole('button', { name: '编辑 节点落地链路' }).click();
    const editDialog = page.getByRole('dialog', { name: '编辑链路' });
    await expect(editDialog).toBeVisible();
    await expect(editDialog).toContainText('落地固定，需更换请新建链路。');
    await expect(editDialog.getByLabel('模式')).toBeDisabled();
    await expect(editDialog.getByLabel(/^落地节点/)).toHaveCount(0);
    await editDialog.getByRole('button', { name: '取消', exact: true }).click();
  });

  test('节点候选抽屉：固定落地高亮、未测/过期/跳过与刷新/探测', async ({ page }) => {
    await page.goto('/chains?mode=node');
    const table = page.getByRole('table', { name: '链路列表' });
    await expect(table).toContainText('节点优化链路');

    await page.getByRole('button', { name: '查看 节点优化链路 的候选' }).click();
    const drawer = page.getByRole('dialog', { name: '候选路径 · 节点优化链路' });
    await expect(drawer).toBeVisible();
    await expect(drawer.getByTestId('chain-landing-header')).toContainText('落地节点：');
    await expect(drawer.getByTestId('landing-node-key')).toHaveText('nk_healthy');
    await expect(drawer.getByTestId('chain-landing-header')).toContainText('（固定）');
    await expect(drawer.getByTestId('chain-landing-header')).toContainText('节点健康：');
    await expect(drawer.getByTestId('chain-landing-header')).toContainText('画像时间：');
    await expect(drawer).toContainText('候选刷新时间：');

    const rows = drawer.getByRole('row');
    const measuredRow = rows.filter({ hasText: '#0' });
    await expect(measuredRow).toContainText('215 ms');
    await expect(measuredRow.locator('[data-landing-hop="nk_healthy"]')).toHaveText('nk_healthy');

    const unmeasuredRow = rows.filter({ hasText: '#1' });
    await expect(unmeasuredRow).toContainText('未测（按先验排序）');
    await expect(unmeasuredRow).not.toContainText('0 ms');
    await expect(unmeasuredRow.locator('[data-landing-hop="nk_healthy"]')).toHaveText('nk_healthy');

    const staleRow = rows.filter({ hasText: '#2' });
    await expect(staleRow).toContainText('数据过期');
    await expect(staleRow).toContainText('上次探测：');

    const skippedRow = rows.filter({ hasText: '#3' });
    await expect(skippedRow).toContainText('探测跳过（引擎重建中）');
    await expect(skippedRow).not.toContainText('engine rebuilding');

    // Every candidate ends at the fixed landing node.
    const landingCells = drawer.locator('[data-landing-hop]');
    await expect(landingCells).toHaveCount(4);
    for (const cell of await landingCells.all()) {
      await expect(cell).toHaveText('nk_healthy');
    }

    // Refresh regenerates the candidate set without probing.
    await drawer.getByRole('button', { name: '刷新候选', exact: true }).click();
    await expect(drawer.getByText(/候选已刷新/)).toBeVisible({ timeout: 15_000 });
    await expect(drawer.getByRole('row')).toHaveCount(4); // header + 3 regenerated candidates

    // Probe all candidates updates candidate health and the selected path.
    await drawer.getByRole('button', { name: '探测全部候选', exact: true }).click();
    await expect(
      drawer.getByText('全部候选探测完成，候选健康与当前路径已刷新。'),
    ).toBeVisible({ timeout: 15_000 });
    await expect(drawer).toContainText('当前路径：nk_healthy');
  });

  test('候选抽屉展示实测/未测量与趋势，探测全部候选后刷新', async ({ page }) => {
    await page.goto('/chains?mode=auto');
    const table = page.getByRole('table', { name: '链路列表' });
    await expect(table).toContainText('自动香港链路');

    await page.getByRole('button', { name: '查看 自动香港链路 的候选' }).click();
    const drawer = page.getByRole('dialog', { name: '候选路径 · 自动香港链路' });
    await expect(drawer).toBeVisible();
    await expect(drawer).toContainText('当前路径：nk_healthy');

    // Measured candidate: sparkline rendered from recent_samples (with a danger failure point).
    const measuredRow = drawer.getByRole('row').filter({ hasText: 'nk_healthy' });
    await expect(measuredRow).toContainText('#0');
    await expect(measuredRow).toContainText('当前路径');
    await expect(measuredRow).toContainText('210 ms');
    await expect(measuredRow).toContainText('75%');
    await expect(
      measuredRow.getByRole('img', { name: '最近 4 次探测：成功 3，失败 1，最高 180 ms' }),
    ).toBeVisible();
    await expect(measuredRow.locator('circle.text-danger')).toHaveCount(1);

    // Unmeasured candidate: no latency may be shown as 0 ms and no chart is invented.
    const unmeasuredRow = drawer.getByRole('row').filter({ hasText: 'nk_unknown' });
    await expect(unmeasuredRow).toContainText('未测（按先验排序）');
    await expect(unmeasuredRow).toContainText('暂无趋势');
    await expect(unmeasuredRow).not.toContainText('0 ms');
    await expect(unmeasuredRow.getByRole('img')).toHaveCount(0);

    // Stale candidate keeps its stale badge and failure sample in the trend.
    const staleRow = drawer.getByRole('row').filter({ hasText: 'nk_stale_a' });
    await expect(staleRow).toContainText('数据过期');
    await expect(
      staleRow.getByRole('img', { name: '最近 3 次探测：成功 2，失败 1，最高 420 ms' }),
    ).toBeVisible();

    await drawer.getByRole('button', { name: '探测全部候选', exact: true }).click();
    await expect(
      drawer.getByText('全部候选探测完成，候选健康与当前路径已刷新。'),
    ).toBeVisible({ timeout: 15_000 });

    // The previously unmeasured candidate now has a real measured result + trend.
    const refreshedRow = drawer.getByRole('row').filter({ hasText: 'nk_unknown' });
    await expect(refreshedRow).not.toContainText('未测（按先验排序）');
    await expect(refreshedRow).toContainText('健康');
    await expect(refreshedRow).toContainText('265 ms');
    await expect(
      refreshedRow.getByRole('img', { name: '最近 1 次探测：成功 1，失败 0，最高 265 ms' }),
    ).toBeVisible();
    await expect(drawer).toContainText('当前路径：nk_healthy');
  });

  test('编辑使用 If-Match，412 冲突时提示并保留表单', async ({ page, mockApi }) => {
    await page.goto('/chains');
    const table = page.getByRole('table', { name: '链路列表' });
    await expect(table).toContainText('双跳链');

    await page.getByRole('button', { name: '编辑 双跳链' }).click();
    let dialog = page.getByRole('dialog', { name: '编辑链路' });
    await expect(dialog).toBeVisible();
    await dialog.getByLabel(/名称/).fill('双跳链改');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    await expect(page.getByText('链路「双跳链改」已更新。')).toBeVisible();
    await expect(table).toContainText('双跳链改');
    await expect(table).toContainText('rev c3');

    // Simulate a concurrent edit: the next PATCH is answered with 412 + current revision.
    mockApi.failNextChainPatch = true;
    await page.getByRole('button', { name: '编辑 双跳链改' }).click();
    dialog = page.getByRole('dialog', { name: '编辑链路' });
    await expect(dialog).toBeVisible();
    await dialog.getByLabel(/名称/).fill('冲突改名');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    const alert = dialog.getByRole('alert');
    await expect(alert).toContainText('已被其他操作修改（412 条件请求失败');
    await expect(alert).toContainText('当前 revision：c3');
    await expect(dialog).toBeVisible();

    await dialog.getByRole('button', { name: '取消', exact: true }).click();
    await expect(dialog).not.toBeVisible();
    await expect(table).toContainText('双跳链改');
    await expect(table).not.toContainText('冲突改名');
  });
});
