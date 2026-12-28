import {
  FIXTURE_TIME,
  MOCK_TOKEN,
  NODE_KEYS,
  accountFailoverFixture,
} from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

/** Ports page against the mocked entries/accounts API. Mock mode only. */
test.describe('端口页', () => {
  test.skip(!isMockMode(), '需要 mock 模式：取消 E2E_BASE_URL（可用 E2E_SERVER=preview）');

  test.beforeEach(async ({ page, mockApi }) => {
    expect(mockApi).toBeTruthy();
    await seedSession(page, MOCK_TOKEN);
    await page.goto('/ports');
  });

  test('新建条目并回显在列表', async ({ page }) => {
    await expect(page.getByRole('heading', { name: '端口条目', exact: true })).toBeVisible();
    const table = page.getByRole('table', { name: '端口条目列表' });
    await expect(table).toContainText('香港入口');

    await page.getByRole('button', { name: '新建条目', exact: true }).click();
    const dialog = page.getByRole('dialog', { name: '新建条目' });
    await expect(dialog).toBeVisible();
    await dialog.getByLabel('名称', { exact: true }).fill('测试入口');
    await dialog.getByLabel('监听地址', { exact: true }).fill('127.0.0.1');
    await dialog.getByLabel('端口', { exact: true }).fill('19090');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    await expect(page.getByText('条目「测试入口」已创建')).toBeVisible();
    await expect(table).toContainText('测试入口');
    await expect(table).toContainText('127.0.0.1:19090');
  });

  test('账号 reveal 与条目启停', async ({ page, mockApi }) => {
    await page.getByRole('button', { name: '管理 香港入口 的账号' }).click();
    const drawer = page.getByRole('dialog', { name: '账号管理 · 香港入口' });
    await expect(drawer).toBeVisible();
    await expect(drawer).toContainText('alice');

    // Account resources never contain the password; it only comes from reveal.
    await expect(drawer.getByText('s3cret-once')).toHaveCount(0);
    await drawer.getByRole('button', { name: '显示 alice 的密码' }).click();
    await expect(drawer.getByRole('textbox', { name: 'alice 的密码', exact: true })).toHaveValue('s3cret-once');
    await expect(drawer.getByText('仅显示一次，关闭后需重新获取')).toBeVisible();
    expect(mockApi.revealCount).toBe(1);

    await drawer.getByRole('button', { name: '关闭密码显示' }).click();
    await expect(drawer.getByRole('textbox', { name: 'alice 的密码', exact: true })).toHaveCount(0);
    await drawer.getByRole('button', { name: '关闭账号面板' }).click();

    // Toggle entry enabled -> PATCH with If-Match -> list refetched.
    const toggle = page.getByRole('checkbox', { name: '启用 香港入口' });
    await expect(toggle).toBeChecked();
    await toggle.click();
    await expect(page.getByText('条目「香港入口」已停用')).toBeVisible();
    await expect(toggle).not.toBeChecked();
  });

  test('从链路快捷创建端口：预填 mode=chain/chain_id 并按模式分组展示链路', async ({ page }) => {
    await page.goto('/ports?mode=chain&chain_id=3&intent=landing');
    const dialog = page.getByRole('dialog', { name: '新建条目' });
    await expect(dialog).toBeVisible();
    await expect(dialog.getByLabel('模式')).toHaveValue('chain');
    const chainSelect = dialog.getByLabel('链路');
    await expect(chainSelect).toHaveValue('3');
    await expect(chainSelect.locator('optgroup[label="节点链路优化（落地固定）"]')).toHaveCount(1);
    await expect(chainSelect.locator('optgroup[label="整路径自动（末跳可变）"]')).toHaveCount(1);
    await expect(chainSelect.locator('optgroup[label="固定路径"]')).toHaveCount(1);
    await expect(chainSelect.locator('option[value="3"]')).toContainText('落地固定：nk_healthy');
    await expect(dialog).toContainText('已从链路快捷流程预填链路 #3');

    await dialog.getByLabel('名称', { exact: true }).fill('固定落地端口');
    await dialog.getByLabel('端口', { exact: true }).fill('19091');
    await dialog.getByRole('button', { name: '保存', exact: true }).click();

    await expect(page.getByText('条目「固定落地端口」已创建')).toBeVisible();
    const table = page.getByRole('table', { name: '端口条目列表' });
    const row = table.getByRole('row').filter({ hasText: '固定落地端口' });
    await expect(row).toContainText('节点优化链路（#3）');
    await expect(row).toContainText('节点链路优化');
    await expect(row).toContainText('落地固定：nk_healthy');
  });

  test('整路径自动链快捷创建最快代理端口', async ({ page }) => {
    await page.goto('/ports?mode=chain&chain_id=2&intent=fastest');
    const dialog = page.getByRole('dialog', { name: '新建条目' });
    await expect(dialog).toBeVisible();
    await expect(dialog.getByLabel('模式')).toHaveValue('chain');
    const chainSelect = dialog.getByLabel('链路');
    await expect(chainSelect).toHaveValue('2');
    await expect(chainSelect.locator('option[value="2"]')).toContainText('整路径自动');
    await expect(dialog).toContainText('整路径自动 · 最快代理');
    await dialog.getByRole('button', { name: '取消', exact: true }).click();
  });

  test('账号表单只挑节点：选项带地区、延迟、质量，没有链路入口', async ({ page, mockApi }) => {
    mockApi.entries.push({
      ...mockApi.entries[0],
      id: 2,
      name: '指定入口',
      port: 18082,
      mode: 'specify',
      revision: 'e-specify',
    });
    await page.reload();
    await page.getByRole('button', { name: '管理 指定入口 的账号' }).click();
    const drawer = page.getByRole('dialog', { name: '账号管理 · 指定入口' });
    await expect(drawer).toBeVisible();
    await drawer.getByRole('button', { name: '新建账号' }).click();
    const form = drawer.getByRole('form', { name: '新建账号' });
    // 账号目标只有节点：旧的「节点/链路」下拉不见了。
    await expect(form.getByLabel('目标类型')).toHaveCount(0);
    await expect(form.getByLabel('目标链路')).toHaveCount(0);

    await form.getByRole('combobox', { name: '目标节点' }).click();
    const options = form
      .getByRole('listbox', { name: '目标节点选项' })
      .getByRole('option');
    const healthy = options.filter({ hasText: '节点-健康' });
    await expect(healthy).toContainText('HK');
    await expect(healthy).toContainText('40 ms');
    await expect(healthy).toContainText('中转');
    const unmeasured = options.filter({ hasText: '节点-不可用' });
    await expect(unmeasured).toContainText('US');
    await expect(unmeasured).toContainText('未测速');
  });

  test('窄屏下点编辑就地展开账号表单，并在表单里换节点', async ({ page, mockApi }) => {
    mockApi.entries.push({
      ...mockApi.entries[0],
      id: 2,
      name: '指定入口',
      port: 18082,
      mode: 'specify',
      revision: 'e-specify',
    });
    // Four accounts: on a phone-sized drawer the last one sits below the fold,
    // which is exactly where "点编辑没有反应" used to happen — the form opened
    // at the top of the scroll container, off-screen.
    mockApi.accounts = ['u1', 'u2', 'u3', 'u4'].map((username, index) => ({
      id: index + 1,
      entry_id: 2,
      username,
      enabled: true,
      target: { kind: 'node', node_key: NODE_KEYS.healthy },
      revision: `a${index + 1}`,
    }));
    await page.setViewportSize({ width: 390, height: 560 });
    await page.reload();

    await page.getByRole('button', { name: '管理 指定入口 的账号' }).click();
    const drawer = page.getByRole('dialog', { name: '账号管理 · 指定入口' });
    await expect(drawer).toBeVisible();

    const edit = drawer.getByRole('button', { name: '编辑账号 u4' });
    await edit.scrollIntoViewIfNeeded();
    await edit.click();
    const form = drawer.getByRole('form', { name: '编辑账号 u4' });
    await expect(form).toBeVisible();
    await expect(form).toBeInViewport({ ratio: 0.5 });

    // The node is adjustable right here: search, pick, save.
    const picker = form.getByRole('combobox', { name: '目标节点' });
    await picker.click();
    await form
      .getByRole('listbox', { name: '目标节点选项' })
      .getByRole('option')
      .filter({ hasText: '节点-不可用' })
      .click();
    await expect(picker).toContainText('节点-不可用');
    await form.getByRole('button', { name: '保存账号' }).click();
    await expect(drawer.getByText('账号 u4 已更新')).toBeVisible();
    await expect(drawer.getByRole('listitem').last()).toContainText('节点-不可用');
  });

  test('specify 端口显示合格落地池、出口占用、服务证据与自动换绑预览', async ({
    page,
    mockApi,
  }) => {
    mockApi.entries.push({
      ...mockApi.entries[0],
      id: 2,
      name: '指定入口',
      port: 18082,
      mode: 'specify',
      revision: 'e-specify',
      filter: {
        ...mockApi.entries[0].filter,
        required_services: ['openai'],
      },
      failover: { rank_by: 'latency', minimize_reuse: true },
    });
    mockApi.accounts = [
      {
        id: 1,
        entry_id: 2,
        username: 'alice',
        enabled: true,
        target: { kind: 'node', node_key: NODE_KEYS.healthy },
        revision: 'a1',
      },
    ];
    await page.reload();

    const table = page.getByRole('table', { name: '端口条目列表' });
    const entryRow = table.getByRole('row').filter({ hasText: '指定入口' });
    await expect(entryRow).toContainText('自动换绑：延迟优先 · 分散出口');
    await expect(entryRow).toContainText('服务 OpenAI');

    await page
      .getByRole('button', { name: '查看 指定入口 的候选节点' })
      .click();
    const drawer = page.getByRole('dialog', { name: '候选节点 · 指定入口' });
    await expect(drawer).toBeVisible();
    await expect(drawer).toContainText(
      '3 个候选节点 · 1 个已知独立出口 · 2 个出口待确认',
    );
    const pool = drawer.getByRole('table', { name: '指定端口候选池' });
    const healthyRow = pool
      .getByRole('row')
      .filter({ hasText: '节点-健康' });
    await expect(healthyRow).toContainText('#1');
    await expect(healthyRow).toContainText('40 ms');
    await expect(healthyRow).toContainText('中转');
    await expect(healthyRow).toContainText('203.0.113.10');
    await expect(healthyRow).toContainText('1 个账号占用');
    await expect(healthyRow).toContainText('OpenAI 通过');
    await expect(healthyRow).toContainText('合格');
    // The last two nodes have no measured exit yet.
    await expect(pool.getByRole('row').filter({ hasText: '节点-未测速' }))
      .toContainText('待确认');

    await expect(drawer).toContainText(
      '自动换绑已启用：1 个账号（保持 1、换绑 0、超限等待 0、等待数据 0、不可用 0）',
    );
    await expect(drawer).toContainText('alice');
    await expect(drawer).toContainText('保持');
  });

  test('指定账号显示自动换绑证据，并可自动挑选节点', async ({ page, mockApi }) => {
    mockApi.entries.push({
      ...mockApi.entries[0],
      id: 2,
      name: '指定入口',
      port: 18082,
      mode: 'specify',
      revision: 'e-specify',
      failover: { rank_by: 'latency', minimize_reuse: true },
    });
    mockApi.accounts = [
      {
        id: 1,
        entry_id: 2,
        username: 'alice',
        enabled: true,
        target: { kind: 'node', node_key: NODE_KEYS.healthy },
        revision: 'a1',
        failover: accountFailoverFixture({
          status: 'degraded',
          reason: 'latency_exceeded',
          detail: '等待替补',
          needs_retest: true,
          missing_evidence: ['service:openai', 'quality'],
          occupancy: 2,
          services: [
            {
              service: 'openai',
              status: 'fail',
              fresh: true,
              stale_reason: '',
              checked_at: FIXTURE_TIME,
            },
          ],
          last_switch: {
            old_node_key: NODE_KEYS.t3,
            new_node_key: NODE_KEYS.healthy,
            reason: 'replacement_selected',
            basis: 'latency=900>600',
            created_at: FIXTURE_TIME,
          },
        }),
      },
    ];
    await page.reload();

    await page.getByRole('button', { name: '管理 指定入口 的账号' }).click();
    const drawer = page.getByRole('dialog', { name: '账号管理 · 指定入口' });
    await expect(drawer).toBeVisible();
    await expect(drawer).toContainText('超限等待替补');
    await expect(drawer).toContainText('待复测');
    await expect(drawer).toContainText('缺少证据：服务 OpenAI、质量');
    await expect(drawer).toContainText('OpenAI 失败');
    await expect(drawer).toContainText('该出口已有 2 个账号');
    await expect(drawer).toContainText('上次换绑：');
    await expect(drawer).toContainText('已选出替补（replacement_selected）');
    await expect(drawer).toContainText('依据：latency=900>600');

    await drawer.getByRole('button', { name: '新建账号' }).click();
    const form = drawer.getByRole('form', { name: '新建账号' });
    await form.getByLabel('用户名', { exact: true }).fill('bob');
    await form.getByRole('button', { name: '自动挑选节点' }).click();
    await expect(
      drawer.getByText(/账号 bob 已创建，已自动分配到 节点-健康（nk_healthy）/),
    ).toBeVisible();
    await expect(drawer.getByRole('listitem').last()).toContainText('节点-健康');
    expect(
      mockApi.accounts.find((account) => account.username === 'bob')?.target,
    ).toEqual({ kind: 'node', node_key: NODE_KEYS.healthy });
  });
});
