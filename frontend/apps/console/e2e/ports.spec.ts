import { MOCK_TOKEN, NODE_KEYS } from './support/fixtures';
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
    await expect(healthy).toContainText('88 ms');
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
});
