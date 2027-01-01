import { MOCK_TOKEN } from './support/fixtures';
import { expect, isMockMode, seedSession, test } from './support/test';

test('窄屏从主导航查看中继图表、详情和规则', async ({ page, mockApi }) => {
  test.skip(!isMockMode(), '需要 mock 模式');
  expect(mockApi).toBeTruthy();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.route('**/api/v1/relays', (route) => route.fulfill({ json: { items: [{
    node_key: 'relay-hk', name: '香港中继', country: 'HK', state: 'healthy', latency_ms: 42,
    usage_count: 175, active_connections: 2, landing_count: 1, landing_keys: ['landing-west'],
  }] } }));
  await seedSession(page, MOCK_TOKEN);
  await page.goto('/settings');
  await page.getByRole('navigation', { name: '主导航' }).getByRole('link', { name: '中继节点' }).click();
  await expect(page).toHaveURL(/\/relays$/);
  const chart = page.getByRole('region', { name: '使用分布' });
  await expect(chart.getByText('175 次')).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await chart.getByRole('button', { name: /香港中继/ }).click();
  const drawer = page.getByRole('dialog', { name: '中继详情' });
  await expect(drawer.getByText('landing-west')).toBeVisible();
  await drawer.getByRole('button', { name: '关闭' }).click();
  await page.getByRole('button', { name: '筛选规则' }).click();
  const dialog = page.getByRole('dialog', { name: '中继筛选规则' });
  await dialog.getByRole('button', { name: '试算规则' }).click();
  await expect(dialog.getByRole('region', { name: '规则预览' })).toContainText('有 1 个满足延迟上限');
});
