import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { afterEach, expect, it, vi } from 'vitest';
import type { components } from '@proxy-pool/api-client/schema';
import { server } from '../../shared/test-utils/server';
import { RelaysPage } from './RelaysPage';

vi.mock('../../shared/api/client', async () => {
  const { createApiClient } = await import('@proxy-pool/api-client');
  return { apiClient: createApiClient({ baseUrl: 'http://localhost', getToken: () => 'test-token', fetch: (request: Request) => globalThis.fetch(request) }) };
});

const overviewUrl = 'http://localhost/api/v1/relays';
const settingsUrl = 'http://localhost/api/v1/settings';
const items: components['schemas']['RelayItem'][] = [
  { node_key: 'node-hk', name: '香港 01', country: 'HK', state: 'healthy', latency_ms: 36, usage_count: 10, active_connections: 2, landing_count: 1, landing_keys: ['landing-a'] },
  { node_key: 'node-jp', name: '东京 02', country: 'JP', state: 'degraded', latency_ms: 50, usage_count: 18, active_connections: 0, landing_count: 0, landing_keys: [] },
];

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const user = userEvent.setup();
  render(<QueryClientProvider client={client}><RelaysPage /></QueryClientProvider>);
  return user;
}

afterEach(cleanup);

it('按实际使用次数绘图，支持筛选及打开中继详情', async () => {
  server.use(http.get(overviewUrl, () => HttpResponse.json({ items })));
  const user = renderPage();
  const chart = await screen.findByRole('region', { name: '使用分布' });
  expect(within(chart).getAllByRole('button')[0]).toHaveTextContent('东京 0218 次');
  await user.selectOptions(screen.getByLabelText('筛选地区'), ':HK');
  const table = screen.getByRole('table');
  expect(within(table).queryByText('东京 02')).not.toBeInTheDocument();
  await user.click(within(table).getByRole('button', { name: '香港 01' }));
  const drawer = await screen.findByRole('dialog', { name: '中继详情' });
  expect(within(drawer).getByText('landing-a')).toBeInTheDocument();
  expect(within(drawer).getByText('36 ms')).toBeInTheDocument();
  await user.keyboard('{Escape}');
  await user.type(screen.getByLabelText('搜索中继'), 'inexistent');
  expect(screen.getByText('没有符合条件的中继')).toBeInTheDocument();
});

it('首次加载失败可重试，区分空池与请求错误', async () => {
  let count = 0;
  server.use(http.get(overviewUrl, () => ++count === 1
    ? HttpResponse.json({ title: 'service down' }, { status: 500 })
    : HttpResponse.json({ items: [] })));
  const user = renderPage();
  expect(await screen.findByRole('alert')).toHaveTextContent('加载中继池失败');
  await user.click(screen.getByRole('button', { name: '重试' }));
  expect(await screen.findByText('中继池暂无节点')).toBeInTheDocument();
});

it('校验并试算草稿，仅 PATCH 实际修改字段和编辑时的 revision', async () => {
  const observePatch = vi.fn();
  server.use(
    http.get(overviewUrl, () => HttpResponse.json({ items })),
    http.get(settingsUrl, () => HttpResponse.json({ revision: 'r1' })),
    http.patch(settingsUrl, async ({ request }) => {
      observePatch(request.headers.get('If-Match'), await request.json());
      return HttpResponse.json({ revision: 'r2', relay_max_latency_ms: 50 });
    }),
  );
  const user = renderPage();
  await screen.findByRole('table');
  await user.click(screen.getByRole('button', { name: '筛选规则' }));
  const dialog = within(await screen.findByRole('dialog', { name: '中继筛选规则' }));
  const maxLatency = await dialog.findByLabelText(/中继准入延迟上限/);
  expect(maxLatency).toHaveValue(400);
  expect(dialog.getByLabelText(/优化触发延迟门槛/)).toHaveValue(700);
  await user.clear(maxLatency);
  await user.click(dialog.getByRole('button', { name: '试算规则' }));
  expect(dialog.getByRole('alert')).toHaveTextContent('1–60000 之间的整数');
  await user.type(maxLatency, '50');
  await user.click(dialog.getByRole('button', { name: '试算规则' }));
  expect(dialog.getByRole('region', { name: '规则预览' })).toHaveTextContent('有 1 个满足延迟上限');
  expect(observePatch).not.toHaveBeenCalled();
  await user.click(dialog.getByRole('button', { name: '保存规则' }));
  expect(await dialog.findByText('筛选规则已保存。')).toBeInTheDocument();
  expect(observePatch).toHaveBeenCalledExactlyOnceWith('"r1"', { relay_max_latency_ms: 50 });
});
