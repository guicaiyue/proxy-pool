import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ComponentType } from 'react';
import type { components } from '@proxy-pool/api-client';
import { mockHttp, problemFixture } from '@proxy-pool/api-client/mocks';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { server } from '../../../shared/test-utils/server';
import type { NodeRow } from '../model';

let NodeDetailDrawer!: ComponentType<{ node: NodeRow | null; onClose: () => void }>;

beforeAll(async () => {
  ({ NodeDetailDrawer } = await import('../components/NodeDetailDrawer'));
});

type NodeReachability = components['schemas']['NodeReachability'];
type Operation = components['schemas']['Operation'];

const CHECKED = '2026-12-18T05:00:00.000Z';

const notFoundProblem: components['schemas']['Problem'] = {
  ...problemFixture,
  status: 404,
  title: 'Not Found',
  code: 'not_found',
  detail: 'resource not found',
  trace_id: 'mock-trace-404',
};

const unavailableProblem: components['schemas']['Problem'] = {
  ...problemFixture,
  status: 503,
  title: 'Service Unavailable',
  code: 'target_unavailable',
  detail: 'node reachability is not available',
  trace_id: 'mock-trace-503',
};

function makeNode(overrides: Partial<NodeRow> & Pick<NodeRow, 'key' | 'name'>): NodeRow {
  return {
    protocol: 'vmess',
    server: 'example.com',
    port: 443,
    transport: { type: 'ws', path: '/ws', host: '', service_name: '' },
    security: { type: 'tls', sni: 'example.com' },
    sources: [{ source_id: 1, present: true }],
    country: 'JP',
    country_source: 'geoip',
    disabled: false,
    tags: [],
    note: '',
    first_seen_at: CHECKED,
    last_seen_at: CHECKED,
    revision: 'rev-1',
    health: {
      state: 'healthy',
      latency_ms: 120,
      checked_at: CHECKED,
      success_streak: 3,
      fail_streak: 0,
      last_error: '',
      stale: false,
      source: 'probe',
      cooldown_until: null,
    },
    profile: null,
    ...overrides,
  };
}

function reachabilityFixture(
  overrides: Partial<NodeReachability> = {},
): NodeReachability {
  return {
    node_key: 'nk_tokyo',
    checked_at: new Date().toISOString(),
    status: 'challenge',
    stale: false,
    stale_reason: null,
    items: [
      {
        target: 'openai',
        name: 'OpenAI',
        status: 'pass',
        http_status: 401,
        latency_ms: 182,
        message: '入口返回了预期的未认证响应',
        cf_ray: '8f2c1a3b4c5d001',
      },
      {
        target: 'anthropic',
        name: 'Anthropic',
        status: 'warn',
        http_status: 404,
        latency_ms: 213,
        message: '收到了 HTTP 响应，无法确认是否到达预期 API',
        cf_ray: null,
      },
      {
        target: 'gemini',
        name: 'Gemini',
        status: 'fail',
        http_status: 500,
        latency_ms: 246,
        message: '目标返回 5xx',
        cf_ray: null,
      },
      {
        target: 'grok',
        name: 'Grok',
        status: 'challenge',
        http_status: 403,
        latency_ms: 308,
        message: '响应中有明确的挑战标记',
        cf_ray: null,
      },
    ],
    ...overrides,
  };
}

function makeOperation(
  overrides: Partial<Operation> & Pick<Operation, 'id' | 'state'>,
): Operation {
  return {
    kind: 'node.reachability',
    progress: { done: 0, total: 4 },
    result: null,
    error: null,
    created_at: CHECKED,
    started_at: CHECKED,
    finished_at: null,
    ...overrides,
  };
}

function installBaseHandlers() {
  server.use(
    mockHttp.get('/api/v1/nodes/{key}/profile', ({ response }) =>
      response(404).json(notFoundProblem),
    ),
    mockHttp.get('/api/v1/chains', ({ response }) =>
      response(200).json({ items: [], next_cursor: null }),
    ),
  );
}

const activeClients: QueryClient[] = [];

function renderDrawer(node: NodeRow) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  activeClients.push(queryClient);
  const view = render(
    <QueryClientProvider client={queryClient}>
      <NodeDetailDrawer node={node} onClose={() => undefined} />
    </QueryClientProvider>,
  );
  function rerenderWith(nextNode: NodeRow) {
    view.rerender(
      <QueryClientProvider client={queryClient}>
        <NodeDetailDrawer node={nextNode} onClose={() => undefined} />
      </QueryClientProvider>,
    );
  }
  return { view, rerenderWith };
}

function reachabilitySection(): HTMLElement {
  return screen.getByRole('region', { name: 'AI 入口可达性' });
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
  vi.restoreAllMocks();
});

describe('NodeReachabilitySection', () => {
  it('runs the first check: POST with Idempotency-Key, polls the operation and refreshes the result', async () => {
    installBaseHandlers();
    const node = makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' });
    let resultCalls = 0;
    let postedKey: string | null = null;
    let idempotencyHeader: string | null = null;
    let postedBody: unknown = null;

    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        resultCalls += 1;
        if (params.key !== 'nk_tokyo') return response(404).json(notFoundProblem);
        // First read: never checked. After the operation completes: fresh rows.
        if (resultCalls === 1) return response(404).json(notFoundProblem);
        return response(200).json(reachabilityFixture());
      }),
      mockHttp.post(
        '/api/v1/nodes/{key}/reachability-check',
        async ({ request, params, response }) => {
          postedKey = params.key;
          idempotencyHeader = request.headers.get('Idempotency-Key');
          postedBody = await request.json();
          return response(202).json(makeOperation({ id: 'op-reach-1', state: 'running' }), {
            headers: { Location: '/api/v1/operations/op-reach-1' },
          });
        },
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ params, response }) => {
        if (params.id !== 'op-reach-1') return response(404).json(notFoundProblem);
        return response(200).json(
          makeOperation({
            id: 'op-reach-1',
            state: 'succeeded',
            progress: { done: 4, total: 4 },
            finished_at: CHECKED,
          }),
        );
      }),
    );

    const user = userEvent.setup();
    renderDrawer(node);

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(
      await within(section).findByText(/尚未检测/),
    ).toBeInTheDocument();
    const button = within(section).getByRole('button', { name: '检测 AI 入口' });
    await user.click(button);

    await waitFor(() => expect(postedKey).toBe('nk_tokyo'));
    expect(idempotencyHeader).toBeTruthy();
    expect(postedBody).toEqual({ force: false });

    // Result rows arrive after the operation reaches a terminal state.
    expect(await within(section).findByText('入口返回了预期的未认证响应')).toBeInTheDocument();
    expect(within(section).getByText(/共 4 项/)).toBeInTheDocument();
    expect(within(section).getByText(/符合预期 1/)).toBeInTheDocument();
    expect(within(section).getByText(/响应待确认 1/)).toBeInTheDocument();
    expect(within(section).getByText(/失败 1/)).toBeInTheDocument();
    expect(within(section).getByText(/遇到挑战 1/)).toBeInTheDocument();
    expect(within(section).getByText(/检测时间：/)).toBeInTheDocument();
    expect(within(section).getByText('401')).toBeInTheDocument();
    expect(within(section).getByText('182 ms')).toBeInTheDocument();
    expect(within(section).getByText('308 ms')).toBeInTheDocument();
    // Overall status is localized and severity-based (challenge wins).
    expect(
      within(section).getAllByText('遇到挑战').length,
    ).toBeGreaterThanOrEqual(2);
    // cf_ray stays behind the expandable detail row.
    expect(within(section).getByText('8f2c1a3b4c5d001')).toBeInTheDocument();
    expect(resultCalls).toBeGreaterThanOrEqual(2);
  });

  it('shows 尚未检测 for a 404 without reporting an error', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(404).json(notFoundProblem),
      ),
    );
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText(/尚未检测/)).toBeInTheDocument();
    expect(within(section).queryByRole('alert')).not.toBeInTheDocument();
    expect(
      within(section).getByRole('button', { name: '检测 AI 入口' }),
    ).toBeEnabled();
  });

  it('marks a result older than 600 seconds as 已过期，建议重测', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(200).json(
          reachabilityFixture({
            checked_at: new Date(Date.now() - 601_000).toISOString(),
          }),
        ),
      ),
    );
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('已过期，建议重测')).toBeInTheDocument();
    expect(
      within(section).getByRole('button', { name: '强制重测' }),
    ).toBeInTheDocument();
  });

  it('flags a stale result after the exit changed and offers a forced re-check even when fresh', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(200).json(
          reachabilityFixture({
            // Fresh enough that the 600s TTL has not expired; only `stale`
            // marks the exit change.
            checked_at: new Date().toISOString(),
            stale: true,
            stale_reason: 'exit_changed',
          }),
        ),
      ),
    );
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    const alert = await within(section).findByRole('alert');
    expect(alert).toHaveTextContent('出口信息已变化');
    expect(alert).toHaveTextContent('结果可能不再适用，建议重新检测');
    expect(alert).toHaveAttribute('title', 'stale_reason=exit_changed');
    // Not expired: no TTL tag, but the forced re-check is still offered.
    expect(within(section).queryByText('已过期，建议重测')).not.toBeInTheDocument();
    expect(
      within(section).getByRole('button', { name: '强制重测' }),
    ).toBeInTheDocument();
    // The stored rows stay visible next to the hint.
    expect(within(section).getByText('入口返回了预期的未认证响应')).toBeInTheDocument();
    expect(within(section).getByText(/检测时间：/)).toBeInTheDocument();
  });

  it('does not show the stale hint for a current result', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(200).json(reachabilityFixture({ stale: false, stale_reason: null })),
      ),
    );
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('入口返回了预期的未认证响应')).toBeInTheDocument();
    expect(within(section).queryByText(/出口信息已变化/)).not.toBeInTheDocument();
  });

  it('disables the buttons for a disabled node and keeps the last result', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(200).json(reachabilityFixture()),
      ),
    );
    renderDrawer(
      makeNode({ key: 'nk_tokyo', name: 'Tokyo 01', disabled: true }),
    );

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(
      await within(section).findByText(/节点已停用，无法发起检测/),
    ).toBeInTheDocument();
    expect(
      within(section).getByRole('button', { name: '检测 AI 入口' }),
    ).toBeDisabled();
    expect(within(section).getByRole('button', { name: '强制重测' })).toBeDisabled();
    // Previous results are still readable.
    expect(within(section).getByText('入口返回了预期的未认证响应')).toBeInTheDocument();
    expect(within(section).getByText(/检测时间：/)).toBeInTheDocument();
  });

  it('keeps the last valid result and reports the failed attempt separately', async () => {
    installBaseHandlers();
    const previous = reachabilityFixture({
      status: 'pass',
      checked_at: '2026-12-18T04:00:00.000Z',
      items: [
        {
          target: 'openai',
          name: 'OpenAI',
          status: 'pass',
          http_status: 401,
          latency_ms: 150,
          message: '上一次有效结果',
          cf_ray: null,
        },
      ],
    });
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(200).json(previous),
      ),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id: 'op-reach-2', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-reach-2' },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          makeOperation({
            id: 'op-reach-2',
            state: 'failed',
            finished_at: CHECKED,
            error: { code: 'target_unavailable', detail: 'engine outbound missing' },
          }),
        ),
      ),
    );

    const user = userEvent.setup();
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('上一次有效结果')).toBeInTheDocument();
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));

    expect(await within(section).findByText(/本次检测失败/)).toHaveTextContent(
      'engine outbound missing',
    );
    // The previous result and its timestamp survive the failed attempt.
    expect(within(section).getByText('上一次有效结果')).toBeInTheDocument();
    expect(within(section).getByText(/检测时间：/)).toBeInTheDocument();
  });

  it('does not show one node result after switching to another node', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          return response(200).json(
            reachabilityFixture({
              items: [
                {
                  target: 'openai',
                  name: 'OpenAI',
                  status: 'pass',
                  http_status: 401,
                  latency_ms: 101,
                  message: 'Tokyo 专属结果',
                  cf_ray: null,
                },
              ],
            }),
          );
        }
        return response(404).json(notFoundProblem);
      }),
    );

    const tokyo = makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' });
    const frankfurt = makeNode({ key: 'nk_frankfurt', name: 'Frankfurt 01' });
    const { rerenderWith } = renderDrawer(tokyo);

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('Tokyo 专属结果')).toBeInTheDocument();

    rerenderWith(frankfurt);

    await waitFor(() => {
      expect(within(reachabilitySection()).queryByText('Tokyo 专属结果')).not.toBeInTheDocument();
    });
    expect(
      await within(reachabilitySection()).findByText(/尚未检测/),
    ).toBeInTheDocument();
  });

  it('explains a 503 as a local capability gap instead of four failed services', async () => {
    installBaseHandlers();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
        response(503).json(unavailableProblem),
      ),
    );
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));

    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    const alert = await within(section).findByRole('alert');
    expect(alert).toHaveTextContent('本机检测服务不可用');
    expect(alert).toHaveTextContent('不代表四家 AI 入口不可访问');
    expect(alert).not.toHaveTextContent('四家服务均失败');
    // No fabricated per-service failure rows.
    expect(within(section).queryByText('OpenAI')).not.toBeInTheDocument();
  });
});
