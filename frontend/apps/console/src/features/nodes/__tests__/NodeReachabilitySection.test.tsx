import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ComponentType } from 'react';
import type { components } from '@proxy-pool/api-client';
import { mockHttp, problemFixture } from '@proxy-pool/api-client/mocks';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { formatTimestamp } from '../../../shared/format/format';
import { streamManager, type SseEvent } from '../../../shared/realtime';
import { server } from '../../../shared/test-utils/server';
import type { NodeRow } from '../model';
import { nodeQueryKeys } from '../queries';
import { useNodeRealtime } from '../realtime';
import { NodeReachabilitySection } from '../components/NodeReachabilitySection';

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
    access: null,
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

/** One readable row whose message makes the read observable in the DOM. */
function singleItemResult(
  message: string,
  checkedAt: string,
  latencyMs = 150,
): NodeReachability {
  return reachabilityFixture({
    status: 'pass',
    checked_at: checkedAt,
    stale: false,
    stale_reason: null,
    items: [
      {
        target: 'openai',
        name: 'OpenAI',
        status: 'pass',
        http_status: 401,
        latency_ms: latencyMs,
        message,
        cf_ray: null,
      },
    ],
  });
}

function installBaseHandlers() {
  server.use(
    mockHttp.get('/api/v1/nodes/{key}/profile', ({ response }) =>
      response(404).json(notFoundProblem),
    ),
    mockHttp.get('/api/v1/chains', ({ response }) =>
      response(200).json({ items: [], next_cursor: null }),
    ),
    // The drawer also renders the automatic path optimization section; this
    // test only cares about reachability, so serve the "not demanded" default.
    mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) =>
      response(200).json({
        node_key: params.key,
        state: 'unmeasured',
        reason_code: 'not_demanded',
        detail: '该节点尚未被普通端口或指定端口使用，保持直连',
        demand: false,
        managed: false,
        candidates: [],
        stale: false,
        waiting_reason: null,
        waiting_detail: '',
        last_attempt_at: null,
        queued_count: 0,
        untested_count: 0,
        transit_best_ms: null,
        transit_measured: 0,
      }),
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
  return { view, queryClient, rerenderWith };
}

/**
 * Render the section on its own (no drawer-level `key`): a node switch keeps
 * the component instance, which is what exercises operation ownership.
 */
function renderSection(node: NodeRow) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  activeClients.push(queryClient);
  const view = render(
    <QueryClientProvider client={queryClient}>
      <NodeReachabilitySection node={node} />
    </QueryClientProvider>,
  );
  function rerenderWith(nextNode: NodeRow) {
    view.rerender(
      <QueryClientProvider client={queryClient}>
        <NodeReachabilitySection node={nextNode} />
      </QueryClientProvider>,
    );
  }
  return { view, queryClient, rerenderWith };
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((next) => {
    resolve = next;
  });
  return { promise, resolve };
}

/** Let a released MSW response travel all the way into the query cache. */
async function flush() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 30));
  });
}

function reachabilitySection(): HTMLElement {
  return screen.getByRole('region', { name: 'AI 入口可达性' });
}

function NodeRealtimeHarness() {
  useNodeRealtime();
  return null;
}

function renderRealtime(queryClient: QueryClient) {
  return render(
    <QueryClientProvider client={queryClient}>
      <NodeRealtimeHarness />
    </QueryClientProvider>,
  );
}

/** Capture the nodes SSE subscription so tests can deliver real events. */
function captureStreamEvents() {
  let listener: ((event: SseEvent) => void) | undefined;
  vi.spyOn(streamManager, 'addEventListener').mockImplementation((fn) => {
    listener = fn;
    return () => {
      if (listener === fn) listener = undefined;
    };
  });
  return (event: SseEvent) => {
    const fn = listener;
    if (!fn) throw new Error('nodes realtime did not subscribe to SSE');
    act(() => {
      fn(event);
    });
  };
}

function operationEvent(id: string, state: Operation['state']): SseEvent {
  return {
    event: 'operation.updated',
    data: JSON.stringify({
      seq: 1,
      type: 'operation.updated',
      at: CHECKED,
      data: { id, state, kind: 'node.reachability' },
    }),
  };
}

function profileEvent(nodeKey: string): SseEvent {
  return {
    event: 'node.profile_updated',
    data: JSON.stringify({
      seq: 1,
      at: CHECKED,
      type: 'node.profile_updated',
      data: {
        node_key: nodeKey,
        purity_label: 'clean',
        purity_score: 98,
        network_type: 'unknown',
      },
    }),
  };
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

  it('keeps the last result and its own timestamp visible while the read-back is in flight', async () => {
    installBaseHandlers();
    const previous = singleItemResult('上一次结果', '2026-12-18T04:00:00.000Z', 150);
    const fresh = singleItemResult('本次结果', '2026-12-19T06:30:00.000Z', 190);
    const readGate = deferred();
    let reads = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', async ({ response }) => {
        reads += 1;
        if (reads === 1) return response(200).json(previous);
        await readGate.promise;
        return response(200).json(fresh);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id: 'op-delayed-read', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-delayed-read' },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          makeOperation({
            id: 'op-delayed-read',
            state: 'succeeded',
            progress: { done: 4, total: 4 },
            finished_at: CHECKED,
          }),
        ),
      ),
    );

    const user = userEvent.setup();
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('上一次结果')).toBeInTheDocument();

    await user.click(within(section).getByRole('button', { name: '强制重测' }));
    await waitFor(() => expect(reads).toBe(2));

    // The result is still being read: the old rows keep their own timestamp
    // and the section says it is updating instead of claiming a refresh.
    expect(within(section).getByText('上一次结果')).toBeInTheDocument();
    expect(
      within(section).getByText(`检测时间：${formatTimestamp(previous.checked_at)}`),
    ).toBeInTheDocument();
    expect(await within(section).findByText('正在读取最新检测结果…')).toBeInTheDocument();
    expect(within(section).queryByText(/已刷新结果/)).toBeNull();

    readGate.resolve();

    expect(await within(section).findByText('本次结果')).toBeInTheDocument();
    expect(
      within(section).getByText(`检测时间：${formatTimestamp(fresh.checked_at)}`),
    ).toBeInTheDocument();
    expect(within(section).queryByText('上一次结果')).toBeNull();
  });

  it('reports a failed read without announcing a refresh, keeps the old rows and retries only the GET', async () => {
    installBaseHandlers();
    const previous = singleItemResult('上一次结果', '2026-12-18T04:00:00.000Z', 150);
    const fresh = singleItemResult('本次结果', '2026-12-19T06:30:00.000Z', 190);
    let reads = 0;
    const posted: string[] = [];
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        if (reads === 1) return response(200).json(previous);
        if (reads === 2) return response(503).json(unavailableProblem);
        return response(200).json(fresh);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ params, response }) => {
        posted.push(params.key);
        return response(202).json(makeOperation({ id: 'op-broken-read', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-broken-read' },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          makeOperation({
            id: 'op-broken-read',
            state: 'succeeded',
            progress: { done: 4, total: 4 },
            finished_at: CHECKED,
          }),
        ),
      ),
    );

    const user = userEvent.setup();
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('上一次结果')).toBeInTheDocument();

    await user.click(within(section).getByRole('button', { name: '强制重测' }));

    const alert = await within(section).findByRole('alert');
    expect(alert).toHaveTextContent('本机检测服务不可用');
    // The finished task no longer claims that anything was refreshed.
    expect(within(section).queryByText(/已刷新结果/)).toBeNull();
    expect(within(section).queryByText(/检测完成/)).toBeNull();
    // The last readable result and its timestamp survive the failed read.
    expect(within(section).getByText('上一次结果')).toBeInTheDocument();
    expect(
      within(section).getByText(`检测时间：${formatTimestamp(previous.checked_at)}`),
    ).toBeInTheDocument();
    expect(posted).toEqual(['nk_tokyo']);

    // Retrying re-reads the result; it never starts another check.
    await user.click(within(section).getByRole('button', { name: '重试读取结果' }));
    expect(await within(section).findByText('本次结果')).toBeInTheDocument();
    expect(
      within(section).getByText(`检测时间：${formatTimestamp(fresh.checked_at)}`),
    ).toBeInTheDocument();
    expect(posted).toEqual(['nk_tokyo']);
  });

  it('cancels a read that was in flight when the check finished so its late 404 cannot win', async () => {
    installBaseHandlers();
    const firstReadGate = deferred();
    const fresh = singleItemResult('本次结果', '2026-12-19T06:30:00.000Z', 190);
    let reads = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', async ({ response }) => {
        reads += 1;
        if (reads === 1) {
          await firstReadGate.promise;
          return response(404).json(notFoundProblem);
        }
        return response(200).json(fresh);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id: 'op-cancel-read', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-cancel-read' },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          makeOperation({
            id: 'op-cancel-read',
            state: 'succeeded',
            progress: { done: 4, total: 4 },
            finished_at: CHECKED,
          }),
        ),
      ),
    );

    const user = userEvent.setup();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    // The first read never settled; the check runs and finishes meanwhile.
    expect(within(section).getByText('正在加载 AI 入口检测结果…')).toBeInTheDocument();
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));

    // The finished check triggers a second read even though the first is open.
    expect(await within(section).findByText('本次结果')).toBeInTheDocument();
    expect(reads).toBe(2);

    // The abandoned read answers 404 after the fresh result is on screen: its
    // late response must reach neither the cache nor the page.
    firstReadGate.resolve();
    await flush();

    expect(reads).toBe(2);
    expect(within(section).queryByText(/尚未检测/)).toBeNull();
    expect(within(section).getByText('本次结果')).toBeInTheDocument();
    expect(
      queryClient.getQueryData<NodeReachability | null>(
        nodeQueryKeys.reachability('nk_tokyo'),
      ),
    ).toMatchObject({ checked_at: fresh.checked_at });
  });

  it('drops the old node task on a switch so its late success cannot touch the new result', async () => {
    installBaseHandlers();
    const tokyoReadGate = deferred();
    const operationGate = deferred();
    const tokyoResult = singleItemResult('Tokyo 专属结果', '2026-12-19T06:30:00.000Z', 101);
    const reads = { tokyo: 0, frankfurt: 0 };
    let operationReads = 0;
    const posted: string[] = [];
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', async ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          reads.tokyo += 1;
          await tokyoReadGate.promise;
          return response(200).json(tokyoResult);
        }
        reads.frankfurt += 1;
        return response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ params, response }) => {
        posted.push(params.key);
        return response(202).json(makeOperation({ id: 'op-tokyo', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-tokyo' },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        operationReads += 1;
        await operationGate.promise;
        return response(200).json(
          makeOperation({
            id: 'op-tokyo',
            state: 'succeeded',
            progress: { done: 4, total: 4 },
            finished_at: CHECKED,
          }),
        );
      }),
    );

    const user = userEvent.setup();
    const { rerenderWith } = renderSection(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));
    await waitFor(() => expect(posted).toEqual(['nk_tokyo']));
    await waitFor(() => expect(operationReads).toBe(1));

    rerenderWith(makeNode({ key: 'nk_frankfurt', name: 'Frankfurt 01' }));
    expect(await within(reachabilitySection()).findByText(/尚未检测/)).toBeInTheDocument();
    expect(reads.frankfurt).toBe(1);

    // The old task finishes while the new node is on screen. It belongs to the
    // previous node, so it must not invalidate (or cancel) the new node's read.
    await act(async () => {
      operationGate.resolve();
      await new Promise((resolve) => setTimeout(resolve, 30));
    });
    expect(reads.frankfurt).toBe(1);
    expect(within(reachabilitySection()).getByText(/尚未检测/)).toBeInTheDocument();

    // The old node's result read lands afterwards and stays on the old key.
    await act(async () => {
      tokyoReadGate.resolve();
      await new Promise((resolve) => setTimeout(resolve, 30));
    });
    expect(within(reachabilitySection()).queryByText('Tokyo 专属结果')).toBeNull();
    expect(within(reachabilitySection()).getByText(/尚未检测/)).toBeInTheDocument();
  });

  it('keeps a check submitted on the previous node out of the node shown when it finishes', async () => {
    installBaseHandlers();
    const postGate = deferred();
    const reads = { tokyo: 0, frankfurt: 0 };
    let operationReads = 0;
    const posted: string[] = [];
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          reads.tokyo += 1;
          return response(404).json(notFoundProblem);
        }
        reads.frankfurt += 1;
        return response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', async ({ params, response }) => {
        posted.push(params.key);
        await postGate.promise;
        return response(202).json(makeOperation({ id: 'op-tokyo', state: 'running' }), {
          headers: { Location: '/api/v1/operations/op-tokyo' },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        operationReads += 1;
        return response(200).json(makeOperation({ id: 'op-tokyo', state: 'succeeded' }));
      }),
    );

    const user = userEvent.setup();
    const { rerenderWith } = renderSection(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));
    await waitFor(() => expect(posted).toEqual(['nk_tokyo']));

    // The node switches while the check POST is still in flight.
    rerenderWith(makeNode({ key: 'nk_frankfurt', name: 'Frankfurt 01' }));
    expect(
      await within(reachabilitySection()).findByText(/尚未检测/),
    ).toBeInTheDocument();

    await act(async () => {
      postGate.resolve();
      await new Promise((resolve) => setTimeout(resolve, 30));
    });

    // The 202 belongs to Tokyo: Frankfurt neither polls that operation nor
    // reports it as its own in-flight check.
    expect(operationReads).toBe(0);
    expect(within(reachabilitySection()).queryByText('检测中…')).toBeNull();
    expect(reads.frankfurt).toBe(1);
  });

  it('shows the finished result after A -> B -> A once the terminal SSE arrives, without resubmitting', async () => {
    installBaseHandlers();
    let finished = false;
    let posts = 0;
    let gets = 0;
    let tokyoReads = 0;
    let berlinReads = 0;
    const id = 'op-reopen';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          tokyoReads += 1;
          return finished
            ? response(200).json(reachabilityFixture())
            : response(404).json(notFoundProblem);
        }
        berlinReads += 1;
        return response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) => {
        posts += 1;
        return response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          finished
            ? makeOperation({
                id,
                state: 'succeeded',
                progress: { done: 4, total: 4 },
                finished_at: CHECKED,
              })
            : makeOperation({ id, state: 'running' }),
        );
      }),
    );

    const user = userEvent.setup();
    const send = captureStreamEvents();
    const tokyo = makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' });
    const berlin = makeNode({ key: 'nk_berlin', name: 'Berlin 01' });
    const { rerenderWith, queryClient } = renderDrawer(tokyo);
    renderRealtime(queryClient);

    await screen.findByText(/尚未检测/);
    await user.click(
      within(reachabilitySection()).getByRole('button', { name: '检测 AI 入口' }),
    );
    await waitFor(() => expect(gets).toBeGreaterThan(0));
    await flush();

    // Switch away while the task is still running: the drawer remounts per key.
    rerenderWith(berlin);
    expect(await within(reachabilitySection()).findByText(/尚未检测/)).toBeInTheDocument();
    expect(berlinReads).toBe(1);

    // Come back to A before the task finishes; its association survived the remount.
    rerenderWith(tokyo);
    await flush();
    finished = true;
    send(operationEvent(id, 'succeeded'));

    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    expect(posts).toBe(1);
    expect(tokyoReads).toBe(2);
    expect(queryClient.getQueryData(nodeQueryKeys.check('nk_tokyo'))).toBeNull();
  });

  it('leaves the visible node untouched while the hidden node check completes, then reconnects on return', async () => {
    installBaseHandlers();
    let finished = false;
    const posts: string[] = [];
    let gets = 0;
    let berlinReads = 0;
    const id = 'op-hidden';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          return finished
            ? response(200).json(reachabilityFixture())
            : response(404).json(notFoundProblem);
        }
        berlinReads += 1;
        return response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ params, response }) => {
        posts.push(params.key);
        return response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          finished
            ? makeOperation({ id, state: 'succeeded', finished_at: CHECKED })
            : makeOperation({ id, state: 'running' }),
        );
      }),
    );

    const user = userEvent.setup();
    const send = captureStreamEvents();
    const tokyo = makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' });
    const berlin = makeNode({ key: 'nk_berlin', name: 'Berlin 01' });
    const { rerenderWith, queryClient } = renderDrawer(tokyo);
    renderRealtime(queryClient);

    await screen.findByText(/尚未检测/);
    await user.click(
      within(reachabilitySection()).getByRole('button', { name: '检测 AI 入口' }),
    );
    await waitFor(() => expect(gets).toBeGreaterThan(0));
    await flush();

    rerenderWith(berlin);
    expect(await within(reachabilitySection()).findByText(/尚未检测/)).toBeInTheDocument();
    expect(berlinReads).toBe(1);
    const getsWhileOnB = gets;

    // A completes server-side while B stays on screen: B's own read and hint
    // must not change, and A's task must not be observed from here.
    finished = true;
    send(operationEvent(id, 'succeeded'));
    await flush();
    await flush();
    expect(gets).toBe(getsWhileOnB);
    expect(berlinReads).toBe(1);
    expect(within(reachabilitySection()).getByText(/尚未检测/)).toBeInTheDocument();
    expect(within(reachabilitySection()).queryByText('检测中…')).toBeNull();
    expect(
      within(reachabilitySection()).queryByText('入口返回了预期的未认证响应'),
    ).toBeNull();

    // Back on A, the cached association reconnects and pulls the finished result.
    rerenderWith(tokyo);
    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    expect(berlinReads).toBe(1);
    expect(posts).toEqual(['nk_tokyo']);
  });

  it('credits a late 202 to the node that submitted it and reconnects when returning', async () => {
    installBaseHandlers();
    const postGate = deferred();
    let finished = false;
    const posts: string[] = [];
    let gets = 0;
    const reads = { tokyo: 0, berlin: 0 };
    const id = 'op-late';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ params, response }) => {
        if (params.key === 'nk_tokyo') {
          reads.tokyo += 1;
          return finished
            ? response(200).json(reachabilityFixture())
            : response(404).json(notFoundProblem);
        }
        reads.berlin += 1;
        return response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', async ({ params, response }) => {
        posts.push(params.key);
        await postGate.promise;
        return response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          finished
            ? makeOperation({ id, state: 'succeeded', finished_at: CHECKED })
            : makeOperation({ id, state: 'running' }),
        );
      }),
    );

    const user = userEvent.setup();
    const tokyo = makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' });
    const berlin = makeNode({ key: 'nk_berlin', name: 'Berlin 01' });
    const { rerenderWith, queryClient } = renderDrawer(tokyo);

    await screen.findByText(/尚未检测/);
    await user.click(
      within(reachabilitySection()).getByRole('button', { name: '检测 AI 入口' }),
    );
    await waitFor(() => expect(posts).toEqual(['nk_tokyo']));

    // Switch away while the POST is still in flight.
    rerenderWith(berlin);
    expect(await within(reachabilitySection()).findByText(/尚未检测/)).toBeInTheDocument();
    expect(reads.berlin).toBe(1);

    // The 202 lands after the switch: it must be stored on Tokyo's record only.
    finished = true;
    postGate.resolve();
    await waitFor(() =>
      expect(queryClient.getQueryData(nodeQueryKeys.check('nk_tokyo'))).toEqual({
        status: 'running',
        id,
      }),
    );
    expect(queryClient.getQueryData(nodeQueryKeys.check('nk_berlin'))).toBeUndefined();
    expect(gets).toBe(0);
    expect(reads.berlin).toBe(1);
    expect(within(reachabilitySection()).getByText(/尚未检测/)).toBeInTheDocument();
    expect(within(reachabilitySection()).queryByText('检测中…')).toBeNull();

    // Returning to Tokyo reconnects to the recorded operation and shows the result.
    rerenderWith(tokyo);
    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    expect(posts).toEqual(['nk_tokyo']);
    expect(gets).toBeGreaterThan(0);
    expect(reads.tokyo).toBe(2);
    expect(reads.berlin).toBe(1);
  });

  it('recovers through the operation poll when SSE is unavailable', async () => {
    installBaseHandlers();
    let gets = 0;
    let reads = 0;
    let finished = false;
    const id = 'op-poll';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return finished
          ? response(200).json(reachabilityFixture())
          : response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        if (gets >= 2) finished = true;
        return response(200).json(
          finished
            ? makeOperation({
                id,
                state: 'succeeded',
                progress: { done: 4, total: 4 },
                finished_at: CHECKED,
              })
            : makeOperation({ id, state: 'running' }),
        );
      }),
    );

    const user = userEvent.setup();
    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    await screen.findByText(/尚未检测/);
    await user.click(
      within(reachabilitySection()).getByRole('button', { name: '检测 AI 入口' }),
    );

    // No SSE listener and no SSE event: the shared 1s poll discovers the finish.
    await waitFor(() => expect(gets).toBeGreaterThanOrEqual(2), { timeout: 3000 });
    await waitFor(
      () =>
        expect(
          within(reachabilitySection()).queryByText('入口返回了预期的未认证响应'),
        ).not.toBeNull(),
      { timeout: 2000 },
    );
    expect(reads).toBe(2);
  });

  it('refreshes the result once for repeated terminal events of the same operation', async () => {
    installBaseHandlers();
    let finished = false;
    let reads = 0;
    let gets = 0;
    const id = 'op-once';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return finished
          ? response(200).json(reachabilityFixture())
          : response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          finished
            ? makeOperation({ id, state: 'succeeded', finished_at: CHECKED })
            : makeOperation({ id, state: 'running' }),
        );
      }),
    );

    const user = userEvent.setup();
    const send = captureStreamEvents();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    renderRealtime(queryClient);

    await screen.findByText(/尚未检测/);
    await user.click(
      within(reachabilitySection()).getByRole('button', { name: '检测 AI 入口' }),
    );
    await waitFor(() => expect(gets).toBeGreaterThan(0));
    await flush();

    finished = true;
    send(operationEvent(id, 'succeeded'));
    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    await flush();
    expect(reads).toBe(2);
    const getsAfterFirstTerminal = gets;

    // The same terminal event again must not re-trigger the result read.
    send(operationEvent(id, 'succeeded'));
    await flush();
    await flush();
    expect(reads).toBe(2);
    expect(gets).toBe(getsAfterFirstTerminal);
  });

  it('keeps the last result and a retained notice when the check fails', async () => {
    installBaseHandlers();
    const previous = singleItemResult('上一次有效结果', '2026-12-18T04:00:00.000Z', 150);
    let reads = 0;
    const id = 'op-failed';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return response(200).json(previous);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          makeOperation({
            id,
            state: 'failed',
            finished_at: CHECKED,
            error: { code: 'target_unavailable', detail: 'engine outbound missing' },
          }),
        ),
      ),
    );

    const user = userEvent.setup();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('上一次有效结果')).toBeInTheDocument();
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));

    expect(await within(section).findByText(/本次检测失败/)).toHaveTextContent(
      'engine outbound missing',
    );
    expect(within(section).getByText('上一次有效结果')).toBeInTheDocument();
    expect(reads).toBe(1);
    expect(queryClient.getQueryData(nodeQueryKeys.check('nk_tokyo'))).toMatchObject({
      status: 'notice',
      tone: 'error',
    });
  });

  it('keeps the last result and a retained notice when the check is canceled', async () => {
    installBaseHandlers();
    const previous = singleItemResult('上一次有效结果', '2026-12-18T04:00:00.000Z', 150);
    let reads = 0;
    const id = 'op-canceled';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return response(200).json(previous);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', ({ response }) =>
        response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(makeOperation({ id, state: 'canceled', finished_at: CHECKED })),
      ),
    );

    const user = userEvent.setup();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    expect(await within(section).findByText('上一次有效结果')).toBeInTheDocument();
    await user.click(within(section).getByRole('button', { name: '检测 AI 入口' }));

    expect(await within(section).findByText('检测已取消。')).toBeInTheDocument();
    expect(within(section).getByText('上一次有效结果')).toBeInTheDocument();
    expect(reads).toBe(1);
    expect(queryClient.getQueryData(nodeQueryKeys.check('nk_tokyo'))).toMatchObject({
      status: 'notice',
      tone: 'info',
    });
  });

  it('shows the stale hint after profile_updated when the result GET reports a changed exit', async () => {
    installBaseHandlers();
    let changed = false;
    let reads = 0;
    let profiles = 0;
    const measured = reachabilityFixture();
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/profile', ({ response }) => {
        profiles += 1;
        return response(200).json({
          exit_ip: changed ? '192.0.2.2' : '192.0.2.1',
          country: 'JP',
          city: 'Tokyo',
          asn: 1234,
          org: 'org',
          purity: { score: 98, label: 'clean', rules_version: 'v1', factors: [] },
          updated_at: CHECKED,
        });
      }),
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return response(200).json({
          ...measured,
          stale: changed,
          stale_reason: changed ? 'exit_changed' : null,
        });
      }),
    );

    const send = captureStreamEvents();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    renderRealtime(queryClient);

    expect(await screen.findByText('192.0.2.1')).toBeInTheDocument();
    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    expect(within(reachabilitySection()).queryByText(/出口信息已变化/)).toBeNull();
    const readsBefore = reads;
    const profilesBefore = profiles;

    changed = true;
    send(profileEvent('nk_tokyo'));

    expect(await screen.findByText('192.0.2.2')).toBeInTheDocument();
    expect(await within(reachabilitySection()).findByText(/出口信息已变化/)).toBeInTheDocument();
    expect(reads).toBe(readsBefore + 1);
    expect(profiles).toBe(profilesBefore + 1);
  });

  it('does not show the stale hint when profile_updated leaves the measured exit unchanged', async () => {
    installBaseHandlers();
    let reads = 0;
    let profiles = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/profile', ({ response }) => {
        profiles += 1;
        return response(200).json({
          exit_ip: '192.0.2.1',
          country: 'JP',
          city: 'Tokyo',
          asn: 1234,
          org: 'org',
          purity: { score: 98, label: 'clean', rules_version: 'v1', factors: [] },
          updated_at: CHECKED,
        });
      }),
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return response(200).json(
          reachabilityFixture({ stale: false, stale_reason: null }),
        );
      }),
    );

    const send = captureStreamEvents();
    const { queryClient } = renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    renderRealtime(queryClient);

    expect(await screen.findByText('192.0.2.1')).toBeInTheDocument();
    expect(
      await within(reachabilitySection()).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    const readsBefore = reads;
    const profilesBefore = profiles;

    send(profileEvent('nk_tokyo'));
    await waitFor(() => expect(reads).toBe(readsBefore + 1));
    await waitFor(() => expect(profiles).toBe(profilesBefore + 1));
    await flush();

    expect(within(reachabilitySection()).queryByText(/出口信息已变化/)).toBeNull();
    expect(
      within(reachabilitySection()).getByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
  });

  it('does not send a second POST when the check button is clicked twice', async () => {
    installBaseHandlers();
    const postGate = deferred();
    let finished = false;
    let posts = 0;
    let reads = 0;
    const id = 'op-double-click';
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) => {
        reads += 1;
        return finished
          ? response(200).json(reachabilityFixture())
          : response(404).json(notFoundProblem);
      }),
      mockHttp.post('/api/v1/nodes/{key}/reachability-check', async ({ response }) => {
        posts += 1;
        await postGate.promise;
        return response(202).json(makeOperation({ id, state: 'running' }), {
          headers: { Location: `/api/v1/operations/${id}` },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          finished
            ? makeOperation({ id, state: 'succeeded', finished_at: CHECKED })
            : makeOperation({ id, state: 'running' }),
        ),
      ),
    );

    renderDrawer(makeNode({ key: 'nk_tokyo', name: 'Tokyo 01' }));
    const section = await screen.findByRole('region', { name: 'AI 入口可达性' });
    await within(section).findByText(/尚未检测/);
    const button = within(section).getByRole('button', { name: '检测 AI 入口' });

    // Two clicks in the same tick, before React can paint the disabled state.
    act(() => {
      button.click();
      button.click();
    });
    await waitFor(() => expect(posts).toBe(1));
    await flush();
    expect(posts).toBe(1);

    finished = true;
    await act(async () => {
      postGate.resolve();
      await new Promise((resolve) => setTimeout(resolve, 30));
    });
    expect(
      await within(section).findByText('入口返回了预期的未认证响应'),
    ).toBeInTheDocument();
    expect(posts).toBe(1);
    expect(reads).toBe(2);
  });
});
