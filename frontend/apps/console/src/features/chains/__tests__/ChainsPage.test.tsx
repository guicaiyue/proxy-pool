import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { components } from '@proxy-pool/api-client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../../shared/auth/auth-store';
import { server } from '../../../shared/test-utils/server';
import type {
  Chain,
  ChainCandidate,
  ChainCreate,
  ChainPatch,
  Operation,
} from '../api';
import { ChainsPage } from '../ChainsPage';

type Problem = components['schemas']['Problem'];

vi.mock('../../../shared/api/client', async () => {
  const { createApiClient } = await import('@proxy-pool/api-client');
  const { authStore: store } = await import('../../../shared/auth/auth-store');
  return {
    apiBaseUrl: 'http://localhost',
    apiClient: createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => store.getToken(),
      onUnauthorized: () => store.handleUnauthorized(),
      fetch: (request: Request) => globalThis.fetch(request),
    }),
  };
});

const HEALTH: components['schemas']['Health'] = {
  state: 'healthy',
  latency_ms: 120,
  checked_at: '2026-12-19T00:00:00Z',
  success_streak: 2,
  fail_streak: 0,
  last_error: '',
  stale: false,
  source: 'probe',
  cooldown_until: null,
};

function makeChain(overrides: Partial<Chain> = {}): Chain {
  return {
    id: 1,
    name: '固定链',
    enabled: true,
    hops: ['nk_a'],
    mode: 'fixed',
    managed: false,
    min_hops: 1,
    max_hops: 2,
    candidate_limit: 8,
    revision: 'c1',
    health: HEALTH,
    ...overrides,
  };
}

function makeAutoChain(overrides: Partial<Chain> = {}): Chain {
  return makeChain({
    id: 2,
    name: '自动链',
    mode: 'auto',
    hops: ['nk_a', 'nk_b'],
    filter: {
      countries: ['JP'],
      protocols: ['vmess'],
      source_ids: [1],
      tags: ['edge'],
    },
    min_hops: 1,
    max_hops: 2,
    candidate_limit: 8,
    probe_url: 'https://probe.example/204',
    revision: 'c2',
    ...overrides,
  });
}

function makeCandidate(
  overrides: Partial<ChainCandidate> = {},
): ChainCandidate {
  return {
    id: 10,
    chain_id: 2,
    slot: 0,
    hops: ['nk_a', 'nk_b'],
    path_key: 'path-a-b',
    active: true,
    health: {
      state: 'healthy',
      latency_ms: 180,
      ewma_ms: 190,
      p95_ms: 210,
      jitter_ms: 12,
      success_count: 4,
      failure_count: 0,
      consecutive_failures: 0,
      sample_count: 4,
      last_error: '',
      checked_at: '2026-12-19T00:00:00Z',
      stale: false,
      source: 'probe',
      cooldown_until: null,
      updated_at: '2026-12-19T00:00:00Z',
    },
    ...overrides,
  };
}

function makeUnmeasuredCandidate(
  overrides: Partial<ChainCandidate> = {},
): ChainCandidate {
  return makeCandidate({
    id: 11,
    slot: 1,
    hops: ['nk_c'],
    path_key: 'path-c',
    health: {
      state: 'unknown',
      latency_ms: null,
      ewma_ms: 0,
      p95_ms: 0,
      jitter_ms: 0,
      success_count: 0,
      failure_count: 0,
      consecutive_failures: 0,
      sample_count: 0,
      last_error: '',
      checked_at: null,
      stale: false,
      source: '',
      cooldown_until: null,
      updated_at: '2026-12-19T00:00:00Z',
    },
    ...overrides,
  });
}

function makeOperation(overrides: Partial<Operation> = {}): Operation {
  return {
    id: 'op-chain-1',
    kind: 'chain.probe',
    state: 'running',
    progress: { done: 0, total: 2 },
    result: null,
    error: null,
    created_at: '2026-12-19T00:00:00Z',
    started_at: '2026-12-19T00:00:01Z',
    finished_at: null,
    ...overrides,
  };
}

function withRecentSamples(
  health: ChainCandidate['health'],
  samples: Array<{ at: string; latency_ms: number; ok: boolean }>,
): ChainCandidate['health'] {
  return { ...health, recent_samples: samples };
}

function makeProblem(overrides: Partial<Problem> = {}): Problem {
  return {
    type: 'about:blank',
    title: 'Conflict',
    status: 409,
    code: 'conflict',
    detail: 'chain is referenced by an entry',
    instance: '/api/v1/chains/1',
    trace_id: 'trace-chain-test',
    ...overrides,
  };
}

function renderChainsPage() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  const user = userEvent.setup();
  const result = render(
    <QueryClientProvider client={queryClient}>
      <ChainsPage />
    </QueryClientProvider>,
  );
  return { ...result, user };
}

function installChainList(chains: Chain[]) {
  server.use(
    mockHttp.get('/api/v1/chains', ({ response }) =>
      response(200).json({ items: chains, next_cursor: null }),
    ),
    mockHttp.get('/api/v1/chains/{id}/candidates', ({ params, response }) => {
      if (String(params.id) === '2') {
        return response(200).json({
          items: [makeCandidate(), makeUnmeasuredCandidate()],
          next_cursor: null,
        });
      }
      return response(200).json({ items: [], next_cursor: null });
    }),
  );
}

beforeEach(() => {
  authStore.setToken('test-token');
  window.history.replaceState(null, '', '/');
});

afterEach(() => {
  cleanup();
  authStore.reset();
});

describe('ChainsPage', () => {
  it('lists fixed and auto chains with mode, health, path, filter and candidate count', async () => {
    installChainList([makeChain(), makeAutoChain()]);
    const { user } = renderChainsPage();

    expect(await screen.findByText('固定链')).toBeInTheDocument();
    expect(screen.getByTestId('chains-summary')).toHaveTextContent(
      '共 2 条链路 · 固定 1 · 自动 1 · 优化 0',
    );

    const fixedRow = screen.getByRole('row', { name: /固定链/ });
    expect(within(fixedRow).getByText('固定')).toBeInTheDocument();
    expect(within(fixedRow).getByText('已启用')).toBeInTheDocument();
    expect(within(fixedRow).getByText('健康')).toBeInTheDocument();
    expect(within(fixedRow).getByText('nk_a')).toBeInTheDocument();
    expect(within(fixedRow).queryByText('查看候选')).not.toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /整路径自动/ }));
    const autoRow = screen.getByRole('row', { name: /自动链/ });
    expect(within(autoRow).getByText('自动')).toBeInTheDocument();
    expect(within(autoRow).getByText('nk_a → nk_b')).toBeInTheDocument();
    expect(
      within(autoRow).getByText(/过滤：国家 JP · 协议 vmess · 来源 #1 · 标签 edge/),
    ).toBeInTheDocument();
    await waitFor(() =>
      expect(within(autoRow).getByText('2')).toBeInTheDocument(),
    );
    expect(
      within(autoRow).getByRole('button', { name: '查看 自动链 的候选' }),
    ).toBeInTheDocument();
  });

  it('creates an auto chain with filter, hop bounds and probe URL', async () => {
    let chains: Chain[] = [];
    let createdBody: ChainCreate | null = null;
    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: chains, next_cursor: null }),
      ),
      mockHttp.get('/api/v1/chains/{id}/candidates', ({ response }) =>
        response(200).json({ items: [], next_cursor: null }),
      ),
      mockHttp.post('/api/v1/chains', async ({ request, response }) => {
        createdBody = (await request.json()) as ChainCreate;
        const created = makeAutoChain({
          id: 3,
          name: createdBody.name,
          hops: [],
          revision: 'c3',
          filter: createdBody.filter,
          min_hops: createdBody.min_hops,
          max_hops: createdBody.max_hops,
          candidate_limit: createdBody.candidate_limit,
          probe_url: createdBody.probe_url,
        });
        chains = [created];
        return response(201).json(created);
      }),
    );

    const { user } = renderChainsPage();
    expect(await screen.findByText('还没有链路。')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '新建链路' }));
    const dialog = await screen.findByRole('dialog', { name: '新建链路' });

    await user.type(within(dialog).getByLabelText(/名称/), '自动链');
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'auto');
    await user.type(within(dialog).getByLabelText('国家/地区'), 'JP, HK');
    await user.type(within(dialog).getByLabelText('协议'), 'vmess');
    await user.type(within(dialog).getByLabelText('来源 ID'), '1, 2');
    await user.type(within(dialog).getByLabelText('标签'), 'edge');
    await user.clear(within(dialog).getByLabelText('最多跳数'));
    await user.type(within(dialog).getByLabelText('最多跳数'), '3');
    await user.clear(within(dialog).getByLabelText('候选数上限'));
    await user.type(within(dialog).getByLabelText('候选数上限'), '6');
    await user.type(
      within(dialog).getByLabelText('探测 URL'),
      'https://probe.example/204',
    );
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(createdBody).not.toBeNull());
    expect(createdBody).toEqual({
      name: '自动链',
      enabled: true,
      mode: 'auto',
      filter: {
        countries: ['JP', 'HK'],
        protocols: ['vmess'],
        source_ids: [1, 2],
        tags: ['edge'],
      },
      min_hops: 1,
      max_hops: 3,
      candidate_limit: 6,
      probe_url: 'https://probe.example/204',
    });
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: '新建链路' })).not.toBeInTheDocument(),
    );
    expect(await screen.findByText('自动链')).toBeInTheDocument();
    expect(screen.getByText('链路「自动链」已创建。')).toBeInTheDocument();
    expect(screen.getByTestId('chains-summary')).toHaveTextContent(
      '共 1 条链路 · 固定 0 · 自动 1 · 优化 0',
    );
  });

  it('edits a fixed chain with quoted If-Match and sends explicit hops', async () => {
    const chain = makeChain();
    let patchBody: ChainPatch | null = null;
    let ifMatch: string | null = null;
    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: [chain], next_cursor: null }),
      ),
      mockHttp.patch('/api/v1/chains/{id}', async ({ request, response }) => {
        ifMatch = request.headers.get('If-Match');
        patchBody = (await request.json()) as ChainPatch;
        return response(200).json({
          ...chain,
          name: patchBody.name ?? chain.name,
          hops: patchBody.hops ?? chain.hops,
          revision: 'c2',
        });
      }),
    );

    const { user } = renderChainsPage();
    expect(await screen.findByText('固定链')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 固定链' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑链路' });
    const nameInput = within(dialog).getByLabelText(/名称/);
    await user.clear(nameInput);
    await user.type(nameInput, '固定链改');
    const hopsInput = within(dialog).getByLabelText(/节点 hops/);
    await user.clear(hopsInput);
    await user.type(hopsInput, 'nk_a, nk_b');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patchBody).not.toBeNull());
    expect(ifMatch).toBe('"c1"');
    expect(patchBody).toEqual({
      name: '固定链改',
      enabled: true,
      mode: 'fixed',
      hops: ['nk_a', 'nk_b'],
    });
  });

  it('edits an auto chain with auto fields and omits hops', async () => {
    const chain = makeAutoChain();
    let patchBody: ChainPatch | null = null;
    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: [chain], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/chains/{id}/candidates', ({ response }) =>
        response(200).json({ items: [], next_cursor: null }),
      ),
      mockHttp.patch('/api/v1/chains/{id}', async ({ request, response }) => {
        patchBody = (await request.json()) as ChainPatch;
        return response(200).json({
          ...chain,
          candidate_limit: patchBody.candidate_limit ?? chain.candidate_limit,
          revision: 'c3',
        });
      }),
    );

    const { user } = renderChainsPage();
    expect(
      await screen.findByRole('tab', { name: /整路径自动/ }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: /整路径自动/ }));
    expect(await screen.findByText('自动链')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 自动链' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑链路' });
    const limitInput = within(dialog).getByLabelText('候选数上限');
    await user.clear(limitInput);
    await user.type(limitInput, '12');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patchBody).not.toBeNull());
    expect(patchBody).toEqual({
      name: '自动链',
      enabled: true,
      mode: 'auto',
      filter: {
        countries: ['JP'],
        protocols: ['vmess'],
        source_ids: [1],
        tags: ['edge'],
      },
      min_hops: 1,
      max_hops: 2,
      candidate_limit: 12,
      probe_url: 'https://probe.example/204',
    });
  });

  it('confirms deletion and surfaces a 409 conflict without hiding it', async () => {
    const chain = makeChain();
    let deleteCalls = 0;
    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: [chain], next_cursor: null }),
      ),
      mockHttp.delete('/api/v1/chains/{id}', ({ response }) => {
        deleteCalls += 1;
        return response(409).json(makeProblem());
      }),
    );

    const { user } = renderChainsPage();
    expect(await screen.findByText('固定链')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '删除 固定链' }));
    const confirm = await screen.findByRole('alertdialog', { name: '删除链路' });
    await user.click(within(confirm).getByRole('button', { name: '确认删除' }));

    await waitFor(() => expect(deleteCalls).toBe(1));
    expect(
      await screen.findByText(/删除链路失败：.*chain is referenced by an entry/),
    ).toBeInTheDocument();
    expect(screen.queryByRole('alertdialog', { name: '删除链路' })).not.toBeInTheDocument();
    expect(screen.getByText('固定链')).toBeInTheDocument();
  });

  it('shows candidates with measured/unknown states and probes all via Operation', async () => {
    const chain = makeAutoChain();
    const candidates = [makeCandidate(), makeUnmeasuredCandidate()];
    let candidateCalls = 0;
    let probeCalls = 0;
    let operationCalls = 0;
    const running = makeOperation({ state: 'running', progress: { done: 0, total: 2 } });
    const succeeded = makeOperation({
      state: 'succeeded',
      progress: { done: 2, total: 2 },
      result: { probed: 2 },
      finished_at: '2026-12-19T00:00:02Z',
    });

    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: [chain], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/chains/{id}/candidates', ({ response }) => {
        candidateCalls += 1;
        return response(200).json({ items: candidates, next_cursor: null });
      }),
      mockHttp.post('/api/v1/chains/{id}/probe', ({ request, response }) => {
        probeCalls += 1;
        expect(request.headers.get('Idempotency-Key')).toBeTruthy();
        return response(202).json(running, {
          headers: { Location: '/api/v1/operations/op-chain-1' },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        operationCalls += 1;
        return response(200).json(operationCalls === 1 ? running : succeeded);
      }),
    );

    const { user } = renderChainsPage();
    expect(
      await screen.findByRole('tab', { name: /整路径自动/ }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: /整路径自动/ }));
    expect(await screen.findByText('自动链')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '查看 自动链 的候选' }),
    );
    const drawer = await screen.findByRole('dialog', { name: '候选路径 · 自动链' });
    expect(
      within(drawer).getByText(/当前路径：nk_a → nk_b/),
    ).toBeInTheDocument();

    const measuredRow = (await within(drawer).findByText('nk_a → nk_b')).closest('tr');
    expect(measuredRow).not.toBeNull();
    const measured = within(measuredRow as HTMLElement);
    expect(measured.getByText('#0')).toBeInTheDocument();
    expect(measured.getByText('当前路径')).toBeInTheDocument();
    expect(measured.getByText('健康')).toBeInTheDocument();
    expect(measured.getByText('210 ms')).toBeInTheDocument();
    expect(measured.getByText('190 ms')).toBeInTheDocument();
    expect(measured.getByText('100%')).toBeInTheDocument();
    expect(measured.getByText('4')).toBeInTheDocument();
    expect(measured.getByText('当前')).toBeInTheDocument();

    const unmeasuredRow = within(drawer).getByText('nk_c').closest('tr');
    expect(unmeasuredRow).not.toBeNull();
    const unmeasured = within(unmeasuredRow as HTMLElement);
    expect(unmeasured.getByText('#1')).toBeInTheDocument();
    expect(unmeasured.getByText('未测（按先验排序）')).toBeInTheDocument();
    expect(unmeasured.getAllByText('—').length).toBeGreaterThanOrEqual(3);
    expect(unmeasured.getByText('0')).toBeInTheDocument();

    const callsBeforeProbe = candidateCalls;
    await user.click(within(drawer).getByRole('button', { name: '探测全部候选' }));
    await waitFor(() => expect(probeCalls).toBe(1));
    await waitFor(() => expect(operationCalls).toBeGreaterThanOrEqual(2), {
      timeout: 4000,
    });
    expect(
      await within(drawer).findByText('全部候选探测完成，候选健康与当前路径已刷新。'),
    ).toBeInTheDocument();
    await waitFor(() => expect(candidateCalls).toBeGreaterThan(callsBeforeProbe));
  });

  it('renders recent sample sparklines, failure points and no-trend placeholders', async () => {
    const chain = makeAutoChain();
    const measuredCandidate = makeCandidate({
      health: withRecentSamples(makeCandidate().health, [
        { at: '2026-12-19T00:01:00Z', latency_ms: 180, ok: true },
        { at: '2026-12-19T00:02:00Z', latency_ms: 200, ok: true },
        { at: '2026-12-19T00:03:00Z', latency_ms: 0, ok: false },
        { at: '2026-12-19T00:04:00Z', latency_ms: 190, ok: true },
      ]),
    });
    const unmeasuredCandidate = makeUnmeasuredCandidate();

    server.use(
      mockHttp.get('/api/v1/chains', ({ response }) =>
        response(200).json({ items: [chain], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/chains/{id}/candidates', ({ response }) =>
        response(200).json({
          items: [measuredCandidate, unmeasuredCandidate],
          next_cursor: null,
        }),
      ),
    );

    const { user } = renderChainsPage();
    expect(
      await screen.findByRole('tab', { name: /整路径自动/ }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: /整路径自动/ }));
    expect(await screen.findByText('自动链')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '查看 自动链 的候选' }));
    const drawer = await screen.findByRole('dialog', { name: '候选路径 · 自动链' });

    const measuredRow = (await within(drawer).findByText('nk_a → nk_b')).closest('tr');
    expect(measuredRow).not.toBeNull();
    const measured = within(measuredRow as HTMLElement);
    const chart = measured.getByRole('img', {
      name: '最近 4 次探测：成功 3，失败 1，最高 200 ms',
    });
    expect(chart).toBeInTheDocument();
    expect(chart.querySelector('polyline')).not.toBeNull();
    const circles = chart.querySelectorAll('circle');
    expect(circles).toHaveLength(4);
    expect(circles[2]).toHaveClass('text-danger');
    expect(circles[0]).toHaveClass('text-primary');
    expect(measured.queryByText('暂无趋势')).not.toBeInTheDocument();

    const unmeasuredRow = within(drawer).getByText('nk_c').closest('tr');
    expect(unmeasuredRow).not.toBeNull();
    const unmeasured = within(unmeasuredRow as HTMLElement);
    expect(unmeasured.getByText('暂无趋势')).toBeInTheDocument();
    expect(unmeasured.queryByRole('img')).not.toBeInTheDocument();
  });
});
