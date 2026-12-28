import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { components } from '@proxy-pool/api-client';
import { mockHttp, problemFixture } from '@proxy-pool/api-client/mocks';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { formatTimestamp } from '../../../shared/format/format';
import { streamManager, type SseEvent } from '../../../shared/realtime';
import { server } from '../../../shared/test-utils/server';
import type { NodeRow } from '../model';
import { NodeAccessSection } from '../components/NodeAccessSection';
import { nodeAccessQueryOptions, nodeQueryKeys } from '../queries';
import { useNodeRealtime } from '../realtime';

type NodeAccessView = components['schemas']['NodeAccessView'];
type NodeAccessPath = components['schemas']['NodeAccessPath'];
type NodeAccessCandidate = components['schemas']['NodeAccessCandidate'];
type NodeAccessHealth = NodeAccessCandidate['health'];
type Problem = components['schemas']['Problem'];
type Operation = components['schemas']['Operation'];

const CHECKED = '2026-12-18T05:00:00.000Z';
const LANDING = 'nk_landing';
const TRANSIT = 'nk_transit';
const OTHER = 'nk_other';

const notFoundProblem: Problem = {
  ...problemFixture,
  status: 404,
  title: 'Not Found',
  code: 'not_found',
  detail: 'node not found',
  trace_id: 'mock-trace-404',
};

const serverErrorProblem: Problem = {
  ...problemFixture,
  status: 500,
  title: 'Internal Server Error',
  code: 'internal',
  detail: 'boom',
  trace_id: 'mock-trace-500',
};

function makeNode(overrides: Partial<NodeRow> = {}): NodeRow {
  return {
    key: LANDING,
    name: '落地节点',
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

function healthFixture(overrides: Partial<NodeAccessHealth> = {}): NodeAccessHealth {
  return {
    state: 'healthy',
    latency_ms: 40,
    ewma_ms: 40,
    p95_ms: 44,
    jitter_ms: 2,
    success_count: 5,
    failure_count: 0,
    consecutive_failures: 0,
    sample_count: 5,
    last_error: '',
    checked_at: CHECKED,
    stale: false,
    source: 'probe',
    cooldown_until: null,
    updated_at: CHECKED,
    recent_samples: [],
    ...overrides,
  };
}

function unmeasuredHealth(): NodeAccessHealth {
  return healthFixture({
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
  });
}

function downHealth(): NodeAccessHealth {
  return healthFixture({
    state: 'down',
    latency_ms: null,
    ewma_ms: 0,
    p95_ms: 0,
    jitter_ms: 0,
    success_count: 0,
    failure_count: 3,
    consecutive_failures: 3,
    sample_count: 3,
    last_error: 'dial timeout',
  });
}

function pathFixture(overrides: Partial<NodeAccessPath> = {}): NodeAccessPath {
  return {
    path_key: 'path-transit',
    hops: [TRANSIT, LANDING],
    prefix: [TRANSIT],
    direct: false,
    selected: false,
    latency_ms: 40,
    ewma_ms: 40,
    p95_ms: 44,
    state: 'healthy',
    sample_count: 5,
    success_count: 5,
    failure_count: 0,
    stale: false,
    checked_at: CHECKED,
    source: 'probe',
    ...overrides,
  };
}

function directPath(overrides: Partial<NodeAccessPath> = {}): NodeAccessPath {
  return pathFixture({
    path_key: 'path-direct',
    hops: [LANDING],
    prefix: [],
    direct: true,
    latency_ms: 280,
    ewma_ms: 280,
    p95_ms: 300,
    sample_count: 4,
    success_count: 4,
    ...overrides,
  });
}

function candidateFixture(
  overrides: Partial<NodeAccessCandidate> = {},
): NodeAccessCandidate {
  return {
    path_key: 'path-transit',
    hops: [TRANSIT, LANDING],
    prefix: [TRANSIT],
    slot: 1,
    active: true,
    selected: false,
    health: healthFixture(),
    ...overrides,
  };
}

function candidatesFixture(): NodeAccessCandidate[] {
  return [
    candidateFixture({
      path_key: 'path-direct',
      hops: [LANDING],
      prefix: [],
      slot: 0,
      health: healthFixture({
        latency_ms: 280,
        ewma_ms: 280,
        p95_ms: 300,
        sample_count: 4,
        success_count: 4,
      }),
    }),
    candidateFixture({
      path_key: 'path-transit',
      selected: true,
      health: healthFixture(),
    }),
    candidateFixture({
      path_key: 'path-spare',
      hops: ['nk_spare', LANDING],
      prefix: ['nk_spare'],
      slot: 2,
      health: unmeasuredHealth(),
    }),
  ];
}

function viewFixture(overrides: Partial<NodeAccessView> = {}): NodeAccessView {
  return {
    node_key: LANDING,
    state: 'optimized',
    reason_code: 'transit_faster',
    detail: '中转快于直连，当前经 nk_transit 中转',
    demand: true,
    managed: true,
    chain_id: 9,
    chain_enabled: true,
    candidates_updated_at: CHECKED,
    current: pathFixture({ selected: true }),
    direct: directPath(),
    gain_ms: 240,
    gain_percent: 85.7,
    candidates: candidatesFixture(),
    measured_at: CHECKED,
    stale: false,
    waiting_reason: null,
    waiting_detail: '',
    last_attempt_at: null,
    queued_count: 0,
    untested_count: 0,
    transit_best_ms: null,
    transit_measured: 0,
    ...overrides,
  };
}

function operationFixture(overrides: Partial<Operation> = {}): Operation {
  return {
    id: 'op-access-measure-1',
    kind: 'node.access_measure',
    state: 'running',
    progress: { done: 0, total: 1 },
    result: null,
    error: null,
    created_at: CHECKED,
    started_at: CHECKED,
    finished_at: null,
    ...overrides,
  };
}

const activeClients: QueryClient[] = [];

function makeClient(): QueryClient {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  activeClients.push(client);
  return client;
}

function renderSection(node: NodeRow = makeNode()) {
  return render(
    <QueryClientProvider client={makeClient()}>
      <NodeAccessSection node={node} />
    </QueryClientProvider>,
  );
}

function installAccess(view: NodeAccessView) {
  server.use(
    mockHttp.get('/api/v1/nodes/{key}/access', ({ response }) => response(200).json(view)),
  );
}

function candidateRow(container: HTMLElement, pathKey: string): HTMLElement {
  const row = container.querySelector<HTMLElement>(
    `[data-access-candidate="${pathKey}"]`,
  );
  if (!row) throw new Error(`candidate row ${pathKey} not rendered`);
  return row;
}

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

function sseEvent(type: string, data: Record<string, unknown>): SseEvent {
  return {
    event: type,
    data: JSON.stringify({ seq: 1, type, at: CHECKED, data }),
  };
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
  vi.restoreAllMocks();
});

describe('NodeAccessSection', () => {
  it('shows the optimized path, both latencies, measurement times and gain', async () => {
    installAccess(viewFixture());
    const { container } = renderSection();

    expect(
      await screen.findByRole('heading', { name: '自动路径优化' }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        '普通端口按落地节点自动选择路径，程序负责探测与切换，无需创建链路；落地固定。',
      ),
    ).toBeInTheDocument();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('已优化');
    expect(screen.getByTestId('node-access-state')).toHaveAttribute(
      'data-access-state',
      'optimized',
    );
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '中转快于直连，已切换到中转路径',
    );
    expect(screen.getByTestId('node-access-detail')).toHaveTextContent(
      '中转快于直连，当前经 nk_transit 中转',
    );

    // Current path comes from current.hops/prefix, not from candidate latencies.
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent(
      'nk_transit → nk_landing',
    );
    expect(screen.getByTestId('node-access-direct-latency')).toHaveTextContent('280 ms');
    expect(screen.getByTestId('node-access-current-latency')).toHaveTextContent('40 ms');
    expect(
      screen.getAllByText(`测量时间：${formatTimestamp(CHECKED)}`).length,
    ).toBeGreaterThanOrEqual(2);
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent(
      '节省 240 ms · 86%',
    );

    const transitRow = candidateRow(container, 'path-transit');
    expect(transitRow).toHaveAttribute('data-selected', 'true');
    expect(within(transitRow).getByText('当前选中')).toBeInTheDocument();
    expect(within(transitRow).getByText('健康')).toBeInTheDocument();
    expect(within(transitRow).getByText('EWMA 40 ms · P95 44 ms')).toBeInTheDocument();
    expect(within(transitRow).getByText('100%')).toBeInTheDocument();
    expect(within(transitRow).getByText('测量时间：')).toBeInTheDocument();
    expect(within(transitRow).getByText(formatTimestamp(CHECKED))).toBeInTheDocument();

    const directRow = candidateRow(container, 'path-direct');
    expect(directRow).toHaveAttribute('data-selected', 'false');
    expect(within(directRow).queryByText('当前选中')).not.toBeInTheDocument();
    expect(within(directRow).getByText('EWMA 280 ms · P95 300 ms')).toBeInTheDocument();

    // An unmeasured candidate reads 未测 everywhere, never 0 ms.
    const spareRow = candidateRow(container, 'path-spare');
    expect(within(spareRow).getAllByText('未测')).toHaveLength(3);
    expect(within(spareRow).getByText('未知')).toBeInTheDocument();
    expect(within(spareRow).queryByText(/0 ms/)).not.toBeInTheDocument();
  });

  it('shows direct state without comparable data as 暂无可比数据', async () => {
    const direct = directPath({
      selected: true,
      latency_ms: 180,
      ewma_ms: 180,
      p95_ms: 200,
      sample_count: 3,
      success_count: 3,
    });
    installAccess(
      viewFixture({
        state: 'direct',
        reason_code: 'transit_unmeasured',
        detail: '中转路径尚未测量，暂用直连',
        current: direct,
        direct,
        gain_ms: null,
        gain_percent: null,
        candidates: [
          candidateFixture({
            path_key: 'path-direct',
            hops: [LANDING],
            prefix: [],
            slot: 0,
            selected: true,
            health: healthFixture({
              latency_ms: 180,
              ewma_ms: 180,
              p95_ms: 200,
              sample_count: 3,
              success_count: 3,
            }),
          }),
          candidateFixture({
            path_key: 'path-transit',
            slot: 1,
            health: unmeasuredHealth(),
          }),
        ],
      }),
    );
    const { container } = renderSection();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('直连');
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '中转候选尚未测量，暂用直连',
    );
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent('直连落地');
    expect(screen.getByTestId('node-access-direct-latency')).toHaveTextContent('180 ms');
    expect(screen.getByTestId('node-access-current-latency')).toHaveTextContent('180 ms');
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');

    const unmeasured = candidateRow(container, 'path-transit');
    expect(within(unmeasured).getAllByText('未测')).toHaveLength(3);
    // Exact "0 ms" would mean an unmeasured path was rendered as zero; a
    // measured "180 ms" legitimately contains the substring "0 ms".
    expect(screen.queryByText(/^0 ms$/)).not.toBeInTheDocument();
    expect(document.body).not.toHaveTextContent('最快');
  });

  it('reports a slower current path instead of a saving for a negative gain', async () => {
    const direct = directPath({
      selected: true,
      latency_ms: 140,
      ewma_ms: 140,
      p95_ms: 150,
      sample_count: 5,
      success_count: 5,
    });
    installAccess(
      viewFixture({
        state: 'direct',
        reason_code: 'direct_faster',
        detail: '直连快于中转，当前使用直连',
        current: direct,
        direct,
        gain_ms: -60,
        gain_percent: -42.86,
        candidates: [
          candidateFixture({
            path_key: 'path-direct',
            hops: [LANDING],
            prefix: [],
            slot: 0,
            selected: true,
            health: healthFixture({
              latency_ms: 140,
              ewma_ms: 140,
              p95_ms: 150,
              sample_count: 5,
              success_count: 5,
            }),
          }),
          candidateFixture({ path_key: 'path-transit', slot: 1 }),
        ],
      }),
    );
    renderSection();

    expect(await screen.findByTestId('node-access-gain')).toHaveTextContent(
      '当前路径更慢 60 ms',
    );
    expect(screen.getByTestId('node-access-gain')).not.toHaveTextContent('节省');
  });

  it('never derives the current latency from the fastest candidate', async () => {
    // The selected path is 200 ms while another candidate measured 10 ms: the
    // displayed current latency and the gain must follow the server's choice.
    const current = pathFixture({
      path_key: 'path-current',
      hops: ['nk_slow', LANDING],
      prefix: ['nk_slow'],
      selected: true,
      latency_ms: 200,
      ewma_ms: 200,
      p95_ms: 230,
      sample_count: 4,
      success_count: 4,
    });
    installAccess(
      viewFixture({
        state: 'optimized',
        reason_code: 'within_tolerance_or_dwell',
        detail: '当前经 nk_slow 的中转仍在驻留或容差内，暂不切换',
        current,
        gain_ms: null,
        gain_percent: null,
        candidates: [
          candidateFixture({
            path_key: 'path-current',
            hops: ['nk_slow', LANDING],
            prefix: ['nk_slow'],
            slot: 0,
            selected: true,
            health: healthFixture({
              latency_ms: 200,
              ewma_ms: 200,
              p95_ms: 230,
              sample_count: 4,
              success_count: 4,
            }),
          }),
          candidateFixture({
            path_key: 'path-faster',
            hops: ['nk_fast', LANDING],
            prefix: ['nk_fast'],
            slot: 1,
            health: healthFixture({
              latency_ms: 10,
              ewma_ms: 10,
              p95_ms: 12,
              sample_count: 4,
              success_count: 4,
            }),
          }),
        ],
      }),
    );
    const { container } = renderSection();

    expect(await screen.findByTestId('node-access-current-latency')).toHaveTextContent(
      '200 ms',
    );
    expect(screen.getByTestId('node-access-current-latency')).not.toHaveTextContent(
      '10 ms',
    );
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');
    expect(candidateRow(container, 'path-current')).toHaveAttribute(
      'data-selected',
      'true',
    );
    expect(candidateRow(container, 'path-faster')).toHaveAttribute(
      'data-selected',
      'false',
    );
  });

  it('shows unmeasured + not_demanded without inventing data', async () => {
    installAccess(
      viewFixture({
        state: 'unmeasured',
        reason_code: 'not_demanded',
        detail: '该节点尚未被普通端口或指定端口使用，保持直连',
        demand: false,
        managed: false,
        chain_id: null,
        chain_enabled: false,
        candidates_updated_at: null,
        current: null,
        direct: null,
        gain_ms: null,
        gain_percent: null,
        candidates: [],
        measured_at: null,
      }),
    );
    renderSection();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('未测');
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '尚未被普通端口或指定端口使用，保持直连',
    );
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent(
      '未测量（仍按直连）',
    );
    expect(screen.getByTestId('node-access-direct-latency')).toHaveTextContent('未测');
    expect(screen.getByTestId('node-access-current-latency')).toHaveTextContent('未测');
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');
    expect(screen.getByText('暂无候选路径。')).toBeInTheDocument();
    expect(screen.getByText('未创建')).toBeInTheDocument();
    expect(screen.getByText('尚未刷新')).toBeInTheDocument();
    expect(document.body).not.toHaveTextContent('0 ms');
    expect(document.body).not.toHaveTextContent('最快');
  });

  it('shows an unavailable landing with the direct path marked 直连不可用', async () => {
    const direct = directPath({
      state: 'down',
      latency_ms: null,
      ewma_ms: 0,
      p95_ms: 0,
      sample_count: 3,
      success_count: 0,
      failure_count: 3,
    });
    installAccess(
      viewFixture({
        state: 'unavailable',
        reason_code: 'landing_unavailable',
        detail: '落地节点直连不可用且无可用中转路径',
        current: null,
        direct,
        gain_ms: null,
        gain_percent: null,
        measured_at: null,
        candidates: [
          candidateFixture({
            path_key: 'path-direct',
            hops: [LANDING],
            prefix: [],
            slot: 0,
            health: downHealth(),
          }),
          candidateFixture({
            path_key: 'path-transit',
            slot: 1,
            health: unmeasuredHealth(),
          }),
        ],
      }),
    );
    renderSection();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('不可用');
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '落地节点直连不可用且无可用中转路径',
    );
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent(
      '不可用：无可用路径',
    );
    expect(screen.getByTestId('node-access-direct-latency')).toHaveTextContent(
      '直连不可用',
    );
    expect(screen.getByTestId('node-access-current-latency')).toHaveTextContent('不可用');
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');
  });

  it('shows the disabled state', async () => {
    installAccess(
      viewFixture({
        state: 'disabled',
        reason_code: 'disabled',
        detail: '节点已禁用，不参与自动路径优化',
        demand: false,
        managed: false,
        chain_id: null,
        chain_enabled: false,
        candidates_updated_at: null,
        current: null,
        direct: null,
        gain_ms: null,
        gain_percent: null,
        candidates: [],
        measured_at: null,
      }),
    );
    renderSection();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('已停用');
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '节点已停用，不参与自动路径优化',
    );
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent('已停用');
  });

  it('shows pending_engine with unmeasured candidates', async () => {
    installAccess(
      viewFixture({
        state: 'unmeasured',
        reason_code: 'pending_engine',
        detail: '引擎构建中，候选出站尚未就绪，暂按直连处理',
        current: null,
        direct: null,
        gain_ms: null,
        gain_percent: null,
        measured_at: null,
        candidates: [
          candidateFixture({
            path_key: 'path-transit',
            health: unmeasuredHealth(),
          }),
        ],
      }),
    );
    const { container } = renderSection();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('未测');
    expect(screen.getByTestId('node-access-reason')).toHaveTextContent(
      '引擎构建中，候选出站尚未就绪',
    );
    expect(screen.getByTestId('node-access-current-path')).toHaveTextContent(
      '未测量（仍按直连）',
    );
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');
    const row = candidateRow(container, 'path-transit');
    expect(within(row).getAllByText('未测')).toHaveLength(3);
    expect(document.body).not.toHaveTextContent('0 ms');
  });

  it('renders an API 404 as a removed node and offers retry', async () => {
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ response }) =>
        response(404).json(notFoundProblem),
      ),
    );
    renderSection();

    expect(await screen.findByRole('alert')).toHaveTextContent(
      '节点不存在或已被移除，无法读取自动路径优化状态。',
    );
    expect(screen.getByRole('button', { name: '重试' })).toBeInTheDocument();
  });

  it('shows the API error detail and refetches on retry', async () => {
    let calls = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ response }) => {
        calls += 1;
        if (calls === 1) return response(500).json(serverErrorProblem);
        return response(200).json(viewFixture());
      }),
    );
    const user = userEvent.setup();
    renderSection();

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('加载自动路径优化失败：boom');
    await user.click(screen.getByRole('button', { name: '重试' }));
    await waitFor(() => expect(calls).toBe(2));
    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('已优化');
  });
});

describe('NodeAccessSection freshness and waiting details', () => {
  it('shows stale invalidation, waiting reason/detail, queue counts and informational transit best without an old gain', async () => {
    installAccess(
      viewFixture({
        stale: true,
        waiting_reason: 'capacity',
        waiting_detail: '受管链数量达到上限，等待下一轮名额',
        last_attempt_at: '2026-12-18T04:30:00.000Z',
        queued_count: 3,
        untested_count: 2,
        transit_best_ms: 35,
        transit_measured: 2,
        gain_ms: 120,
        gain_percent: 60,
      }),
    );
    renderSection();

    expect(await screen.findByTestId('node-access-stale')).toHaveTextContent(
      '上次测量结果已失效',
    );
    const waiting = screen.getByTestId('node-access-waiting');
    expect(waiting).toHaveTextContent('受管链容量不足');
    expect(waiting).toHaveTextContent('capacity');
    expect(waiting).toHaveTextContent('受管链数量达到上限，等待下一轮名额');
    expect(screen.getByTestId('node-access-queued-count')).toHaveTextContent('3');
    expect(screen.getByTestId('node-access-untested-count')).toHaveTextContent('2');
    expect(screen.getByTestId('node-access-last-attempt')).toHaveTextContent(
      formatTimestamp('2026-12-18T04:30:00.000Z'),
    );
    expect(screen.getByTestId('node-access-transit-best')).toHaveTextContent(
      '35 ms（已测 2 条中转候选）',
    );
    expect(screen.getByTestId('node-access-transit-best').parentElement).toHaveTextContent(
      '仅信息展示，不构成收益或准入',
    );
    // The stale gain is not presented as a current saving.
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent(
      '上次结果已失效，重测后重新计算',
    );
    expect(screen.getByTestId('node-access-gain')).not.toHaveTextContent('节省');
  });

  it('shows a transit best sample for information only and never as a gain when unmeasured', async () => {
    installAccess(
      viewFixture({
        state: 'unmeasured',
        reason_code: 'direct_unmeasured',
        current: null,
        direct: null,
        gain_ms: null,
        gain_percent: null,
        candidates: [],
        measured_at: null,
        transit_best_ms: 25,
        transit_measured: 1,
      }),
    );
    renderSection();

    expect(
      await screen.findByTestId('node-access-transit-best'),
    ).toHaveTextContent('25 ms（已测 1 条中转候选）');
    expect(screen.getByTestId('node-access-gain')).toHaveTextContent('暂无可比数据');
    expect(screen.getByTestId('node-access-gain')).not.toHaveTextContent('节省');
    expect(screen.getByTestId('node-access-gain')).not.toHaveTextContent('25 ms');
    expect(screen.getByTestId('node-access-measured-at')).toHaveTextContent('未测');
  });
});

describe('NodeAccessSection reason_code labels', () => {
  const reasonCases: Array<[NodeAccessView['reason_code'], string]> = [
    ['transit_faster', '中转快于直连，已切换到中转路径'],
    ['direct_faster', '直连快于中转，当前使用直连'],
    ['direct_unmeasured', '直连尚未测量'],
    ['transit_unmeasured', '中转候选尚未测量，暂用直连'],
    ['within_tolerance_or_dwell', '收益仍在容差或驻留期内，暂不切换'],
    ['direct_unavailable', '直连不可用，经中转访问'],
    ['landing_unavailable', '落地节点直连不可用且无可用中转路径'],
    ['no_usable_path', '暂无可用路径'],
    ['pending_engine', '引擎构建中，候选出站尚未就绪'],
    ['not_demanded', '尚未被普通端口或指定端口使用，保持直连'],
    ['no_candidates', '尚未生成可用的自动优化候选路径'],
    ['cap_exceeded', '受管自动优化链数量已达上限，暂保持直连'],
    ['budget_exhausted', '中转出站预算不足，暂保持直连'],
    ['disabled', '节点已停用，不参与自动路径优化'],
    ['direct_within_limit', '直连已满足所有匹配端口的延迟上限，无需探索中转'],
    ['queued', '已进入后台探索队列，等待测量名额'],
    ['backoff', '中转探索处于无收益退避期，暂时保持当前路径'],
    ['no_source', '节点没有可用来源或配置无效，不参与自动路径探索'],
  ];

  it.each(reasonCases)('maps %s to a Chinese explanation', async (code, label) => {
    installAccess(viewFixture({ reason_code: code }));
    renderSection();
    expect(await screen.findByTestId('node-access-reason')).toHaveTextContent(label);
  });
});

describe('NodeAccessSection measure action', () => {
  it('submits a measure operation, polls it and refreshes access, status/list and candidate views', async () => {
    let accessCalls = 0;
    let statusCalls = 0;
    let listCalls = 0;
    let chainCandidateCalls = 0;
    let portCandidateCalls = 0;
    let postedKey: string | null = null;
    let idempotencyHeader: string | null = null;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) => {
        accessCalls += 1;
        if (params.key !== LANDING) return response(404).json(notFoundProblem);
        return response(200).json(
          accessCalls === 1
            ? viewFixture({
                state: 'unmeasured',
                reason_code: 'direct_unmeasured',
                detail: '尚未测量路径',
                candidates: [],
                current: null,
                direct: null,
                gain_ms: null,
                gain_percent: null,
                measured_at: null,
              })
            : viewFixture(),
        );
      }),
      mockHttp.post(
        '/api/v1/nodes/{key}/access/measure',
        ({ request, params, response }) => {
          postedKey = params.key;
          idempotencyHeader = request.headers.get('Idempotency-Key');
          return response(202).json(
            operationFixture({
              id: 'op-access-measure-1',
              state: 'running',
            }),
            { headers: { Location: '/api/v1/operations/op-access-measure-1' } },
          );
        },
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ params, response }) => {
        if (params.id !== 'op-access-measure-1') {
          return response(404).json(notFoundProblem);
        }
        return response(200).json(
          operationFixture({
            id: 'op-access-measure-1',
            state: 'succeeded',
            progress: { done: 1, total: 1 },
            result: {
              node_key: LANDING,
              created: true,
              managed: true,
              probed: true,
              waiting_reason: null,
            },
            finished_at: CHECKED,
          }),
        );
      }),
    );
    function MeasureDependentsProbe() {
      useQuery({
        queryKey: nodeQueryKeys.list,
        queryFn: async () => {
          listCalls += 1;
          return null;
        },
      });
      useQuery({
        queryKey: nodeQueryKeys.status,
        queryFn: async () => {
          statusCalls += 1;
          return null;
        },
      });
      useQuery({
        queryKey: ['nodes', 'chain-candidates', 9],
        queryFn: async () => {
          chainCandidateCalls += 1;
          return null;
        },
      });
      useQuery({
        queryKey: ['ports', 'entry-candidates', 'specify', 1],
        queryFn: async () => {
          portCandidateCalls += 1;
          return null;
        },
      });
      return null;
    }

    const user = userEvent.setup();
    render(
      <QueryClientProvider client={makeClient()}>
        <NodeAccessSection node={makeNode()} />
        <MeasureDependentsProbe />
      </QueryClientProvider>,
    );
    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('未测');
    await waitFor(() => {
      expect(listCalls).toBe(1);
      expect(statusCalls).toBe(1);
      expect(chainCandidateCalls).toBe(1);
      expect(portCandidateCalls).toBe(1);
    });

    await user.click(screen.getByRole('button', { name: '立即测路径' }));
    await waitFor(() => expect(postedKey).toBe(LANDING));
    expect(idempotencyHeader).toBeTruthy();

    expect(await screen.findByTestId('node-access-state')).toHaveTextContent(
      '已优化',
    );
    expect(screen.getByTestId('node-access-measure-notice')).toHaveTextContent(
      '测路径已完成，已刷新当前路径测量。',
    );
    await waitFor(() => {
      expect(accessCalls).toBe(2);
      expect(statusCalls).toBe(2);
      expect(listCalls).toBe(2);
      expect(chainCandidateCalls).toBe(2);
      expect(portCandidateCalls).toBe(2);
    });
  });

  it('reports a failed measure operation without refreshing the access view', async () => {
    let accessCalls = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ response }) => {
        accessCalls += 1;
        return response(200).json(viewFixture());
      }),
      mockHttp.post('/api/v1/nodes/{key}/access/measure', ({ response }) =>
        response(202).json(
          operationFixture({ id: 'op-access-measure-fail', state: 'running' }),
        ),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(
          operationFixture({
            id: 'op-access-measure-fail',
            state: 'failed',
            error: { code: 'internal', detail: 'measurement backend rejected' },
            finished_at: CHECKED,
          }),
        ),
      ),
    );
    const user = userEvent.setup();
    renderSection();
    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('已优化');

    await user.click(screen.getByRole('button', { name: '立即测路径' }));
    await waitFor(() =>
      expect(screen.getByTestId('node-access-measure-notice')).toHaveTextContent(
        '测路径失败：measurement backend rejected',
      ),
    );
    expect(accessCalls).toBe(1);
  });
});

describe('node access realtime invalidation', () => {
  function AccessHarness({ keys }: { keys: string[] }) {
    useNodeRealtime();
    return (
      <>
        {keys.map((key) => (
          <AccessProbe key={key} nodeKey={key} />
        ))}
      </>
    );
  }

  function AccessProbe({ nodeKey }: { nodeKey: string }) {
    useQuery(nodeAccessQueryOptions(nodeKey));
    return null;
  }

  it('invalidates by landing node on chain.node_switched and refreshes on probe completion', async () => {
    const gets: Record<string, number> = { [LANDING]: 0, [OTHER]: 0 };
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) => {
        gets[params.key] = (gets[params.key] ?? 0) + 1;
        return response(200).json(viewFixture({ node_key: params.key }));
      }),
    );
    const send = captureStreamEvents();
    const client = makeClient();

    render(
      <QueryClientProvider client={client}>
        <AccessHarness keys={[LANDING, OTHER]} />
      </QueryClientProvider>,
    );
    await waitFor(() => {
      expect(gets[LANDING]).toBe(1);
      expect(gets[OTHER]).toBe(1);
    });

    // A switch event with landing_node_key refreshes only that landing.
    send(
      sseEvent('chain.node_switched', {
        chain_id: 9,
        managed: true,
        landing_node_key: LANDING,
      }),
    );
    await waitFor(() => expect(gets[LANDING]).toBe(2));
    expect(gets[OTHER]).toBe(1);

    // Probe completion refreshes the (active) access views.
    send(
      sseEvent('probe.sweep_finished', { total: 2, failed: 0, suspect: false, applied: true }),
    );
    await waitFor(() => {
      expect(gets[LANDING]).toBe(3);
      expect(gets[OTHER]).toBe(2);
    });

    // A health change refreshes only that node's access view.
    send(sseEvent('node.health_changed', { node_key: OTHER, state: 'down', latency_ms: null }));
    await waitFor(() => expect(gets[OTHER]).toBe(3));
    expect(gets[LANDING]).toBe(3);

    // An older payload without landing_node_key still refreshes every access
    // view: only active observers refetch, so the fan-out is bounded.
    send(sseEvent('chain.node_switched', { chain_id: 9, managed: true }));
    await waitFor(() => {
      expect(gets[LANDING]).toBe(4);
      expect(gets[OTHER]).toBe(4);
    });
  });

  it('refreshes the measured landing on node.access_measured and all access views on engine.rebuilt', async () => {
    const gets: Record<string, number> = { [LANDING]: 0, [OTHER]: 0 };
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) => {
        gets[params.key] = (gets[params.key] ?? 0) + 1;
        return response(200).json(viewFixture({ node_key: params.key }));
      }),
    );
    const send = captureStreamEvents();
    render(
      <QueryClientProvider client={makeClient()}>
        <AccessHarness keys={[LANDING, OTHER]} />
      </QueryClientProvider>,
    );
    await waitFor(() => {
      expect(gets[LANDING]).toBe(1);
      expect(gets[OTHER]).toBe(1);
    });

    send(
      sseEvent('node.access_measured', {
        chain_id: 9,
        node_key: OTHER,
        managed: true,
        candidates_updated_at: CHECKED,
      }),
    );
    await waitFor(() => expect(gets[OTHER]).toBe(2));
    expect(gets[LANDING]).toBe(1);

    send(
      sseEvent('engine.rebuilt', {
        hash: 'hash-2',
        generation: 2,
        outbounds: 4,
      }),
    );
    await waitFor(() => {
      expect(gets[LANDING]).toBe(2);
      expect(gets[OTHER]).toBe(3);
    });
  });

  it('cancels an in-flight access GET and refetches when chain.node_switched arrives first', async () => {
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const send = captureStreamEvents();
    let calls = 0;
    server.use(
      mockHttp.get('/api/v1/nodes/{key}/access', async ({ response }) => {
        calls += 1;
        const first = calls === 1;
        if (first) await gate;
        return response(200).json(
          first
            ? viewFixture({
                state: 'direct',
                current: directPath({ selected: true }),
                reason_code: 'direct_faster',
                gain_ms: null,
                gain_percent: null,
                detail: '直连',
              })
            : viewFixture(),
        );
      }),
    );
    function QaAccessHarness() {
      useNodeRealtime();
      return <NodeAccessSection node={makeNode()} />;
    }
    render(
      <QueryClientProvider client={makeClient()}>
        <QaAccessHarness />
      </QueryClientProvider>,
    );
    await waitFor(() => expect(calls).toBe(1));

    // The switch event arrives while the initial GET is still pending: the
    // stale request is cancelled instead of being left to overwrite the
    // cache, and a fresh read replaces it.
    send(
      sseEvent('chain.node_switched', {
        chain_id: 9,
        managed: true,
        landing_node_key: LANDING,
      }),
    );
    releaseGate();
    expect(await screen.findByTestId('node-access-state')).toHaveTextContent('已优化');
    await waitFor(() => expect(calls).toBe(2));
  });

  it('configures a 15s polling fallback for the open access view', () => {
    const options = nodeAccessQueryOptions(LANDING);
    expect(options.refetchInterval).toBe(15_000);
    expect(options.staleTime).toBe(15_000);
  });
});
