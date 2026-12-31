import './test-env';
import type { components } from '@proxy-pool/api-client';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { server } from '../../shared/test-utils/server';

type StatusResponse = components['schemas']['StatusResponse'];
type CatalogSnapshot = components['schemas']['CatalogSnapshot'];
type Diagnostics = components['schemas']['Diagnostics'];
type NodeStatusView = components['schemas']['NodeStatusView'];
type Operation = components['schemas']['Operation'];
type ReadyResponse = components['schemas']['ReadyResponse'];
type Problem = components['schemas']['Problem'];

const engineFixture: components['schemas']['EngineStatus'] = {
  hash: 'abc123def456',
  state: 'ready',
  generation: 7,
  outbounds: 12,
  since: '2026-12-18T05:00:00Z',
};

const countsFixture: components['schemas']['CatalogCounts'] = {
  nodes: 10,
  entries: 2,
  node_access_landings: 1,
  sources: 3,
  zones: 4,
};

const healthCountsFixture: components['schemas']['HealthCounts'] = {
  total: 10,
  healthy: 8,
  degraded: 1,
  down: 1,
  unknown: 0,
  stale: 0,
};

const nodeHealthFixture: components['schemas']['Health'] = {
  state: 'healthy',
  latency_ms: 120,
  checked_at: '2026-12-18T05:01:00Z',
  success_streak: 3,
  fail_streak: 0,
  last_error: '',
  stale: false,
  source: 'probe',
  cooldown_until: null,
};

const statusFixture: StatusResponse = {
  ok: true,
  version: '1.2.3',
  commit: 'deadbeef',
  go_version: 'go1.27.4',
  uptime_s: 90061,
  engine: engineFixture,
  counts: countsFixture,
  health: healthCountsFixture,
};

const readyFixture: ReadyResponse = { ready: true, version: '1.2.3', engine: engineFixture };

function makeNode(
  key: string,
  name: string,
  country: string,
): CatalogSnapshot['nodes'][number] {
  return {
    key,
    name,
    protocol: 'anytls',
    server: `${key}.example.com`,
    port: 443,
    transport: { type: '', path: '', host: '', service_name: '' },
    security: { type: 'tls', sni: '' },
    sources: [{ source_id: 1, present: true }],
    country,
    country_source: country ? 'geoip' : '',
    disabled: false,
    tags: [],
    note: '',
    first_seen_at: '2026-12-18T04:00:00Z',
    last_seen_at: '2026-12-18T05:00:00Z',
    revision: 'rev-1',
  };
}

const snapshotFixture: CatalogSnapshot = {
  revision: 'rev-42',
  generated_at: '2026-12-18T05:05:00Z',
  engine: engineFixture,
  nodes: [
    makeNode('nk_measured', 'Tokyo 01', ''),
    makeNode('nk_jp', 'Japan 02', 'JP'),
    makeNode('nk_unknown', 'Mystery 03', ''),
  ],
  entries: [
    {
      id: 1,
      name: 'entry-a',
      listen_host: '127.0.0.1',
      port: 1080,
      enabled: true,
      strategy: 'rotate',
      filter: { countries: [], protocols: [], source_ids: [], tags: [] },
      system_slot: '',
      category_id: null,
      listener: { state: 'running', error: '', since: '2026-12-18T05:00:00Z' },
      revision: 'rev-entry-1',
      created_at: '2026-12-18T04:00:00Z',
      updated_at: '2026-12-18T05:00:00Z',
    },
    {
      id: 2,
      name: 'entry-b',
      listen_host: '127.0.0.1',
      port: 1081,
      enabled: true,
      strategy: 'rotate',
      filter: { countries: [], protocols: [], source_ids: [], tags: [] },
      system_slot: '',
      category_id: null,
      listener: {
        state: 'error',
        error: 'bind: address already in use',
        since: '2026-12-18T05:01:00Z',
      },
      revision: 'rev-entry-2',
      created_at: '2026-12-18T04:00:00Z',
      updated_at: '2026-12-18T05:01:00Z',
    },
  ],
  node_access_landings: [],
  zones: [],
  counts: countsFixture,
};

const measuredProfile: components['schemas']['NodeProfile'] & {
  latitude: number;
  longitude: number;
} = {
  exit_ip: '203.0.113.10',
  country: '',
  city: 'Tokyo',
  asn: 64500,
  org: 'Example Net',
  purity: { score: 96, label: 'clean', factors: [], rules_version: 'rules-1' },
  updated_at: '2026-12-18T05:02:00Z',
  latitude: 35.68,
  longitude: 139.76,
};

const nodeStatusFixture: NodeStatusView = {
  revision: 'ns-rev-1',
  items: [
    { node_key: 'nk_measured', health: nodeHealthFixture, profile: measuredProfile },
    { node_key: 'nk_jp', health: nodeHealthFixture, profile: null },
    { node_key: 'nk_unknown', health: nodeHealthFixture, profile: null },
  ],
};

const diagnosticsFixture: Diagnostics = {
  generated_at: '2026-12-18T05:10:00Z',
  version: 'diag-9.9.9',
  engine: engineFixture,
  counts: countsFixture,
  listeners: [
    { entry_id: 1, state: 'running', error: '', addr: '127.0.0.1:1080' },
    {
      entry_id: 2,
      state: 'error',
      error: 'bind: address already in use',
      code: 'port_in_use',
      addr: '127.0.0.1:1081',
    },
  ],
  health: healthCountsFixture,
};

const operationFixture: Operation = {
  id: 'op-1',
  kind: 'engine.reconcile',
  state: 'succeeded',
  progress: { done: 1, total: 1 },
  result: { engine_hash: 'op-hash-999' },
  error: null,
  created_at: '2026-12-18T05:06:00Z',
  started_at: '2026-12-18T05:06:01Z',
  finished_at: '2026-12-18T05:06:02Z',
};

const internalProblem: Problem = {
  type: 'https://proxy-pool.local/problems/internal',
  title: 'Internal error',
  status: 500,
  code: 'internal',
  detail: 'status query exploded',
  instance: '/api/v1/status',
  trace_id: 'trace-status-1',
};

const diagnosticsProblem: Problem = {
  ...internalProblem,
  detail: 'diagnostics exploded',
  instance: '/api/v1/diagnostics',
  trace_id: 'trace-diag-1',
};

function installHappyHandlers(): void {
  server.use(
    mockHttp.get('/api/v1/status', ({ response }) => response(200).json(statusFixture)),
    mockHttp.get('/readyz', ({ response }) => response(200).json(readyFixture)),
    mockHttp.get('/api/v1/snapshot', ({ response }) => response(200).json(snapshotFixture)),
    mockHttp.get('/api/v1/node-status', ({ response }) => response(200).json(nodeStatusFixture)),
    mockHttp.get('/api/v1/diagnostics', ({ response }) => response(200).json(diagnosticsFixture)),
  );
}

async function renderOverview() {
  // Imported after MSW is listening so the shared API client captures the
  // intercepted fetch (the singleton is created at module import time).
  const { OverviewPage } = await import('./OverviewPage');
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <OverviewPage />
    </QueryClientProvider>,
  );
}

describe('OverviewPage', () => {
  beforeEach(() => {
    localStorage.clear();
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null);
  });

  afterEach(() => {
    cleanup();
  });

  it('renders merged service/engine/counts/listeners/diagnostics and the node globe', async () => {
    installHappyHandlers();
    await renderOverview();

    expect(await screen.findByText('1.2.3')).toBeInTheDocument();
    expect(screen.getByText('abc123def456')).toBeInTheDocument();
    expect(screen.getByText('entry-a')).toBeInTheDocument();
    expect(screen.getByText('entry-b')).toBeInTheDocument();
    expect(screen.getByTestId('count-nodes')).toHaveTextContent('10');
    expect(screen.getByTestId('count-entries')).toHaveTextContent('2');
    expect(screen.getByTestId('count-node_access_landings')).toHaveTextContent('1');
    expect(screen.getByTestId('count-sources')).toHaveTextContent('3');
    expect(screen.getByTestId('count-zones')).toHaveTextContent('4');
    expect(
      await screen.findByText('监听器异常：entry-b（127.0.0.1:1081）'),
    ).toBeInTheDocument();
    expect(screen.getAllByText('bind: address already in use').length).toBeGreaterThan(0);
    expect(screen.getAllByText('已就绪').length).toBeGreaterThan(0);

    // Merged status-page content: health summary, diagnostics metadata/code.
    expect(
      screen.getByText(/总 10 · healthy 8 · degraded 1 · down 1 · unknown 0 · stale 0/),
    ).toBeInTheDocument();
    expect(screen.getByText(/diag-9\.9\.9/)).toBeInTheDocument();
    expect(screen.getByText(/port_in_use/)).toBeInTheDocument();

    // Globe statistics from snapshot + node-status profiles/country estimates.
    expect(screen.getByTestId('globe-count')).toHaveTextContent(
      '已定位 2 / 3（实测 1 · 按地区估算 1） · 未定位 1',
    );
    expect(screen.getByLabelText('选择节点')).toBeInTheDocument();
    expect(screen.getByText(/当前环境不支持 Canvas 绘制/)).toBeInTheDocument();
  });

  it('shows the RFC 9457 problem when the status endpoint fails', async () => {
    installHappyHandlers();
    server.use(
      mockHttp.get('/api/v1/status', ({ response }) => response(500).json(internalProblem)),
    );
    await renderOverview();

    const alerts = await screen.findAllByRole('alert');
    expect(alerts[0]).toHaveTextContent('Internal error');
    expect(alerts[0]).toHaveTextContent('status query exploded');
    expect(alerts[0]).toHaveTextContent('trace-status-1');
    expect(screen.getAllByRole('button', { name: '重试' }).length).toBeGreaterThan(0);
    // Other sections still render independently.
    expect(screen.getByText('entry-a')).toBeInTheDocument();
  });

  it('shows diagnostics failures without hiding service/engine/listeners from snapshot', async () => {
    installHappyHandlers();
    server.use(
      mockHttp.get('/api/v1/diagnostics', ({ response }) =>
        response(500).json(diagnosticsProblem),
      ),
    );
    await renderOverview();

    const alerts = await screen.findAllByRole('alert');
    expect(alerts[0]).toHaveTextContent('Internal error');
    expect(alerts[0]).toHaveTextContent('diagnostics exploded');
    expect(alerts[0]).toHaveTextContent('trace-diag-1');
    expect(screen.getByText('abc123def456')).toBeInTheDocument();
    expect(screen.getByText('1.2.3')).toBeInTheDocument();
    expect(screen.getByText('entry-a')).toBeInTheDocument();
  });

  it('renders draining banner and the engine last failure', async () => {
    installHappyHandlers();
    const drainingEngine = {
      ...engineFixture,
      state: 'draining' as const,
      last_error: 'drain timeout; force-closed 2 connections',
    };
    server.use(
      mockHttp.get('/api/v1/status', ({ response }) =>
        response(200).json({ ...statusFixture, engine: drainingEngine }),
      ),
    );
    await renderOverview();

    expect(
      await screen.findByText('引擎处于 draining（排空中）：旧引擎正在等待连接排空。'),
    ).toBeInTheDocument();
    expect(screen.getAllByText('排空中').length).toBeGreaterThan(0);
    expect(
      screen.getByText('drain timeout; force-closed 2 connections'),
    ).toBeInTheDocument();
  });

  it('triggers reconcile, shows the accepted operation progress and polls the operation', async () => {
    installHappyHandlers();
    server.use(
      mockHttp.post('/api/v1/engine/reconcile', ({ response }) =>
        response(202).json(operationFixture, {
          headers: { Location: '/api/v1/operations/op-1' },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ params, response }) =>
        response(200).json({
          ...operationFixture,
          id: params.id,
        }),
      ),
    );
    const user = userEvent.setup();
    await renderOverview();

    await user.click(await screen.findByRole('button', { name: '手动 reconcile' }));

    const panel = await screen.findByTestId('operation-panel');
    expect(within(panel).getByText('op-1')).toBeInTheDocument();
    expect(within(panel).getByText('成功')).toBeInTheDocument();
    expect(within(panel).getByText(/进度 1 \/ 1/)).toBeInTheDocument();
    expect(panel).toHaveTextContent('op-hash-999');
  });
});
