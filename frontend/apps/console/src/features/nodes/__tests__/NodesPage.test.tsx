import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ComponentType } from 'react';
import type { components } from '@proxy-pool/api-client';
import {
  mockHttp,
  problemFixture,
} from '@proxy-pool/api-client/mocks';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { formatTime } from '../../../shared/format/format';
import { streamManager, type SseEvent } from '../../../shared/realtime';
import { server } from '../../../shared/test-utils/server';
import type { NodeProfile } from '../model';

vi.hoisted(() => {
  const env = (
    globalThis as unknown as {
      process?: { env?: Record<string, string | undefined> };
    }
  ).process?.env;
  if (env?.NODE_ENV === 'production') {
    env.NODE_ENV = 'test';
  }
});

let NodesPage!: ComponentType;

beforeAll(async () => {
  // Load the feature after setup.ts has started MSW so the shared API client
  // captures the intercepted fetch implementation.
  ({ NodesPage } = await import('../index'));
});

type CatalogSnapshot = components['schemas']['CatalogSnapshot'];
type Health = components['schemas']['Health'];
type Node = components['schemas']['Node'];
type NodeBase = components['schemas']['NodeBase'];
type NodeStatusItem = components['schemas']['NodeStatusItem'];
type NodeStatusView = components['schemas']['NodeStatusView'];
type Operation = components['schemas']['Operation'];

const FIRST_SEEN = '2026-12-18T04:00:00.000Z';
const LAST_SEEN = '2026-12-18T05:00:00.000Z';
const CHECKED = '2026-12-18T05:01:00.000Z';
const UPDATED = '2026-12-18T05:02:00.000Z';
/** Far-future abnormal-disable deadline so the derived state stays `down`. */
const DISABLED_UNTIL = '2099-01-02T03:04:05.000Z';

function makeBase(partial: Partial<NodeBase> & Pick<NodeBase, 'key' | 'name'>): NodeBase {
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
    first_seen_at: FIRST_SEEN,
    last_seen_at: LAST_SEEN,
    revision: 'rev-1',
    ...partial,
  };
}

function makeHealth(overrides: Partial<Health> = {}): Health {
  return {
    latency_ms: 120,
    checked_at: CHECKED,
    fail_streak: 0,
    last_error: '',
    disabled_until: null,
    ...overrides,
  };
}

const tokyoProfile: NodeProfile = {
  exit_ip: '203.0.113.10',
  country: 'JP',
  city: 'Tokyo',
  region: 'Tokyo',
  latitude: 35.68,
  longitude: 139.69,
  network_type: 'residential',
  geo_source: 'ip-api',
  hosting: false,
  proxy: false,
  asn: 64500,
  org: 'Example Net',
  purity: {
    score: 96,
    label: 'clean',
    factors: [
      {
        rule: 'datacenter.asn',
        label: '数据中心 ASN',
        delta: -20,
        detail: 'ASN 64500 属于数据中心段',
      },
      {
        rule: 'tor.exit',
        label: 'Tor 出口',
        delta: 0,
        detail: '未命中 Tor 出口列表',
      },
    ],
    rules_version: 'rules-2026-12',
  },
  updated_at: UPDATED,
};

const singaporeProfile: NodeProfile = {
  exit_ip: '198.51.100.24',
  country: 'SG',
  city: 'Singapore',
  region: 'Central Singapore',
  latitude: 1.35,
  longitude: 103.82,
  network_type: 'datacenter',
  geo_source: 'ipinfo',
  hosting: true,
  proxy: false,
  asn: 64501,
  org: 'Example SG',
  purity: {
    score: 42,
    label: 'suspicious',
    factors: [
      {
        rule: 'proxy.headers',
        label: '代理响应头',
        delta: -30,
        detail: '响应包含代理特征头',
      },
    ],
    rules_version: 'rules-2026-12',
  },
  updated_at: UPDATED,
};

const tokyoBase = makeBase({
  key: 'nk_tokyo',
  name: 'Tokyo 01',
  protocol: 'vmess',
  server: 'jp.example.com',
  port: 443,
  country: 'JP',
  tags: ['premium', 'fast'],
  revision: 'rev-tokyo-1',
});

const frankfurtBase = makeBase({
  key: 'nk_frankfurt',
  name: 'Frankfurt 01',
  protocol: 'vless',
  server: 'de.example.com',
  port: 8443,
  transport: { type: 'grpc', path: '', host: '', service_name: 'svc' },
  security: { type: 'reality', sni: 'de.example.com' },
  sources: [{ source_id: 2, present: true }],
  country: 'DE',
  revision: 'rev-frankfurt-1',
});

const singaporeBase = makeBase({
  key: 'nk_singapore',
  name: 'Singapore 01',
  protocol: 'trojan',
  server: 'sg.example.com',
  port: 443,
  sources: [
    { source_id: 1, present: true },
    { source_id: 2, present: false },
  ],
  country: 'SG',
  disabled: true,
  tags: ['backup'],
  revision: 'rev-singapore-1',
});

const londonBase = makeBase({
  key: 'nk_london',
  name: 'London 01',
  protocol: 'ss',
  server: 'gb.example.com',
  port: 8388,
  sources: [{ source_id: 2, present: true }],
  country: 'GB',
  tags: ['premium'],
  revision: 'rev-london-1',
});

const tokyoItem: NodeStatusItem = {
  node_key: 'nk_tokyo',
  health: makeHealth({ latency_ms: 120 }),
  profile: tokyoProfile,
};
const frankfurtItem: NodeStatusItem = {
  node_key: 'nk_frankfurt',
  health: makeHealth({
    latency_ms: null,
    checked_at: null,
    fail_streak: 0,
  }),
  profile: null,
};
const singaporeItem: NodeStatusItem = {
  node_key: 'nk_singapore',
  health: makeHealth({
    latency_ms: 480,
    fail_streak: 1,
    last_error: 'timeout',
  }),
  profile: singaporeProfile,
};
const londonItem: NodeStatusItem = {
  node_key: 'nk_london',
  health: makeHealth({
    latency_ms: null,
    fail_streak: 3,
    last_error: 'dial timeout',
    disabled_until: DISABLED_UNTIL,
  }),
  profile: null,
};

const statusFixture: NodeStatusView = {
  revision: 'status-rev-1',
  items: [tokyoItem, frankfurtItem, singaporeItem, londonItem],
};

const snapshotFixture: CatalogSnapshot = {
  revision: 'catalog-rev-1',
  generated_at: LAST_SEEN,
  engine: { hash: 'hash-1', state: 'ready', generation: 3, outbounds: 4, since: FIRST_SEEN },
  nodes: [tokyoBase, frankfurtBase, singaporeBase, londonBase],
  entries: [],
  node_access_landings: [],
  zones: [],
  counts: { nodes: 4, entries: 0, node_access_landings: 0, sources: 2, zones: 0 },
};

function asNode(base: NodeBase, item: NodeStatusItem): Node {
  return { ...base, health: item.health, profile: item.profile };
}

const tokyoNode = asNode(tokyoBase, tokyoItem);
const frankfurtNode = asNode(frankfurtBase, frankfurtItem);
const londonNode = asNode(londonBase, londonItem);
const notFoundProblem: components['schemas']['Problem'] = {
  ...problemFixture,
  status: 404,
  title: 'Not Found',
  code: 'not_found',
  detail: 'resource not found',
  trace_id: 'mock-trace-404',
};

function installBaseHandlers(overrides?: {
  snapshot?: () => CatalogSnapshot;
  status?: () => NodeStatusView;
}) {
  const calls = { snapshot: 0, status: 0, profile: [] as string[], access: [] as string[] };
  server.use(
    mockHttp.get('/api/v1/snapshot', ({ response }) => {
      calls.snapshot += 1;
      return response(200).json(overrides?.snapshot?.() ?? snapshotFixture);
    }),
    mockHttp.get('/api/v1/node-status', ({ response }) => {
      calls.status += 1;
      return response(200).json(overrides?.status?.() ?? statusFixture);
    }),
    mockHttp.get('/api/v1/nodes/{key}/profile', ({ response, params }) => {
      calls.profile.push(params.key);
      if (params.key === 'nk_tokyo') return response(200).json(tokyoProfile);
      if (params.key === 'nk_singapore') return response(200).json(singaporeProfile);
      return response(404).json(notFoundProblem);
    }),
    // The detail drawer also asks for the AI-entry reachability row; these
    // page-level tests only need the "never checked" default.
    mockHttp.get('/api/v1/nodes/{key}/reachability', ({ response }) =>
      response(404).json(notFoundProblem),
    ),
    // Automatic path optimization: the page-level default is "not demanded,
    // nothing measured" so the drawer renders without waiting on a real chain.
    mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) => {
      calls.access.push(params.key);
      return response(200).json({
        node_key: params.key,
        state: 'unmeasured',
        reason_code: 'no_candidates',
        detail: '尚未生成可用的自动优化候选路径',
        demand: false,
        managed: false,
        candidates: [],
        stale: false,
        waiting_reason: null,
        waiting_detail: '',
        transit_best_ms: null,
        transit_measured: 0,
      });
    }),
  );
  return calls;
}

function makeOperation(
  overrides: Partial<Operation> & Pick<Operation, 'id'>,
): Operation {
  return {
    kind: 'probe',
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

function installOperationHandler(operation: Operation) {
  server.use(
    mockHttp.get('/api/v1/operations/{id}', ({ response, params }) => {
      if (params.id !== operation.id) return response(404).json(notFoundProblem);
      return response(200).json(operation);
    }),
  );
}

const activeClients: QueryClient[] = [];

function renderPage() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  activeClients.push(queryClient);
  return render(
    <QueryClientProvider client={queryClient}>
      <NodesPage />
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
  vi.restoreAllMocks();
});

function captureStreamEvents() {
  let listener: ((event: SseEvent) => void) | undefined;
  vi.spyOn(streamManager, 'addEventListener').mockImplementation((fn) => {
    listener = fn;
    return () => {
      if (listener === fn) listener = undefined;
    };
  });
  return (event: SseEvent) => {
    if (!listener) throw new Error('nodes page did not subscribe to SSE');
    listener(event);
  };
}

describe('NodesPage', () => {
  it('renders snapshot nodes with independent health/profile overlay', async () => {
    const calls = installBaseHandlers();
    renderPage();

    await screen.findByRole('heading', { name: '节点' });
    const tokyoRow = (await screen.findByText('Tokyo 01')).closest('tr');
    expect(tokyoRow).not.toBeNull();
    const tokyo = within(tokyoRow as HTMLTableRowElement);
    expect(tokyo.getByText('vmess')).toBeInTheDocument();
    expect(tokyo.getByText('jp.example.com:443')).toBeInTheDocument();
    expect(tokyo.getByText('JP')).toBeInTheDocument();
    expect(tokyo.getByText('Tokyo')).toBeInTheDocument();
    expect(tokyo.getByText('35.68, 139.69')).toBeInTheDocument();
    expect(tokyo.getByText('家宽')).toBeInTheDocument();
    expect(tokyo.getByText('健康')).toBeInTheDocument();
    expect(tokyo.getByText('120 ms')).toBeInTheDocument();
    expect(tokyo.getByText('203.0.113.10')).toBeInTheDocument();
    expect(tokyo.getByText(/96 分/)).toBeInTheDocument();
    expect(tokyo.getByText(/纯净/)).toBeInTheDocument();
    expect(tokyo.getByText('#1')).toBeInTheDocument();
    expect(tokyo.getByText('premium')).toBeInTheDocument();
    expect(tokyo.getByText('已启用')).toBeInTheDocument();

    expect(calls.snapshot).toBe(1);
    expect(calls.status).toBe(1);
  });

  it('shows unknown nodes as 未测速 and degraded nodes without stale labels, never offline/failure', async () => {
    installBaseHandlers();
    renderPage();

    const frankfurtRow = (await screen.findByText('Frankfurt 01')).closest('tr');
    expect(frankfurtRow).not.toBeNull();
    const frankfurt = within(frankfurtRow as HTMLTableRowElement);
    // Health "未知" plus network_type fallback "未知" (old profile payload).
    expect(frankfurt.getAllByText('未知')).toHaveLength(2);
    const networkBadge = (frankfurtRow as HTMLElement).querySelector(
      '[data-network-type]',
    );
    expect(networkBadge).toHaveAttribute('data-network-type', 'unknown');
    expect(networkBadge).toHaveTextContent('未知');
    expect(frankfurt.getByText('未测速')).toBeInTheDocument();
    // Coordinates and purity both fall back to a dash without a profile.
    expect(frankfurt.getAllByText('—').length).toBeGreaterThanOrEqual(2);
    expect(frankfurt.queryByText(/离线/)).not.toBeInTheDocument();
    expect(frankfurt.queryByText(/失败/)).not.toBeInTheDocument();
    expect(frankfurt.getByText('未获取画像')).toBeInTheDocument();

    const singaporeRow = (await screen.findByText('Singapore 01')).closest('tr');
    expect(singaporeRow).not.toBeNull();
    const singapore = within(singaporeRow as HTMLTableRowElement);
    expect(singapore.getByText('降级')).toBeInTheDocument();
    // The contract no longer publishes a stale flag: a degraded node shows only
    // its derived state plus the measured latency.
    expect(singapore.queryByText('数据过期')).not.toBeInTheDocument();
    expect(singapore.getByText('480 ms')).toBeInTheDocument();
    expect(singapore.getByText('1.35, 103.82')).toBeInTheDocument();
    expect(singapore.getByText('机房')).toBeInTheDocument();
    expect(singapore.queryByText(/离线/)).not.toBeInTheDocument();
    expect(singapore.queryByText(/失败/)).not.toBeInTheDocument();

    const londonRow = (await screen.findByText('London 01')).closest('tr');
    expect(londonRow).not.toBeNull();
    const london = within(londonRow as HTMLTableRowElement);
    expect(london.getByText('不可用')).toBeInTheDocument();
    // fail_streak 3 -> ladder tier 2 with the default [5,20,60,600,3600] ladder.
    const notice = london.getByText(/异常禁用中，下次探测/);
    expect(notice).toHaveTextContent(`下次探测 ${formatTime(DISABLED_UNTIL)}（第 2 档）`);
    expect(notice).toHaveAttribute('data-health-disabled', 'true');
  });

  it('filters nodes by health and search text', async () => {
    installBaseHandlers();
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    await user.selectOptions(screen.getByLabelText('健康'), 'unknown');
    expect(screen.getByText('Frankfurt 01')).toBeInTheDocument();
    expect(screen.queryByText('Tokyo 01')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '清除筛选' }));
    expect(screen.getByText('Tokyo 01')).toBeInTheDocument();

    await user.type(screen.getByLabelText('搜索'), 'Tokyo');
    expect(screen.getByText('Tokyo 01')).toBeInTheDocument();
    expect(screen.queryByText('Frankfurt 01')).not.toBeInTheDocument();
  });

  it('defaults to latency ascending with missing/unavailable last and toggles direction', async () => {
    installBaseHandlers();
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    const table = screen.getByRole('table', { name: '节点列表' });
    const rowKeys = () =>
      within(table)
        .getAllByRole('row')
        .slice(1)
        .map((row) => row.getAttribute('data-node-key'));
    const latencyHeader = () =>
      screen.getByRole('button', { name: '按生效延迟排序' }).closest('th');

    expect(rowKeys()).toEqual([
      'nk_tokyo',
      'nk_singapore',
      'nk_frankfurt',
      'nk_london',
    ]);
    expect(latencyHeader()).toHaveAttribute('aria-sort', 'ascending');
    expect(screen.getByText(/当前排序：生效延迟升序/)).toBeInTheDocument();

    // Descending still keeps null / unavailable rows at the end.
    await user.click(screen.getByRole('button', { name: '按生效延迟排序' }));
    expect(latencyHeader()).toHaveAttribute('aria-sort', 'descending');
    expect(rowKeys()).toEqual([
      'nk_singapore',
      'nk_tokyo',
      'nk_frankfurt',
      'nk_london',
    ]);

    // Switching to another field, then back to latency, restores fastest-first.
    await user.click(screen.getByRole('button', { name: '按名称排序' }));
    expect(rowKeys()).toEqual([
      'nk_frankfurt',
      'nk_london',
      'nk_singapore',
      'nk_tokyo',
    ]);
    await user.click(screen.getByRole('button', { name: '按生效延迟排序' }));
    expect(latencyHeader()).toHaveAttribute('aria-sort', 'ascending');
    expect(rowKeys()).toEqual([
      'nk_tokyo',
      'nk_singapore',
      'nk_frankfurt',
      'nk_london',
    ]);

    // Filtering keeps the latency order; clearing restores the full list.
    await user.selectOptions(screen.getByLabelText('健康'), 'healthy');
    expect(rowKeys()).toEqual(['nk_tokyo']);
    await user.click(screen.getByRole('button', { name: '清除筛选' }));
    expect(rowKeys()).toEqual([
      'nk_tokyo',
      'nk_singapore',
      'nk_frankfurt',
      'nk_london',
    ]);
  });

  it('shows effective latency, path type and the separate direct baseline, sorting by effective latency', async () => {
    const effectiveStatus: NodeStatusView = {
      revision: 'status-rev-effective',
      items: [
        {
          ...tokyoItem,
          access: {
            path_type: 'transit',
            effective_latency_ms: 40,
            latency_fresh: true,
            usable: true,
            managed: true,
            checked_at: CHECKED,
          },
        },
        {
          ...frankfurtItem,
          health: makeHealth({ latency_ms: 50 }),
          access: {
            path_type: 'direct',
            effective_latency_ms: 500,
            latency_fresh: true,
            usable: true,
            managed: false,
            checked_at: CHECKED,
          },
        },
        {
          ...singaporeItem,
          health: makeHealth({ latency_ms: 100 }),
          access: {
            path_type: 'direct',
            effective_latency_ms: null,
            latency_fresh: false,
            usable: false,
            managed: false,
            checked_at: null,
          },
        },
        {
          ...londonItem,
          access: {
            path_type: 'unknown',
            effective_latency_ms: null,
            latency_fresh: false,
            usable: false,
            managed: false,
            checked_at: null,
          },
        },
      ],
    };
    installBaseHandlers({ status: () => effectiveStatus });
    renderPage();

    await screen.findByText('Tokyo 01');
    const table = screen.getByRole('table', { name: '节点列表' });
    const rowKeys = within(table)
      .getAllByRole('row')
      .slice(1)
      .map((row) => row.getAttribute('data-node-key'));
    // 40 (transit) < 500 (direct) < missing; missing ties break by name
    // (London before Singapore). Neither baseline (120 / 50 / 100) is used.
    expect(rowKeys).toEqual([
      'nk_tokyo',
      'nk_frankfurt',
      'nk_london',
      'nk_singapore',
    ]);

    const row = (key: string) =>
      table.querySelector(`tr[data-node-key="${key}"]`) as HTMLElement;

    expect(within(row('nk_tokyo')).getByTestId('node-effective-latency')).toHaveTextContent(
      '40 ms',
    );
    const tokyoPath = row('nk_tokyo').querySelector('[data-path-type]');
    expect(tokyoPath).toHaveAttribute('data-path-type', 'transit');
    expect(tokyoPath).toHaveTextContent('中转');
    expect(within(row('nk_tokyo')).getByTestId('node-direct-baseline')).toHaveTextContent(
      '直连基线 120 ms',
    );

    expect(
      within(row('nk_frankfurt')).getByTestId('node-effective-latency'),
    ).toHaveTextContent('500 ms');
    const frankfurtPath = row('nk_frankfurt').querySelector('[data-path-type]');
    expect(frankfurtPath).toHaveAttribute('data-path-type', 'direct');
    expect(frankfurtPath).toHaveTextContent('直连');
    expect(
      within(row('nk_frankfurt')).getByTestId('node-direct-baseline'),
    ).toHaveTextContent('直连基线 50 ms');

    // No fresh effective sample: 未测, never the direct baseline.
    expect(
      within(row('nk_singapore')).getByTestId('node-effective-latency'),
    ).toHaveTextContent('未测');
    expect(
      within(row('nk_singapore')).getByTestId('node-direct-baseline'),
    ).toHaveTextContent('直连基线 100 ms');
  });

  it('applies latency sort across pages and resets to the first page when sorting changes', async () => {
    const bases: NodeBase[] = [];
    const items: NodeStatusItem[] = [];
    for (let i = 0; i < 27; i += 1) {
      const key = `nk_${String(i).padStart(2, '0')}`;
      const name = `Node ${String(i).padStart(2, '0')}`;
      bases.push(
        makeBase({
          key,
          name,
          server: `${key}.example.com`,
          country: 'US',
        }),
      );
      const measured = i < 25;
      items.push({
        node_key: key,
        health: makeHealth(
          measured
            ? { latency_ms: 100 + i }
            : { latency_ms: null, checked_at: null },
        ),
        profile: null,
      });
    }
    installBaseHandlers({
      snapshot: () => ({
        ...snapshotFixture,
        nodes: bases,
        counts: { ...snapshotFixture.counts, nodes: bases.length },
      }),
      status: () => ({ revision: 'status-many', items }),
    });
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Node 00');
    const table = screen.getByRole('table', { name: '节点列表' });
    const rowKeys = () =>
      within(table)
        .getAllByRole('row')
        .slice(1)
        .map((row) => row.getAttribute('data-node-key'));

    await user.selectOptions(screen.getByLabelText('每页条数'), '25');
    expect(rowKeys()[0]).toBe('nk_00');
    expect(rowKeys()).toHaveLength(25);

    await user.click(screen.getByRole('button', { name: '下一页' }));
    await waitFor(() => expect(rowKeys()).toEqual(['nk_25', 'nk_26']));
    expect(screen.getByText(/第 2 \/ 2 页/)).toBeInTheDocument();

    // Toggling sort resets to page 1 and keeps the new order.
    await user.click(screen.getByRole('button', { name: '按生效延迟排序' }));
    expect(rowKeys()[0]).toBe('nk_24');
    expect(rowKeys()).toHaveLength(25);
    expect(screen.getByText(/第 1 \/ 2 页/)).toBeInTheDocument();
  });

  it('patches a single node with quoted If-Match revision and updates the row', async () => {
    installBaseHandlers();
    const patches: {
      key: string;
      ifMatch: string | null;
      body: unknown;
    }[] = [];
    server.use(
      mockHttp.patch('/api/v1/nodes/{key}', async ({ request, params, response }) => {
        patches.push({
          key: params.key,
          ifMatch: request.headers.get('If-Match'),
          body: await request.json(),
        });
        return response(200).json({
          ...tokyoNode,
          disabled: true,
          revision: 'rev-tokyo-2',
        });
      }),
    );
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    await user.click(screen.getByRole('button', { name: '停用 Tokyo 01' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(patches[0]).toEqual({
      key: 'nk_tokyo',
      ifMatch: '"rev-tokyo-1"',
      body: { disabled: true },
    });
    expect(await screen.findByRole('status')).toHaveTextContent('已停用 Tokyo 01');
    expect(
      await screen.findByRole('button', { name: '启用 Tokyo 01' }),
    ).toBeInTheDocument();
  });

  it('bulk disables selected nodes via POST /nodes/bulk and clears selection', async () => {
    installBaseHandlers();
    const bulkRequests: unknown[] = [];
    server.use(
      mockHttp.post('/api/v1/nodes/bulk', async ({ request, response }) => {
        const body = await request.json();
        bulkRequests.push(body);
        return response(200).json({
          items: [
            { ...frankfurtNode, disabled: true, revision: 'rev-frankfurt-2' },
            { ...londonNode, disabled: true, revision: 'rev-london-2' },
          ],
          updated: 2,
        });
      }),
    );
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Frankfurt 01');
    await user.click(screen.getByRole('checkbox', { name: '选择节点 Frankfurt 01' }));
    await user.click(screen.getByRole('checkbox', { name: '选择节点 London 01' }));
    expect(screen.getByText('已选 2 个节点')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '批量停用' }));

    await waitFor(() => expect(bulkRequests).toHaveLength(1));
    const body = bulkRequests[0] as { keys: string[]; patch: { disabled?: boolean } };
    expect([...body.keys].sort()).toEqual(['nk_frankfurt', 'nk_london']);
    expect(body.patch).toEqual({ disabled: true });
    expect(await screen.findByRole('status')).toHaveTextContent('已停用 2 个节点');
    expect(
      await screen.findByRole('button', { name: '启用 Frankfurt 01' }),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole('button', { name: '启用 London 01' }),
    ).toBeInTheDocument();
    expect(screen.getByText('已选 0 个节点')).toBeInTheDocument();
  });

  it('submits a single-node probe (202), tracks the operation and refreshes status', async () => {
    const calls = installBaseHandlers();
    let probeKey: string | null = null;
    let idempotencyHeader: string | null = null;
    server.use(
      mockHttp.post('/api/v1/nodes/{key}/probe', ({ request, params, response }) => {
        probeKey = params.key;
        idempotencyHeader = request.headers.get('Idempotency-Key');
        return response(202).json(
          makeOperation({ id: 'op-single-1', state: 'running' }),
          { headers: { Location: '/api/v1/operations/op-single-1' } },
        );
      }),
    );
    installOperationHandler(
      makeOperation({
        id: 'op-single-1',
        state: 'succeeded',
        progress: { done: 1, total: 1 },
        finished_at: CHECKED,
      }),
    );
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    await user.click(screen.getByRole('button', { name: '测速 Tokyo 01' }));

    await waitFor(() => expect(probeKey).toBe('nk_tokyo'));
    expect(idempotencyHeader).toBeTruthy();
    expect(await screen.findByRole('status')).toHaveTextContent(
      '已提交 Tokyo 01 的测速操作',
    );
    expect(await screen.findByRole('heading', { name: '测速操作' })).toBeInTheDocument();
    expect(await screen.findByText('进度 1 / 1')).toBeInTheDocument();
    expect(screen.getAllByText('已完成').length).toBeGreaterThan(0);
    await waitFor(() => expect(calls.status).toBeGreaterThan(1));
  });

  it('submits a bulk probe (202) for selected keys', async () => {
    installBaseHandlers();
    const bodies: unknown[] = [];
    server.use(
      mockHttp.post('/api/v1/nodes/probe', async ({ request, response }) => {
        bodies.push(await request.json());
        return response(202).json(
          makeOperation({ id: 'op-bulk-1', state: 'running', progress: { done: 0, total: 2 } }),
          { headers: { Location: '/api/v1/operations/op-bulk-1' } },
        );
      }),
    );
    installOperationHandler(
      makeOperation({
        id: 'op-bulk-1',
        state: 'succeeded',
        progress: { done: 2, total: 2 },
        finished_at: CHECKED,
      }),
    );
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    await user.click(screen.getByRole('checkbox', { name: '选择节点 Tokyo 01' }));
    await user.click(screen.getByRole('checkbox', { name: '选择节点 Frankfurt 01' }));
    await user.click(screen.getByRole('button', { name: '测速所选' }));

    await waitFor(() => expect(bodies).toHaveLength(1));
    const body = bodies[0] as { keys: string[] };
    expect([...body.keys].sort()).toEqual(['nk_frankfurt', 'nk_tokyo']);
    expect(await screen.findByRole('status')).toHaveTextContent(
      '已提交 2 个节点的批量测速',
    );
    expect(await screen.findByText('进度 2 / 2')).toBeInTheDocument();
  });

  it('loads and renders the node detail drawer with GET /nodes/{key}/profile', async () => {
    const calls = installBaseHandlers();
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    await user.click(screen.getByRole('button', { name: '查看 Tokyo 01 详情' }));

    const dialog = await screen.findByRole('dialog', { name: 'Tokyo 01' });
    await waitFor(() => expect(calls.profile).toEqual(['nk_tokyo']));
    expect(await within(dialog).findByText('203.0.113.10')).toBeInTheDocument();
    expect(within(dialog).getByText(/JP · Tokyo/)).toBeInTheDocument();
    expect(within(dialog).getByText('35.68, 139.69')).toBeInTheDocument();
    expect(within(dialog).getByText('家宽')).toBeInTheDocument();
    expect(within(dialog).getByText('residential')).toBeInTheDocument();
    expect(within(dialog).getByText('ip-api')).toBeInTheDocument();
    expect(within(dialog).getByText('州 / 地区').closest('div')).toHaveTextContent(
      'Tokyo',
    );
    expect(within(dialog).getByText('托管').closest('div')).toHaveTextContent('否');
    expect(within(dialog).getByText('代理').closest('div')).toHaveTextContent('否');
    expect(within(dialog).getByText('AS64500')).toBeInTheDocument();
    expect(within(dialog).getByText('Example Net')).toBeInTheDocument();
    expect(within(dialog).getByText(/96 分/)).toBeInTheDocument();
    expect(within(dialog).getByText('数据中心 ASN')).toBeInTheDocument();
    expect(within(dialog).getByText('Tor 出口')).toBeInTheDocument();
    expect(within(dialog).getByText('rules-2026-12')).toBeInTheDocument();

    // Automatic path optimization is part of the drawer for any node, without
    // creating a chain first; the default view explains why nothing is measured.
    await waitFor(() => expect(calls.access).toEqual(['nk_tokyo']));
    expect(
      await within(dialog).findByRole('heading', { name: '自动路径优化' }),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByText('尚未生成可用的自动优化候选路径'),
    ).toBeInTheDocument();
    expect(within(dialog).getByText('暂无可比数据')).toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: '关闭' }));
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: 'Tokyo 01' })).not.toBeInTheDocument(),
    );
  });

  it('refetches snapshot and node-status when refresh is clicked', async () => {
    const calls = installBaseHandlers();
    const user = userEvent.setup();
    renderPage();

    await screen.findByText('Tokyo 01');
    expect(calls.snapshot).toBe(1);
    expect(calls.status).toBe(1);

    await user.click(screen.getByRole('button', { name: '刷新节点数据' }));
    await waitFor(() => {
      expect(calls.snapshot).toBe(2);
      expect(calls.status).toBe(2);
    });
  });

  it('patches and refetches node-status on node.health_changed SSE events', async () => {
    let currentStatus = statusFixture;
    const calls = installBaseHandlers({ status: () => currentStatus });
    const emit = captureStreamEvents();
    renderPage();

    await screen.findByText('Tokyo 01');
    expect(calls.status).toBe(1);

    currentStatus = {
      ...statusFixture,
      revision: 'status-rev-2',
      items: statusFixture.items.map((item) =>
        item.node_key === 'nk_tokyo'
          ? {
              ...item,
              health: { ...item.health, fail_streak: 1, latency_ms: 333 },
            }
          : item,
      ),
    };
    act(() => {
      emit({
        id: '7',
        event: 'node.health_changed',
        data: JSON.stringify({
          seq: 7,
          type: 'node.health_changed',
          at: CHECKED,
          data: {
            node_key: 'nk_tokyo',
            state: 'degraded',
            latency_ms: 333,
            fail_streak: 1,
            disabled_until: null,
          },
        }),
      });
    });

    const tokyoRow = (await screen.findByText('Tokyo 01')).closest('tr');
    expect(tokyoRow).not.toBeNull();
    await waitFor(() => {
      const row = within(tokyoRow as HTMLTableRowElement);
      expect(row.getByText('降级')).toBeInTheDocument();
      expect(row.getByText('333 ms')).toBeInTheDocument();
    });
    await waitFor(() => expect(calls.status).toBeGreaterThan(1));
    expect(calls.snapshot).toBe(1);
  });

  it('refetches the catalog snapshot on node.catalog_changed SSE events', async () => {
    let currentSnapshot = snapshotFixture;
    const calls = installBaseHandlers({ snapshot: () => currentSnapshot });
    const emit = captureStreamEvents();
    renderPage();

    await screen.findByText('Tokyo 01');
    expect(calls.snapshot).toBe(1);

    currentSnapshot = {
      ...snapshotFixture,
      revision: 'catalog-rev-2',
      nodes: [
        ...snapshotFixture.nodes,
        makeBase({
          key: 'nk_new',
          name: 'New Node',
          protocol: 'vless',
          server: 'new.example.com',
          country: 'US',
        }),
      ],
      counts: { ...snapshotFixture.counts, nodes: 5 },
    };
    act(() => {
      emit({
        id: '8',
        event: 'node.catalog_changed',
        data: JSON.stringify({
          seq: 8,
          type: 'node.catalog_changed',
          at: LAST_SEEN,
          data: { node_key: 'nk_new', count: 5 },
        }),
      });
    });

    expect(await screen.findByText('New Node')).toBeInTheDocument();
    await waitFor(() => expect(calls.snapshot).toBeGreaterThan(1));
    expect(calls.status).toBe(1);
  });

  it('renders an empty state when the catalog has no nodes', async () => {
    installBaseHandlers({
      snapshot: () => ({
        ...snapshotFixture,
        nodes: [],
        counts: { ...snapshotFixture.counts, nodes: 0 },
      }),
      status: () => ({ revision: 'status-rev-empty', items: [] }),
    });
    renderPage();
    expect(await screen.findByText(/暂无节点/)).toBeInTheDocument();
  });

  it('renders a 401 error state', async () => {
    server.use(
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(401).json({ ...problemFixture, status: 401, title: 'Unauthorized' }),
      ),
      mockHttp.get('/api/v1/node-status', ({ response }) =>
        response(401).json({ ...problemFixture, status: 401, title: 'Unauthorized' }),
      ),
    );
    renderPage();
    expect(await screen.findByText('登录已失效')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: '重新登录' })).toHaveAttribute(
      'href',
      '/login',
    );
  });

  it('renders a load error state for a 500 snapshot', async () => {
    server.use(
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(500).json({
          ...problemFixture,
          status: 500,
          title: 'Internal Server Error',
          code: 'internal',
          detail: 'snapshot unavailable',
        }),
      ),
      mockHttp.get('/api/v1/node-status', ({ response }) =>
        response(200).json(statusFixture),
      ),
    );
    renderPage();
    expect(await screen.findByText('加载节点失败')).toBeInTheDocument();
    expect(screen.getByText('snapshot unavailable')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '重试' })).toBeInTheDocument();
  });
});
