import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import type { components } from '@proxy-pool/api-client';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { server } from '../../../shared/test-utils/server';
import { formatTimestamp } from '../../../shared/format/format';
import type {
  Account,
  Chain,
  Entry,
  EntryCategory,
  EntryCandidate,
  EntryCreate,
  EntryCandidates,
  EntryPatch,
  NodeBase,
  NodeDetail,
  Operation,
  Zone,
} from '../api';

type Problem = components['schemas']['Problem'];
type CatalogSnapshot = components['schemas']['CatalogSnapshot'];

const EMPTY_FILTER: Entry['filter'] = {
  countries: [],
  exclude_countries: [],
  protocols: [],
  source_ids: [],
  tags: [],
  ip_families: [],
  quality_tiers: [],
};

const HEALTH = {
  state: 'healthy' as const,
  latency_ms: 30,
  checked_at: '2026-12-18T00:00:00Z',
  success_streak: 2,
  fail_streak: 0,
  last_error: '',
  stale: false,
  source: 'probe',
  cooldown_until: null,
};

function makeEntry(overrides: Partial<Entry> = {}): Entry {
  return {
    id: 1,
    name: '入口 A',
    listen_host: '127.0.0.1',
    port: 18080,
    enabled: true,
    mode: 'random',
    strategy: 'rotate',
    filter: EMPTY_FILTER,
    system_slot: '',
    category_id: null,
    chain_id: null,
    listener: { state: 'running', error: '', since: '2026-12-18T00:00:00Z' },
    revision: 'rev-1',
    created_at: '2026-12-18T00:00:00Z',
    updated_at: '2026-12-18T00:00:00Z',
    ...overrides,
  };
}

function makeAccount(overrides: Partial<Account> = {}): Account {
  return {
    id: 11,
    entry_id: 1,
    username: 'alice',
    enabled: true,
    target: null,
    revision: 'acc-1',
    ...overrides,
  };
}

function makeCategory(
  overrides: Partial<EntryCategory> = {},
): EntryCategory {
  return {
    id: 1,
    name: '低延迟',
    system: true,
    sort_order: 0,
    revision: 'cat-1',
    created_at: '2026-12-18T00:00:00Z',
    updated_at: '2026-12-18T00:00:00Z',
    ...overrides,
  };
}

function makeChain(overrides: Partial<Chain> = {}): Chain {
  return {
    id: 7,
    name: '东京链路',
    enabled: true,
    hops: ['nk_tokyo'],
    managed: false,
    revision: 'chain-1',
    health: HEALTH,
    ...overrides,
  };
}

function makeNode(overrides: Partial<NodeBase> = {}): NodeBase {
  return {
    key: 'nk_tokyo',
    name: '东京 01',
    protocol: 'vmess',
    server: '203.0.113.10',
    port: 443,
    transport: { type: 'ws', path: '/ws', host: 'example.com', service_name: '' },
    security: { type: 'tls', sni: 'example.com' },
    sources: [{ source_id: 1, present: true }],
    country: 'JP',
    country_source: 'profile',
    disabled: false,
    tags: ['jp'],
    note: '',
    first_seen_at: '2026-12-18T00:00:00Z',
    last_seen_at: '2026-12-18T00:00:00Z',
    revision: 'node-1',
    ...overrides,
  };
}

function makeNodeDetail(overrides: Partial<NodeDetail> = {}): NodeDetail {
  return {
    key: 'nk_tokyo',
    name: '东京 01',
    protocol: 'vmess',
    server: '203.0.113.10',
    port: 443,
    transport: {
      type: 'ws',
      path: '/ws',
      host: 'example.com',
      service_name: '',
    },
    security: { type: 'tls', sni: 'example.com' },
    sources: [{ source_id: 1, present: true }],
    country: 'JP',
    country_source: 'profile',
    disabled: false,
    tags: ['jp'],
    note: '',
    dns_servers: [],
    first_seen_at: '2026-12-18T00:00:00Z',
    last_seen_at: '2026-12-18T00:00:00Z',
    revision: 'node-1',
    health: { ...HEALTH, latency_ms: 120 },
    profile: {
      exit_ip: '118.167.211.143',
      country: 'JP',
      city: 'Tokyo',
      asn: 2497,
      org: 'Chunghwa Telecom',
      network_type: 'residential',
      geo_source: 'ip-api',
      hosting: false,
      proxy: false,
      purity: {
        score: 100,
        label: 'clean',
        factors: [],
        rules_version: 'purity-v1',
      },
      updated_at: '2026-12-18T00:00:00Z',
    },
    quality_tier: 2,
    quality_score: 87,
    quality_reason: '稳定',
    quality_updated_at: '2026-12-18T00:00:00Z',
    ...overrides,
  };
}

function makeZone(overrides: Partial<Zone> = {}): Zone {
  return {
    country: 'JP',
    zone: 'proxy',
    updated_at: '2026-12-18T00:00:00Z',
    ...overrides,
  };
}

function makeEntryCandidate(
  overrides: Partial<EntryCandidate> = {},
): EntryCandidate {
  return {
    node_key: 'nk_tokyo',
    name: '东京 01',
    protocol: 'vmess',
    country: 'JP',
    ip_family: 'v4',
    quality_tier: 2,
    latency_ms: 120,
    health_state: 'healthy',
    checked_at: '2026-12-18T00:00:00Z',
    exit_ip: '203.0.113.10',
    exit_country: 'jp',
    occupancy: 0,
    services: [],
    source_missing: false,
    ...overrides,
  };
}

function makeEntryCandidates(
  items: EntryCandidate[],
  overrides: Partial<EntryCandidates> = {},
): EntryCandidates {
  const knownExitIps = new Set(
    items.map((item) => item.exit_ip ?? '').filter((ip) => ip !== ''),
  );
  return {
    entry_id: 1,
    mode: 'specify',
    items,
    missing_outbound: [],
    engine_checked: true,
    view_source: 'runtime',
    quality_state: 'ok',
    quality_source: 'runtime',
    quality_updated_at: '2026-12-18T00:00:00Z',
    generated_at: '2026-12-18T00:00:00Z',
    candidate_count: items.length,
    known_exit_count: knownExitIps.size,
    unknown_exit_count: items.filter((item) => !item.exit_ip).length,
    failover_preview: null,
    ...overrides,
  };
}

function makeSnapshot(overrides: Partial<CatalogSnapshot> = {}): CatalogSnapshot {
  return {
    revision: 'cat-1',
    generated_at: '2026-12-18T00:00:00Z',
    engine: {
      hash: 'engine-1',
      state: 'ready',
      generation: 1,
      outbounds: 1,
      since: '2026-12-18T00:00:00Z',
    },
    nodes: [],
    entries: [],
    chains: [],
    zones: [],
    counts: { nodes: 0, entries: 0, chains: 0, sources: 0, zones: 0 },
    ...overrides,
  };
}

function makeOperation(overrides: Partial<Operation> = {}): Operation {
  return {
    id: 'op-1',
    kind: 'entry.probe',
    state: 'running',
    progress: { done: 0, total: 2 },
    result: null,
    error: null,
    created_at: '2026-12-18T00:00:00Z',
    started_at: '2026-12-18T00:00:01Z',
    finished_at: null,
    ...overrides,
  };
}

function makeProblem(overrides: Partial<Problem> = {}): Problem {
  return {
    type: 'about:blank',
    title: 'Conflict',
    status: 409,
    code: 'conflict',
    detail: 'conflict',
    instance: '/api/v1/entries/1',
    trace_id: 'trace-test',
    ...overrides,
  };
}

function installReferenceHandlers(
  chains: Chain[] = [],
  zones: Zone[] = [],
  categories: EntryCategory[] = [makeCategory()],
): void {
  server.use(
    mockHttp.get('/api/v1/chains', ({ response }) =>
      response(200).json({ items: chains, next_cursor: null }),
    ),
    mockHttp.get('/api/v1/zones', ({ response }) =>
      response(200).json({ items: zones }),
    ),
    mockHttp.get('/api/v1/entry-categories', ({ response }) =>
      response(200).json({ items: categories, next_cursor: null }),
    ),
  );
}

function installEntryWriteHandlers(
  entries: Entry[] = [],
): {
  posts: EntryCreate[];
  patches: Array<{ id: number; body: EntryPatch }>;
} {
  const posts: EntryCreate[] = [];
  const patches: Array<{ id: number; body: EntryPatch }> = [];
  server.use(
    mockHttp.get('/api/v1/entries', ({ response }) =>
      response(200).json({ items: entries, next_cursor: null }),
    ),
    mockHttp.post('/api/v1/entries', async ({ request, response }) => {
      const body = (await request.json()) as EntryCreate;
      posts.push(body);
      return response(201).json(
        makeEntry({
          id: 99,
          name: body.name,
          port: body.port,
          mode: body.mode,
          strategy: body.strategy ?? 'rotate',
          enabled: body.enabled,
          filter: body.filter ?? EMPTY_FILTER,
          chain_id: body.chain_id ?? null,
          revision: 'rev-new',
        }),
      );
    }),
    mockHttp.patch(
      '/api/v1/entries/{id}',
      async ({ request, params, response }) => {
        const body = (await request.json()) as EntryPatch;
        patches.push({ id: Number(params.id), body });
        const current =
          entries.find((entry) => entry.id === Number(params.id)) ?? makeEntry();
        return response(200).json({
          ...current,
          ...body,
          revision: 'rev-2',
        });
      },
    ),
  );
  return { posts, patches };
}

/**
 * Entries + account resources for a specify drawer test. The default
 * candidates answer admits the same Tokyo node as the snapshot; tests that
 * exercise admission override it.
 */
function installSpecifyDrawerHandlers(
  entry: Entry,
  accountsState: { items: Account[] },
): void {
  server.use(
    mockHttp.get('/api/v1/entries', ({ response }) =>
      response(200).json({ items: [entry], next_cursor: null }),
    ),
    mockHttp.get('/api/v1/entries/{id}/accounts', ({ response }) =>
      response(200).json({ items: accountsState.items, next_cursor: null }),
    ),
    mockHttp.get(
      '/api/v1/entries/{id}/accounts/{accountId}',
      ({ params, response }) =>
        response(200).json(
          accountsState.items.find(
            (item) => String(item.id) === params.accountId,
          )!,
        ),
    ),
    mockHttp.get('/api/v1/entries/{id}/candidates', ({ params, response }) =>
      response(200).json({
        ...makeEntryCandidates([makeEntryCandidate()]),
        entry_id: Number(params.id),
      }),
    ),
    mockHttp.get('/api/v1/snapshot', ({ response }) =>
      response(200).json(makeSnapshot({ nodes: [makeNode()] })),
    ),
    mockHttp.get('/api/v1/nodes/{key}', ({ response }) =>
      response(200).json(makeNodeDetail()),
    ),
    mockHttp.get('/api/v1/nodes', ({ response }) =>
      response(200).json({ items: [makeNodeDetail()], next_cursor: null }),
    ),
  );
}

async function renderPortsPage() {
  // Import after MSW's beforeAll has patched fetch: the shared API client
  // captures globalThis.fetch when its module is first evaluated.
  const { PortsPage } = await import('../PortsPage');
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  const user = userEvent.setup();
  const result = render(
    <QueryClientProvider client={queryClient}>
      <PortsPage />
    </QueryClientProvider>,
  );
  return { ...result, user, queryClient };
}

afterEach(() => {
  cleanup();
});

describe('PortsPage', () => {
  it('renders entries with mode, filter, chain, listener state, summary and toggle', async () => {
    const entriesState = {
      items: [
        makeEntry({
          id: 1,
          name: '香港入口',
          port: 18080,
          mode: 'random',
          strategy: 'least_conn',
          filter: {
            countries: ['HK'],
            protocols: ['vmess'],
            source_ids: [],
            tags: ['edge'],
          },
        }),
        makeEntry({
          id: 2,
          name: '日本链路入口',
          port: 18081,
          mode: 'chain',
          strategy: 'rotate',
          chain_id: 7,
          listener: {
            state: 'error',
            error: 'bind: address already in use',
            since: null,
          },
        }),
      ],
    };
    installReferenceHandlers([makeChain({ id: 7, name: '东京链路' })]);
    let ifMatchSeen: string | null = null;
    let toggleBody: unknown = null;
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: entriesState.items, next_cursor: null }),
      ),
      mockHttp.patch('/api/v1/entries/{id}', async ({ request, params, response }) => {
        ifMatchSeen = request.headers.get('If-Match');
        toggleBody = await request.json();
        const id = Number(params.id);
        const current = entriesState.items.find((entry) => entry.id === id);
        if (!current) {
          return response(404).json(
            makeProblem({
              title: 'Not Found',
              status: 404,
              code: 'not_found',
              detail: 'missing entry',
            }),
          );
        }
        const updated: Entry = {
          ...current,
          enabled: !current.enabled,
          revision: 'rev-2',
        };
        entriesState.items = entriesState.items.map((entry) =>
          entry.id === id ? updated : entry,
        );
        return response(200).json(updated);
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('香港入口')).toBeInTheDocument();

    const randomRow = screen.getByRole('row', { name: /香港入口/ });
    expect(within(randomRow).getByText('127.0.0.1:18080')).toBeInTheDocument();
    expect(within(randomRow).getByText('random')).toBeInTheDocument();
    expect(
      within(randomRow).getByText('least_conn（最少连接）'),
    ).toBeInTheDocument();
    expect(within(randomRow).getByText(/国家 HK/)).toBeInTheDocument();

    const chainRow = screen.getByRole('row', { name: /日本链路入口/ });
    expect(within(chainRow).getByText('东京链路（#7）')).toBeInTheDocument();
    expect(within(chainRow).getByText('错误')).toBeInTheDocument();
    expect(
      within(chainRow).getByText('bind: address already in use'),
    ).toBeInTheDocument();

    expect(screen.getByTestId('ports-summary')).toHaveTextContent(
      '共 2 个条目 · 启用 2 · 监听运行中 1 · 异常 1',
    );

    const toggle = screen.getByRole('checkbox', { name: '启用 香港入口' });
    expect(toggle).toBeChecked();
    await user.click(toggle);
    await waitFor(() => expect(ifMatchSeen).toBe('"rev-1"'));
    expect(toggleBody).toEqual({ enabled: false });
    await waitFor(() =>
      expect(
        screen.getByRole('checkbox', { name: '启用 香港入口' }),
      ).not.toBeChecked(),
    );
  });

  it('creates an entry with random strategy and filter, including zone suggestions', async () => {
    const entriesState: { items: Entry[] } = { items: [] };
    installReferenceHandlers([], [makeZone({ country: 'JP', zone: 'proxy' })]);
    let createdBody: EntryCreate | null = null;
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: entriesState.items, next_cursor: null }),
      ),
      mockHttp.post('/api/v1/entries', async ({ request, response }) => {
        createdBody = (await request.json()) as EntryCreate;
        const created = makeEntry({
          id: 3,
          name: createdBody.name,
          port: createdBody.port,
          mode: createdBody.mode,
          strategy: createdBody.strategy ?? 'rotate',
          enabled: createdBody.enabled,
          filter: createdBody.filter ?? EMPTY_FILTER,
          revision: 'rev-new',
        });
        entriesState.items = [...entriesState.items, created];
        return response(201).json(created);
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('还没有端口条目。')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });

    await user.type(within(dialog).getByLabelText('名称'), '新入口');
    await user.type(within(dialog).getByLabelText('端口'), '18081');
    await user.selectOptions(within(dialog).getByLabelText('策略'), 'least_conn');
    await user.click(
      await within(dialog).findByRole('button', {
        name: '添加国家 JP（proxy）',
      }),
    );
    const countries = within(dialog).getByLabelText('国家/地区');
    await user.click(countries);
    await user.type(countries, ', HK');
    await user.type(
      within(dialog).getByLabelText('排除国家/地区'),
      'SG',
    );
    await user.click(
      within(dialog).getByRole('checkbox', { name: '只纳入 IPv4 出口' }),
    );
    await user.click(
      within(dialog).getByRole('checkbox', { name: '只纳入T1 高价值节点' }),
    );
    await user.type(within(dialog).getByLabelText('协议'), 'vless');
    await user.type(within(dialog).getByLabelText('来源 ID'), '2, 3');
    await user.type(within(dialog).getByLabelText('标签'), 'edge, hk');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(createdBody).not.toBeNull());
    expect(createdBody).toEqual({
      name: '新入口',
      listen_host: '127.0.0.1',
      port: 18081,
      enabled: true,
      mode: 'random',
      strategy: 'least_conn',
      category_id: null,
      filter: {
        countries: ['JP', 'HK'],
        exclude_countries: ['SG'],
        protocols: ['vless'],
        source_ids: [2, 3],
        tags: ['edge', 'hk'],
        ip_families: ['v4'],
        quality_tiers: [1],
        max_latency_ms: null,
        required_services: [],
      },
    });
    await waitFor(() =>
      expect(
        screen.queryByRole('dialog', { name: '新建条目' }),
      ).not.toBeInTheDocument(),
    );
    expect(await screen.findByText('新入口')).toBeInTheDocument();
  });

  it('sends quoted If-Match on edit and handles 412 conflict with a fresh list fetch', async () => {
    const entry = makeEntry({ id: 1, name: '入口 A', revision: 'rev-1' });
    const entriesState = { items: [entry], calls: 0 };
    installReferenceHandlers();
    let ifMatchSeen: string | null = null;
    let patchBody: unknown = null;
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) => {
        entriesState.calls += 1;
        return response(200).json({
          items: entriesState.items,
          next_cursor: null,
        });
      }),
      mockHttp.patch('/api/v1/entries/{id}', async ({ request, response }) => {
        ifMatchSeen = request.headers.get('If-Match');
        patchBody = await request.json();
        return response(412).json(
          makeProblem({
            title: 'Precondition Failed',
            status: 412,
            code: 'precondition_failed',
            detail: 'revision mismatch',
            revision: 'rev-2',
          }),
          { headers: { ETag: 'W/"rev-2"' } },
        );
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('入口 A')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 入口 A' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    const nameInput = within(dialog).getByLabelText('名称');
    await user.clear(nameInput);
    await user.type(nameInput, '入口 A-改');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent(/412/);
    expect(alert).toHaveTextContent('rev-2');
    expect(alert).toHaveTextContent(/已刷新最新数据/);
    expect(ifMatchSeen).toBe('"rev-1"');
    expect(patchBody).toMatchObject({ name: '入口 A-改', mode: 'random' });
    await waitFor(() => expect(entriesState.calls).toBeGreaterThanOrEqual(2));
    expect(
      screen.getByRole('dialog', { name: '编辑条目' }),
    ).toBeInTheDocument();
  });

  it('reveals and rotates account passwords on demand and clears the secret when closed', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
    });
    const accountsState: { items: Account[] } = {
      items: [
        makeAccount({
          id: 11,
          entry_id: 1,
          username: 'alice',
          target: { kind: 'node', node_key: 'nk_tokyo' },
          revision: 'acc-1',
        }),
        makeAccount({
          id: 12,
          entry_id: 1,
          username: 'bob',
          target: null,
          revision: 'acc-2',
        }),
      ],
    };
    installReferenceHandlers([makeChain({ id: 7, name: '链一' })]);
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: [entry], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/entries/{id}/accounts', ({ response }) =>
        response(200).json({
          items: accountsState.items,
          next_cursor: null,
        }),
      ),
      mockHttp.get(
        '/api/v1/entries/{id}/accounts/{accountId}',
        ({ params, response }) =>
          response(200).json(
            accountsState.items.find(
              (item) => String(item.id) === params.accountId,
            )!,
          ),
      ),
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(
          makeSnapshot({
            nodes: [makeNode({ key: 'nk_tokyo', name: '东京 01' })],
          }),
        ),
      ),
      mockHttp.get('/api/v1/nodes/{key}', ({ response }) =>
        response(200).json(makeNodeDetail()),
      ),
      mockHttp.get('/api/v1/nodes', ({ response }) =>
        response(200).json({
          items: [makeNodeDetail()],
          next_cursor: null,
        }),
      ),
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(makeEntryCandidates([makeEntryCandidate()])),
      ),
      mockHttp.post(
        '/api/v1/entries/{id}/accounts/{accountId}/reveal',
        ({ response }) =>
          response(200).json(
            { username: 'alice', password: 'reveal-pass-1' },
            { headers: { 'Cache-Control': 'no-store' } },
          ),
      ),
      mockHttp.post(
        '/api/v1/entries/{id}/accounts/{accountId}/rotate-password',
        ({ response }) =>
          response(200).json(
            { username: 'alice', password: 'rotated-pass-2' },
            { headers: { 'Cache-Control': 'no-store' } },
          ),
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    expect(await within(drawer).findByText('alice')).toBeInTheDocument();
    expect(await within(drawer).findByText('东京 01')).toBeInTheDocument();
    expect(within(drawer).getByText('nk_tokyo')).toBeInTheDocument();
    // The node resource fills in what the snapshot lacks: exit IP/country,
    // current latency and quality.
    expect(within(drawer).getByText('118.167.211.143')).toBeInTheDocument();
    expect(within(drawer).getByText(/国家 JP/)).toBeInTheDocument();
    expect(within(drawer).getByText('120 ms')).toBeInTheDocument();
    expect(within(drawer).getByText('87 · T2')).toBeInTheDocument();
    expect(within(drawer).getByText('100 干净')).toBeInTheDocument();
    expect(
      within(drawer).getByText(/specify 模式按账号的 target/),
    ).toBeInTheDocument();
    expect(within(drawer).queryByDisplayValue('reveal-pass-1')).toBeNull();

    await user.click(
      within(drawer).getByRole('button', { name: '显示 alice 的密码' }),
    );
    expect(await within(drawer).findByLabelText('alice 的密码')).toHaveValue(
      'reveal-pass-1',
    );
    await user.click(
      within(drawer).getByRole('button', { name: '关闭密码显示' }),
    );
    expect(within(drawer).queryByLabelText('alice 的密码')).toBeNull();
    expect(within(drawer).queryByDisplayValue('reveal-pass-1')).toBeNull();

    // Editing loads the single-account resource (GET .../accounts/{accountId}).
    await user.click(
      within(drawer).getByRole('button', { name: '编辑账号 alice' }),
    );
    const editForm = await within(drawer).findByRole('form', {
      name: '编辑账号 alice',
    });
    expect(within(editForm).getByLabelText('用户名')).toHaveValue('alice');
    const editPicker = within(editForm).getByRole('combobox', {
      name: '目标节点',
    });
    await waitFor(() =>
      expect(editPicker).toHaveTextContent('东京 01（nk_tokyo）'),
    );
    // The form takes over the edited account's own row, not a slot above the
    // list: a tap on 编辑 has to be visible where the row was, even when the
    // drawer is scrolled on a phone. The other account stays listed.
    const accountRows = within(
      within(drawer).getByRole('list'),
    ).getAllByRole('listitem');
    expect(accountRows).toHaveLength(2);
    expect(accountRows[0]).toContainElement(editForm);
    expect(accountRows[1]).toHaveTextContent('bob');
    await user.click(within(editForm).getByRole('button', { name: '取消' }));

    await user.click(
      within(drawer).getByRole('button', { name: '轮换 alice 的密码' }),
    );
    expect(await within(drawer).findByLabelText('alice 的密码')).toHaveValue(
      'rotated-pass-2',
    );

    await user.click(
      within(drawer).getByRole('button', { name: '关闭账号面板' }),
    );
    await waitFor(() =>
      expect(
        screen.queryByRole('dialog', { name: /账号管理/ }),
      ).not.toBeInTheDocument(),
    );
    expect(screen.queryByDisplayValue('rotated-pass-2')).toBeNull();
    expect(screen.queryByDisplayValue('reveal-pass-1')).toBeNull();
  });

  it('shows node latency and quality in the picker and a detail tooltip on hover', async () => {
    const entry = makeEntry({ id: 1, name: '指定入口', mode: 'specify' });
    const nodes = [
      makeNode({ key: 'nk_tokyo', name: '东京 01', country: 'JP' }),
      makeNode({
        key: 'nk_osaka',
        name: '大阪 02',
        country: 'JP',
        revision: 'node-2',
      }),
    ];
    const defaultDetail = makeNodeDetail();
    const details = [
      defaultDetail,
      makeNodeDetail({
        key: 'nk_osaka',
        name: '大阪 02',
        revision: 'node-2',
        health: { ...HEALTH, latency_ms: 420 },
        profile: {
          ...defaultDetail.profile!,
          exit_ip: '203.0.113.77',
          city: 'Osaka',
        },
        quality_tier: 3,
        quality_score: 55,
        quality_reason: '近期失败较多',
      }),
    ];
    let createdBody: unknown;
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: [entry], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/entries/{id}/accounts', ({ response }) =>
        response(200).json({ items: [], next_cursor: null }),
      ),
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(makeSnapshot({ nodes })),
      ),
      mockHttp.get('/api/v1/nodes', ({ response }) =>
        response(200).json({ items: details, next_cursor: null }),
      ),
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(
          makeEntryCandidates([
            makeEntryCandidate(),
            makeEntryCandidate({
              node_key: 'nk_osaka',
              name: '大阪 02',
              latency_ms: 420,
              quality_tier: 3,
              exit_ip: '203.0.113.77',
            }),
          ]),
        ),
      ),
      mockHttp.post('/api/v1/entries/{id}/accounts', async ({ request, response }) => {
        createdBody = await request.json();
        return response(201).json(
          makeAccount({
            id: 12,
            username: 'bob',
            target: { kind: 'node', node_key: 'nk_osaka' },
            revision: 'acc-2',
          }),
        );
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    // Node targets only: the old 节点/链路 selector is gone, so the picker is
    // the single target control.
    expect(within(form).getAllByRole('combobox')).toHaveLength(1);
    expect(within(form).queryByLabelText('目标链路')).toBeNull();
    const picker = within(form).getByRole('combobox', { name: '目标节点' });

    await user.click(picker);
    const listbox = await within(form).findByRole('listbox', {
      name: '目标节点选项',
    });
    const options = within(listbox).getAllByRole('option');
    // Faster node first; every option carries region, latency and quality.
    expect(options.map((option) => option.textContent)).toEqual([
      expect.stringContaining('东京 01'),
      expect.stringContaining('大阪 02'),
    ]);
    expect(within(options[0]!).getByText('JP')).toBeInTheDocument();
    expect(within(options[0]!).getByText('120 ms')).toBeInTheDocument();
    expect(within(options[0]!).getByText('87 · T2')).toBeInTheDocument();
    expect(within(options[1]!).getByText('420 ms')).toBeInTheDocument();
    expect(within(options[1]!).getByText('55 · T3')).toBeInTheDocument();

    await user.hover(within(options[1]!).getByText('大阪 02'));
    const tooltip = await screen.findByRole('tooltip');
    expect(tooltip).toHaveTextContent('大阪 02');
    expect(tooltip).toHaveTextContent('203.0.113.77');
    expect(tooltip).toHaveTextContent('国家 JP');
    expect(tooltip).toHaveTextContent('55 · T3');

    await user.click(options[1]!);
    expect(picker).toHaveTextContent('大阪 02（nk_osaka）');
    expect(picker).toHaveTextContent('420 ms');
    expect(picker).toHaveTextContent('55 · T3');

    await user.type(within(form).getByLabelText('用户名'), 'bob');
    await user.click(within(form).getByRole('button', { name: '保存账号' }));
    await waitFor(() =>
      expect(createdBody).toEqual({
        username: 'bob',
        enabled: true,
        target: { kind: 'node', node_key: 'nk_osaka' },
      }),
    );
  });

  it('probes an entry (202 Operation), polls progress and shows the result', async () => {
    const entry = makeEntry({ id: 1, name: '入口 P' });
    installReferenceHandlers();
    let probeCalls = 0;
    let operationCalls = 0;
    const running = makeOperation({
      id: 'op-1',
      state: 'running',
      progress: { done: 1, total: 2 },
    });
    const succeeded = makeOperation({
      id: 'op-1',
      state: 'succeeded',
      progress: { done: 2, total: 2 },
      result: { ok: true, latency_ms: 42, exit_ip: '203.0.113.9' },
      finished_at: '2026-12-18T00:00:02Z',
    });
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: [entry], next_cursor: null }),
      ),
      mockHttp.post(
        '/api/v1/entries/{id}/probe',
        async ({ request, response }) => {
          probeCalls += 1;
          expect(request.headers.get('Idempotency-Key')).toBeTruthy();
          return response(202).json(running, {
            headers: { Location: '/api/v1/operations/op-1' },
          });
        },
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        operationCalls += 1;
        return response(200).json(operationCalls === 1 ? running : succeeded);
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('入口 P')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '测通 入口 P' }));
    await waitFor(() => expect(probeCalls).toBe(1));
    expect(
      await screen.findByText(/50%（1\/2）/),
    ).toBeInTheDocument();
    await waitFor(() => expect(operationCalls).toBeGreaterThanOrEqual(2), {
      timeout: 4000,
    });
    expect(await screen.findByText(/测通完成/)).toBeInTheDocument();
    const status = screen.getByTestId('probe-status-1');
    expect(status).toHaveTextContent('203.0.113.9');
    expect(status).toHaveTextContent('延迟 42 ms');
  });

  it('groups entries by category, pins the system category and refuses its delete', async () => {
    const system = makeCategory();
    const hongkong = makeCategory({
      id: 2,
      name: '香港',
      system: false,
      sort_order: 1,
      revision: 'cat-2',
    });
    const entries: Entry[] = [
      makeEntry({
        id: 1,
        name: '低延迟端口',
        port: 20000,
        category_id: system.id,
        filter: { ...EMPTY_FILTER, max_latency_ms: 500 },
      }),
      makeEntry({ id: 2, name: '香港端口', port: 21000, category_id: hongkong.id }),
      makeEntry({ id: 3, name: '散养端口', port: 21001, category_id: null }),
    ];
    installReferenceHandlers([], [], [system, hongkong]);
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: entries, next_cursor: null }),
      ),
    );

    await renderPortsPage();
    expect(await screen.findByText('低延迟端口')).toBeInTheDocument();

    // Group headers keep the API order (system first) and the uncategorized
    // bucket sits last.
    const groupLabels = screen
      .getAllByText(/^(低延迟|香港|未分类)$/)
      .map((node) => node.textContent);
    expect(groupLabels).toEqual(['低延迟', '香港', '未分类']);
    const systemBadge = screen.getByText('系统');
    expect(systemBadge).toBeInTheDocument();
    expect(screen.getAllByText('1 个端口')).toHaveLength(3);

    // The system entry's port cannot be deleted, but its category can still be
    // renamed; a normal category can be deleted.
    expect(screen.getByRole('button', { name: '删除 低延迟端口' })).toBeDisabled();
    expect(screen.getByRole('button', { name: '删除分类 香港' })).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: '删除分类 低延迟' }),
    ).not.toBeInTheDocument();
    expect(
      within(screen.getByRole('row', { name: /低延迟端口/ })).getByText(
        '延迟 ≤ 500ms',
      ),
    ).toBeInTheDocument();

    // Uncategorized group shows the entry that has no category.
    expect(
      within(screen.getByRole('row', { name: /散养端口/ })).getByText(
        '127.0.0.1:21001',
      ),
    ).toBeInTheDocument();
  });

  it('creates a category from the ports page', async () => {
    const categories: EntryCategory[] = [makeCategory()];
    installReferenceHandlers([], [], categories);
    let createdBody: unknown = null;
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({ items: [], next_cursor: null }),
      ),
      mockHttp.post('/api/v1/entry-categories', async ({ request, response }) => {
        createdBody = await request.json();
        const created = makeCategory({
          id: 2,
          name: '香港',
          system: false,
          sort_order: 1,
          revision: 'cat-2',
        });
        categories.push(created);
        return response(201).json(created);
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('还没有端口条目。')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '新建分类' }));
    const dialog = await screen.findByRole('dialog', { name: '新建分类' });
    await user.type(within(dialog).getByLabelText('名称'), '香港');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(createdBody).toEqual({ name: '香港' }));
    expect(await screen.findByText('分类「香港」已创建')).toBeInTheDocument();
  });

  it('shows the quality tier gate in the filter summary', async () => {
    installReferenceHandlers();
    server.use(
      mockHttp.get('/api/v1/entries', ({ response }) =>
        response(200).json({
          items: [
            makeEntry({
              id: 5,
              name: '高质量端口',
              port: 22000,
              filter: {
                ...EMPTY_FILTER,
                max_latency_ms: 1000,
                quality_tiers: [1],
              },
            }),
          ],
          next_cursor: null,
        }),
      ),
    );

    await renderPortsPage();
    expect(await screen.findByText('高质量端口')).toBeInTheDocument();
    expect(screen.getByText('延迟 ≤ 1000ms · 质量 T1')).toBeInTheDocument();
  });

  it('blocks a visible invalid filter on random creates and sends the fixed filter', async () => {
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers();
    const { user } = await renderPortsPage();
    await screen.findByText('还没有端口条目。');
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });
    await user.type(within(dialog).getByLabelText('名称'), '新入口');
    await user.type(within(dialog).getByLabelText('端口'), '18081');
    expect(within(dialog).getByLabelText('策略')).toBeInTheDocument();

    await user.type(
      within(dialog).getByLabelText('延迟上限（ms）'),
      '700000',
    );
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText(
        '延迟上限必须是 1–600000 的整数（毫秒），留空表示不限制',
      ),
    ).toBeInTheDocument();
    expect(posts).toHaveLength(0);
    expect(patches).toHaveLength(0);

    await user.clear(within(dialog).getByLabelText('延迟上限（ms）'));
    await user.type(within(dialog).getByLabelText('国家/地区'), 'US');
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'US');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText('US 同时出现在允许与排除列表里'),
    ).toBeInTheDocument();
    expect(posts).toHaveLength(0);

    await user.clear(within(dialog).getByLabelText('国家/地区'));
    await user.type(within(dialog).getByLabelText('国家/地区'), 'JP');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(patches).toHaveLength(0);
    expect(posts[0]).toMatchObject({
      name: '新入口',
      port: 18081,
      mode: 'random',
      strategy: 'rotate',
      filter: {
        countries: ['JP'],
        exclude_countries: ['US'],
        max_latency_ms: null,
      },
    });
  });

  it('sends the current filter on sticky creates', async () => {
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers();
    const { user } = await renderPortsPage();
    await screen.findByText('还没有端口条目。');
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });
    await user.type(within(dialog).getByLabelText('名称'), '固定入口');
    await user.type(within(dialog).getByLabelText('端口'), '18082');
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'sticky');
    expect(within(dialog).queryByLabelText('策略')).toBeNull();
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'SG');
    await user.type(within(dialog).getByLabelText('延迟上限（ms）'), '500');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(posts).toHaveLength(1));
    expect(patches).toHaveLength(0);
    expect(posts[0]).toMatchObject({
      mode: 'sticky',
      filter: { exclude_countries: ['SG'], max_latency_ms: 500 },
    });
    expect(posts[0]).not.toHaveProperty('strategy');
    expect(posts[0]).not.toHaveProperty('chain_id');
  });

  it('creates specify entries with the visible pool filter and failover policy', async () => {
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers();
    const { user } = await renderPortsPage();
    await screen.findByText('还没有端口条目。');
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });
    await user.type(within(dialog).getByLabelText('名称'), '指定入口');
    await user.type(within(dialog).getByLabelText('端口'), '18083');
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'specify');
    // specify is a filtering mode now: the pool filter stays visible and valid.
    expect(within(dialog).getByLabelText('排除国家/地区')).toBeVisible();
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'SG');
    await user.type(within(dialog).getByLabelText('延迟上限（ms）'), '300');
    await user.click(
      within(dialog).getByRole('checkbox', { name: 'OpenAI' }),
    );
    await user.click(
      within(dialog).getByRole('checkbox', { name: '账号异常自动换绑' }),
    );
    await user.click(
      within(dialog).getByRole('radio', { name: '国家优先' }),
    );
    await user.click(
      within(dialog).getByRole('checkbox', { name: '尽量分散出口 IP（最低重复率）' }),
    );
    await user.type(
      within(dialog).getByLabelText('国家优先顺序（可选）'),
      'JP, HK',
    );
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(posts).toHaveLength(1));
    expect(patches).toHaveLength(0);
    expect(posts[0]).toMatchObject({
      name: '指定入口',
      port: 18083,
      mode: 'specify',
      filter: {
        exclude_countries: ['SG'],
        max_latency_ms: 300,
        required_services: ['openai'],
      },
      failover: {
        rank_by: 'country',
        minimize_reuse: true,
        country_order: ['JP', 'HK'],
      },
    });
    expect(posts[0]).not.toHaveProperty('chain_id');
  });

  it('requires a chain for chain creates before checking the hidden filter', async () => {
    installReferenceHandlers([makeChain({ id: 7, name: '东京链路' })]);
    const { posts, patches } = installEntryWriteHandlers();
    const { user } = await renderPortsPage();
    await screen.findByText('还没有端口条目。');
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });
    await user.type(within(dialog).getByLabelText('名称'), '链路入口');
    await user.type(within(dialog).getByLabelText('端口'), '18084');
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'USA');
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'chain');
    expect(within(dialog).queryByLabelText('排除国家/地区')).toBeNull();
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText('chain 模式必须选择一条链路'),
    ).toBeInTheDocument();
    expect(posts).toHaveLength(0);

    const chainSelect = within(dialog).getByLabelText('链路');
    await within(chainSelect).findByRole('option', { name: /东京链路/ });
    await user.selectOptions(chainSelect, '7');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(posts).toHaveLength(1));
    expect(patches).toHaveLength(0);
    expect(posts[0]).toMatchObject({ mode: 'chain', chain_id: 7 });
    expect(posts[0]).not.toHaveProperty('filter');
  });

  it('restores the local filter draft when switching back from a hiding mode', async () => {
    installReferenceHandlers([makeChain({ id: 7, name: '东京链路' })]);
    installEntryWriteHandlers();
    const { user } = await renderPortsPage();
    await screen.findByText('还没有端口条目。');
    await user.click(screen.getByRole('button', { name: '新建条目' }));
    const dialog = await screen.findByRole('dialog', { name: '新建条目' });
    await user.type(within(dialog).getByLabelText('名称'), '草稿入口');
    await user.type(within(dialog).getByLabelText('端口'), '18085');
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'HK, SG');

    await user.selectOptions(within(dialog).getByLabelText('模式'), 'chain');
    expect(within(dialog).queryByLabelText('排除国家/地区')).toBeNull();
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'specify');
    expect(within(dialog).getByLabelText('排除国家/地区')).toHaveValue(
      'HK, SG',
    );
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'chain');
    expect(within(dialog).queryByLabelText('排除国家/地区')).toBeNull();
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'random');
    expect(within(dialog).getByLabelText('排除国家/地区')).toHaveValue(
      'HK, SG',
    );
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'sticky');
    expect(within(dialog).getByLabelText('排除国家/地区')).toHaveValue(
      'HK, SG',
    );
  });

  it('writes the current filter when editing a random entry', async () => {
    const entry = makeEntry({
      id: 1,
      name: '随机入口',
      mode: 'random',
      filter: { ...EMPTY_FILTER, countries: ['JP'], exclude_countries: ['SG'] },
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('随机入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 随机入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    const exclude = within(dialog).getByLabelText('排除国家/地区');
    await user.clear(exclude);
    await user.type(exclude, 'HK');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.id).toBe(1);
    expect(patches[0]!.body).toMatchObject({
      mode: 'random',
      filter: {
        countries: ['JP'],
        exclude_countries: ['HK'],
        protocols: [],
        source_ids: [],
        tags: [],
        ip_families: [],
        quality_tiers: [],
        max_latency_ms: null,
      },
    });
  });

  it('writes the current filter when editing a sticky entry', async () => {
    const entry = makeEntry({
      id: 1,
      name: '固定入口',
      mode: 'sticky',
      filter: { ...EMPTY_FILTER, countries: ['JP'] },
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('固定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 固定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    expect(within(dialog).queryByLabelText('策略')).toBeNull();
    await user.type(within(dialog).getByLabelText('延迟上限（ms）'), '300');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body.filter).toMatchObject({
      countries: ['JP'],
      max_latency_ms: 300,
    });
  });

  it('edits the specify pool filter and failover policy together', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      chain_id: 7,
      filter: {
        ...EMPTY_FILTER,
        countries: ['JP'],
        exclude_countries: ['SG'],
        max_latency_ms: 500,
      },
      failover: {
        rank_by: 'latency',
        minimize_reuse: false,
        country_order: ['JP'],
      },
    });
    installReferenceHandlers([makeChain({ id: 7, name: '东京链路' })]);
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 指定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    const exclude = within(dialog).getByLabelText('排除国家/地区');
    expect(exclude).toHaveValue('SG');
    await user.clear(exclude);
    await user.type(exclude, 'TW');
    const countries = within(dialog).getByLabelText('国家/地区');
    await user.type(countries, ', HK');
    await user.click(within(dialog).getByRole('radio', { name: '质量优先' }));
    await user.click(
      within(dialog).getByRole('checkbox', { name: '尽量分散出口 IP（最低重复率）' }),
    );
    const countryOrder = within(dialog).getByLabelText('国家优先顺序（可选）');
    await user.clear(countryOrder);
    await user.type(countryOrder, 'JP, HK');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body).toMatchObject({
      mode: 'specify',
      chain_id: null,
      filter: {
        countries: ['JP', 'HK'],
        exclude_countries: ['TW'],
        max_latency_ms: 500,
      },
      failover: {
        rank_by: 'quality',
        minimize_reuse: true,
        country_order: ['JP', 'HK'],
      },
    });
  });

  it('keeps the server filter and submits the chosen chain when editing a chain entry', async () => {
    const entry = makeEntry({
      id: 1,
      name: '链路入口',
      mode: 'chain',
      chain_id: 7,
      filter: { ...EMPTY_FILTER, countries: ['JP'] },
    });
    installReferenceHandlers([
      makeChain({ id: 7, name: '东京链路' }),
      makeChain({ id: 8, name: '大阪链路' }),
    ]);
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('链路入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 链路入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    const chainSelect = within(dialog).getByLabelText('链路');
    await within(chainSelect).findByRole('option', { name: /大阪链路/ });
    expect(chainSelect).toHaveValue('7');

    await user.selectOptions(within(dialog).getByLabelText('模式'), 'random');
    await user.type(within(dialog).getByLabelText('排除国家/地区'), 'USA');
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'chain');
    expect(within(dialog).queryByLabelText('排除国家/地区')).toBeNull();
    const restoredChainSelect = within(dialog).getByLabelText('链路');
    expect(restoredChainSelect).toHaveValue('7');
    await user.selectOptions(restoredChainSelect, '8');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body).toMatchObject({ mode: 'chain', chain_id: 8 });
    expect(patches[0]!.body.filter).toEqual(entry.filter);
  });

  it('rejects an unknown quality tier while visible and preserves it while hidden', async () => {
    const entry = makeEntry({
      id: 1,
      name: '层级入口',
      mode: 'random',
      filter: {
        ...EMPTY_FILTER,
        quality_tiers: [4] as unknown as Entry['filter']['quality_tiers'],
      },
    });
    installReferenceHandlers([makeChain({ id: 7, name: '东京链路' })]);
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('层级入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 层级入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText(
        '质量层级只能是 T1（1）、T2（2）或 T3（3），请重新勾选',
      ),
    ).toBeInTheDocument();
    expect(patches).toHaveLength(0);

    // The unknown tier is its own checkbox, so the error has a way out even
    // though this build has no T4 label for it.
    const unknownTier = within(dialog).getByLabelText('只纳入T4（未知层级）节点');
    expect(unknownTier).toBeChecked();
    await user.click(unknownTier);
    expect(within(dialog).queryByText(/质量层级只能是/)).toBeNull();

    await user.selectOptions(within(dialog).getByLabelText('模式'), 'chain');
    expect(within(dialog).queryByText(/质量层级只能是/)).toBeNull();
    const chainSelect = within(dialog).getByLabelText('链路');
    await within(chainSelect).findByRole('option', { name: /东京链路/ });
    await user.selectOptions(chainSelect, '7');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body.filter).toEqual(entry.filter);
  });

  it('disables failover with an explicit null when it is unchecked', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      failover: { rank_by: 'latency', minimize_reuse: false },
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 指定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    const checkbox = within(dialog).getByRole('checkbox', {
      name: '账号异常自动换绑',
    });
    expect(checkbox).toBeChecked();
    await user.click(checkbox);
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body.failover).toBeNull();
  });

  it('omits failover when saving a specify entry that never enabled it', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 指定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body).not.toHaveProperty('failover');
    expect(patches[0]!.body.filter).toMatchObject({
      required_services: [],
      max_latency_ms: null,
    });
  });

  it('clears failover when a specify entry stops being specify', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      failover: { rank_by: 'quality', minimize_reuse: true },
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 指定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    await user.selectOptions(within(dialog).getByLabelText('模式'), 'random');
    expect(
      within(dialog).queryByRole('checkbox', { name: '账号异常自动换绑' }),
    ).toBeNull();
    await user.click(within(dialog).getByRole('button', { name: '保存' }));

    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body).toMatchObject({ mode: 'random', failover: null });
  });

  it('validates the failover country order against format, exclusion and allowance', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      filter: {
        ...EMPTY_FILTER,
        countries: ['JP'],
        exclude_countries: ['SG'],
      },
    });
    installReferenceHandlers();
    const { posts, patches } = installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 指定入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    await user.click(
      within(dialog).getByRole('checkbox', { name: '账号异常自动换绑' }),
    );
    const order = within(dialog).getByLabelText('国家优先顺序（可选）');

    await user.type(order, 'JPN');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText(
        '国家优先顺序必须是用逗号分隔的两位国家代码（例如 JP, HK）',
      ),
    ).toBeInTheDocument();
    expect(patches).toHaveLength(0);

    await user.clear(order);
    await user.type(order, 'SG');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText(
        'SG 在排除国家列表里，不能出现在国家优先顺序中',
      ),
    ).toBeInTheDocument();
    expect(patches).toHaveLength(0);

    await user.clear(order);
    await user.type(order, 'US');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    expect(
      await within(dialog).findByText(
        'US 不在允许的国家列表里，不能出现在国家优先顺序中',
      ),
    ).toBeInTheDocument();
    expect(patches).toHaveLength(0);

    // Lowercase input is normalized and duplicates collapse in first-seen order.
    await user.clear(order);
    await user.type(order, 'jp, JP');
    await user.click(within(dialog).getByRole('button', { name: '保存' }));
    await waitFor(() => expect(patches).toHaveLength(1));
    expect(posts).toHaveLength(0);
    expect(patches[0]!.body.failover).toEqual({
      rank_by: 'latency',
      minimize_reuse: false,
      country_order: ['JP'],
    });
  });

  it('hides failover for a seeded system entry without adding other restrictions', async () => {
    const entry = makeEntry({
      id: 1,
      name: '系统入口',
      mode: 'specify',
      system_slot: 'hk',
      category_id: 1,
    });
    installReferenceHandlers();
    installEntryWriteHandlers([entry]);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('系统入口')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '编辑 系统入口' }));
    const dialog = await screen.findByRole('dialog', { name: '编辑条目' });
    expect(
      within(dialog).queryByRole('checkbox', { name: '账号异常自动换绑' }),
    ).toBeNull();
    // The category lock from the existing system-entry rules remains.
    await waitFor(() =>
      expect(within(dialog).getByLabelText('分类')).toBeDisabled(),
    );
  });

  it('shows server failover evidence for specify accounts, including disabled ones', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      failover: { rank_by: 'latency', minimize_reuse: true, country_order: ['JP'] },
    });
    const accountsState = {
      items: [
        makeAccount({
          id: 11,
          entry_id: 1,
          username: 'alice',
          target: { kind: 'node', node_key: 'nk_tokyo' },
          revision: 'acc-1',
          failover: {
            enabled: true,
            status: 'degraded',
            reason: 'latency_exceeded',
            detail: '等待替补',
            needs_retest: true,
            missing_evidence: ['service:openai', 'quality'],
            rank_by: 'latency',
            minimize_reuse: true,
            admission_latency_ms: 300,
            trigger_latency_ms: 600,
            effective_latency_ms: 900,
            exit_ip: '203.0.113.10',
            exit_country: 'jp',
            occupancy: 3,
            source_missing: true,
            services: [
              {
                service: 'openai',
                status: 'fail',
                fresh: true,
                stale_reason: '',
              },
            ],
            last_switch: {
              old_node_key: 'nk_old',
              new_node_key: 'nk_tokyo',
              reason: 'replacement_selected',
              basis: 'latency=900>600',
              created_at: '2026-12-22T03:04:05Z',
            },
          },
        }),
        makeAccount({
          id: 12,
          entry_id: 1,
          username: 'bob',
          enabled: false,
          target: null,
          revision: 'acc-2',
          failover: {
            enabled: false,
            status: 'fixed',
            rank_by: 'latency',
            minimize_reuse: false,
          },
        }),
      ],
    };
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    expect(await within(drawer).findByText('alice')).toBeInTheDocument();
    expect(within(drawer).getByText('超限等待替补')).toBeInTheDocument();
    expect(within(drawer).getByText('待复测')).toBeInTheDocument();
    expect(within(drawer).getByText('缺少证据：服务 OpenAI、质量')).toBeInTheDocument();
    expect(within(drawer).getByText('OpenAI 失败')).toBeInTheDocument();
    expect(within(drawer).getByText('900 ms').closest('p')).toHaveTextContent(
      '生效延迟：900 ms · 准入 ≤ 300 ms · 触发 ≥ 600 ms',
    );
    expect(
      within(drawer).getByText('203.0.113.10').closest('p'),
    ).toHaveTextContent(
      '出口 IP：203.0.113.10 · 国家 JP · 该出口已有 3 个账号',
    );
    expect(
      within(drawer).getByText('延迟超过触发线（latency_exceeded）').closest('p'),
    ).toHaveTextContent('原因：延迟超过触发线（latency_exceeded）：等待替补');
    const lastSwitch = within(drawer).getByText(/上次换绑：/);
    expect(lastSwitch).toHaveTextContent(formatTimestamp('2026-12-22T03:04:05Z'));
    expect(lastSwitch).toHaveTextContent('nk_old');
    expect(lastSwitch).toHaveTextContent('nk_tokyo');
    expect(lastSwitch).toHaveTextContent('已选出替补（replacement_selected）');
    expect(lastSwitch).toHaveTextContent('依据：latency=900>600');

    // A disabled account still shows the server's fixed state.
    expect(within(drawer).getByText('固定')).toBeInTheDocument();
    expect(
      within(drawer).getByText('未启用自动换绑：该账号严格固定，不自动换绑。'),
    ).toBeInTheDocument();
  });

  it('marks specify accounts as fixed when the port has no failover policy', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
    });
    const accountsState = {
      items: [
        makeAccount({
          id: 11,
          entry_id: 1,
          username: 'alice',
          target: { kind: 'node', node_key: 'nk_tokyo' },
        }),
      ],
    };
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    expect(await within(drawer).findByText('alice')).toBeInTheDocument();
    expect(within(drawer).getByText('固定')).toBeInTheDocument();
    expect(
      within(drawer).getByText('该端口未启用自动换绑，账号严格固定。'),
    ).toBeInTheDocument();
  });

  it('auto-picks a node for specify accounts without sending a target', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      failover: { rank_by: 'latency', minimize_reuse: true },
    });
    const accountsState: { items: Account[] } = { items: [] };
    const posts: unknown[] = [];
    const patches: unknown[] = [];
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.post(
        '/api/v1/entries/{id}/accounts',
        async ({ request, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          posts.push(body);
          const created = makeAccount({
            id: 21,
            entry_id: 1,
            username: String(body.username),
            target: { kind: 'node', node_key: 'nk_tokyo' },
            revision: 'acc-21',
          });
          accountsState.items = [...accountsState.items, created];
          return response(201).json(created);
        },
      ),
      mockHttp.patch(
        '/api/v1/entries/{id}/accounts/{accountId}',
        async ({ request, params, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          patches.push(body);
          const current = accountsState.items.find(
            (item) => String(item.id) === params.accountId,
          )!;
          const updated: Account = {
            ...current,
            username:
              typeof body.username === 'string'
                ? body.username
                : current.username,
            target: { kind: 'node', node_key: 'nk_tokyo' },
            revision: `${current.revision}-next`,
          };
          accountsState.items = accountsState.items.map((item) =>
            item.id === current.id ? updated : item,
          );
          return response(200).json(updated);
        },
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const createForm = await within(drawer).findByRole('form', {
      name: '新建账号',
    });
    await user.type(within(createForm).getByLabelText('用户名'), 'bob');
    await user.click(
      within(createForm).getByRole('button', { name: '自动挑选节点' }),
    );
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(posts[0]).toEqual({
      username: 'bob',
      enabled: true,
      auto_assign: true,
    });
    expect(posts[0]).not.toHaveProperty('target');
    expect(
      await within(drawer).findByText(
        /账号 bob 已创建，已自动分配到 东京 01（nk_tokyo）/,
      ),
    ).toBeInTheDocument();

    // Auto-pick also works on edit and still sends no target.
    await user.click(within(drawer).getByRole('button', { name: '编辑账号 bob' }));
    const editForm = await within(drawer).findByRole('form', {
      name: '编辑账号 bob',
    });
    await user.click(
      within(editForm).getByRole('button', { name: '自动挑选节点' }),
    );
    await waitFor(() => expect(patches).toHaveLength(1));
    expect(patches[0]).toEqual({
      username: 'bob',
      enabled: true,
      auto_assign: true,
    });
    expect(patches[0]).not.toHaveProperty('target');
    expect(
      await within(drawer).findByText(
        /账号 bob 已更新，已自动分配到 东京 01（nk_tokyo）/,
      ),
    ).toBeInTheDocument();
  });

  it('shows an occupancy hint for a manual pick on an occupied exit but allows saving', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
    });
    const accountsState: { items: Account[] } = { items: [] };
    const posts: unknown[] = [];
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json({
          entry_id: 1,
          mode: 'specify',
          items: [
            {
              node_key: 'nk_tokyo',
              name: '东京 01',
              protocol: 'vmess',
              country: 'JP',
              ip_family: 'v4',
              quality_tier: 2,
              latency_ms: 120,
              health_state: 'healthy',
              checked_at: '2026-12-18T00:00:00Z',
              exit_ip: '203.0.113.10',
              exit_country: 'jp',
              occupancy: 2,
              services: [],
              source_missing: false,
            },
          ],
          missing_outbound: [],
          engine_checked: true,
          view_source: 'runtime',
          quality_state: 'ok',
          quality_source: 'runtime',
          quality_updated_at: '2026-12-18T00:00:00Z',
          generated_at: '2026-12-18T00:00:00Z',
          candidate_count: 1,
          known_exit_count: 1,
          unknown_exit_count: 0,
          failover_preview: null,
        } satisfies EntryCandidates),
      ),
      mockHttp.post(
        '/api/v1/entries/{id}/accounts',
        async ({ request, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          posts.push(body);
          const created = makeAccount({
            id: 31,
            entry_id: 1,
            username: String(body.username),
            target: { kind: 'node', node_key: 'nk_tokyo' },
          });
          accountsState.items = [...accountsState.items, created];
          return response(201).json(created);
        },
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    await user.click(
      within(form).getByRole('combobox', { name: '目标节点' }),
    );
    const listbox = await within(form).findByRole('listbox', {
      name: '目标节点选项',
    });
    await user.click(within(listbox).getAllByRole('option')[0]!);
    expect(
      await within(form).findByText('该出口已有 2 个账号占用，仍可保存'),
    ).toBeInTheDocument();

    await user.type(within(form).getByLabelText('用户名'), 'carol');
    await user.click(within(form).getByRole('button', { name: '保存账号' }));
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(posts[0]).toEqual({
      username: 'carol',
      enabled: true,
      target: { kind: 'node', node_key: 'nk_tokyo' },
    });
  });

  it('only offers port-admitted candidates for a constrained custom specify port', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      filter: { ...EMPTY_FILTER, max_latency_ms: 300 },
      failover: { rank_by: 'latency', minimize_reuse: true },
    });
    const accountsState: { items: Account[] } = { items: [] };
    const posts: unknown[] = [];
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(
          makeSnapshot({
            nodes: [
              makeNode(),
              makeNode({
                key: 'nk_osaka',
                name: '大阪 02',
                revision: 'node-2',
              }),
            ],
          }),
        ),
      ),
      mockHttp.get('/api/v1/nodes', ({ response }) =>
        response(200).json({
          items: [
            makeNodeDetail(),
            makeNodeDetail({
              key: 'nk_osaka',
              name: '大阪 02',
              revision: 'node-2',
              health: { ...HEALTH, latency_ms: 450 },
            }),
          ],
          next_cursor: null,
        }),
      ),
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(
          makeEntryCandidates([makeEntryCandidate({ occupancy: 2 })]),
        ),
      ),
      mockHttp.post(
        '/api/v1/entries/{id}/accounts',
        async ({ request, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          posts.push(body);
          const created = makeAccount({
            id: 31,
            entry_id: 1,
            username: String(body.username),
            target: { kind: 'node', node_key: 'nk_tokyo' },
          });
          accountsState.items = [...accountsState.items, created];
          return response(201).json(created);
        },
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    const picker = within(form).getByRole('combobox', { name: '目标节点' });
    await waitFor(() => expect(picker).not.toBeDisabled());
    await user.click(picker);
    const listbox = await within(form).findByRole('listbox', {
      name: '目标节点选项',
    });
    await within(listbox).findByText('120 ms');
    const options = within(listbox).getAllByRole('option');
    // Only the admitted Tokyo candidate is offered; the global snapshot's
    // Osaka node is not a valid target for this constrained port.
    expect(options).toHaveLength(1);
    expect(options[0]).toHaveTextContent('东京 01');
    expect(within(listbox).queryByText('大阪 02')).toBeNull();
    expect(within(listbox).queryByText('450 ms')).toBeNull();
    expect(posts).toHaveLength(0);
  });

  it('keeps the picker disabled without falling back when admitted candidates fail', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      filter: { ...EMPTY_FILTER, max_latency_ms: 300 },
    });
    const accountsState: { items: Account[] } = { items: [] };
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(500).json(
          makeProblem({
            title: 'Internal Server Error',
            status: 500,
            code: 'internal',
            detail: '候选计算失败',
            instance: '/api/v1/entries/1/candidates',
          }),
        ),
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    const picker = within(form).getByRole('combobox', { name: '目标节点' });
    await waitFor(() => expect(picker).toBeDisabled());
    expect(picker).toHaveTextContent('候选节点不可用');
    expect(
      await within(form).findByText(/准入候选加载失败：/),
    ).toBeInTheDocument();
    // The snapshot's Tokyo node is not offered as a fallback target.
    expect(within(form).queryByText('东京 01')).toBeNull();
  });

  it('shows loading and keeps the picker disabled until admitted candidates arrive', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      filter: { ...EMPTY_FILTER, max_latency_ms: 300 },
    });
    const accountsState: { items: Account[] } = { items: [] };
    let release = (): void => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', async ({ response }) => {
        await gate;
        return response(200).json(
          makeEntryCandidates([makeEntryCandidate()]),
        );
      }),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    const picker = within(form).getByRole('combobox', { name: '目标节点' });
    await waitFor(() => expect(picker).toBeDisabled());
    expect(picker).toHaveTextContent('候选节点加载中…');
    expect(within(form).queryByText('东京 01')).toBeNull();

    release();
    await waitFor(() => expect(picker).not.toBeDisabled());
    await user.click(picker);
    const listbox = await within(form).findByRole('listbox', {
      name: '目标节点选项',
    });
    expect(within(listbox).getAllByRole('option')).toHaveLength(1);
  });

  it('keeps an unchanged over-limit target while saving other account fields', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      filter: { ...EMPTY_FILTER, max_latency_ms: 300 },
    });
    const accountsState: { items: Account[] } = {
      items: [
        makeAccount({
          id: 11,
          entry_id: 1,
          username: 'alice',
          target: { kind: 'node', node_key: 'nk_osaka' },
          revision: 'acc-1',
        }),
      ],
    };
    const patches: unknown[] = [];
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(
          makeSnapshot({
            nodes: [
              makeNode(),
              makeNode({
                key: 'nk_osaka',
                name: '大阪 02',
                revision: 'node-2',
              }),
            ],
          }),
        ),
      ),
      mockHttp.get('/api/v1/nodes', ({ response }) =>
        response(200).json({
          items: [
            makeNodeDetail(),
            makeNodeDetail({
              key: 'nk_osaka',
              name: '大阪 02',
              revision: 'node-2',
              health: { ...HEALTH, latency_ms: 450 },
            }),
          ],
          next_cursor: null,
        }),
      ),
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(makeEntryCandidates([makeEntryCandidate()])),
      ),
      mockHttp.patch(
        '/api/v1/entries/{id}/accounts/{accountId}',
        async ({ request, params, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          patches.push(body);
          const current = accountsState.items.find(
            (item) => String(item.id) === params.accountId,
          )!;
          const updated: Account = {
            ...current,
            username:
              typeof body.username === 'string'
                ? body.username
                : current.username,
            target: (body.target as Account['target']) ?? current.target,
            revision: `${current.revision}-next`,
          };
          accountsState.items = accountsState.items.map((item) =>
            item.id === current.id ? updated : item,
          );
          return response(200).json(updated);
        },
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });
    expect(await within(drawer).findByText('alice')).toBeInTheDocument();
    await user.click(
      within(drawer).getByRole('button', { name: '编辑账号 alice' }),
    );
    const editForm = await within(drawer).findByRole('form', {
      name: '编辑账号 alice',
    });
    const picker = within(editForm).getByRole('combobox', {
      name: '目标节点',
    });
    await waitFor(() =>
      expect(picker).toHaveTextContent('大阪 02（nk_osaka）'),
    );
    expect(
      within(editForm).getByText(
        /当前绑定 大阪 02（nk_osaka） 不在本端口准入候选中/,
      ),
    ).toBeInTheDocument();

    // The picker only lists admitted candidates; the legacy binding is kept
    // in form state and submitted unchanged.
    await user.click(picker);
    const listbox = await within(editForm).findByRole('listbox', {
      name: '目标节点选项',
    });
    expect(within(listbox).getAllByRole('option')).toHaveLength(1);
    expect(within(listbox).queryByText('大阪 02')).toBeNull();

    const usernameInput = within(editForm).getByLabelText('用户名');
    await user.clear(usernameInput);
    await user.type(usernameInput, 'alice2');
    await user.click(
      within(editForm).getByRole('button', { name: '保存账号' }),
    );
    await waitFor(() => expect(patches).toHaveLength(1));
    expect(patches[0]).toEqual({
      username: 'alice2',
      enabled: true,
      target: { kind: 'node', node_key: 'nk_osaka' },
    });
    expect(
      await within(drawer).findByText(/账号 alice2 已更新/),
    ).toBeInTheDocument();
  });

  it('keeps the global snapshot picker for system specify ports', async () => {
    const entry = makeEntry({
      id: 1,
      name: '系统指定',
      mode: 'specify',
      system_slot: 'hk',
      category_id: 1,
    });
    const accountsState: { items: Account[] } = { items: [] };
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(
          makeSnapshot({
            nodes: [
              makeNode(),
              makeNode({
                key: 'nk_osaka',
                name: '大阪 02',
                revision: 'node-2',
              }),
            ],
          }),
        ),
      ),
      mockHttp.get('/api/v1/nodes', ({ response }) =>
        response(200).json({
          items: [
            makeNodeDetail(),
            makeNodeDetail({
              key: 'nk_osaka',
              name: '大阪 02',
              revision: 'node-2',
              health: { ...HEALTH, latency_ms: 450 },
            }),
          ],
          next_cursor: null,
        }),
      ),
      // A system port ignores this admission answer and uses the snapshot.
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(makeEntryCandidates([makeEntryCandidate()])),
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('系统指定')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 系统指定 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 系统指定',
    });
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const form = await within(drawer).findByRole('form', { name: '新建账号' });
    const picker = within(form).getByRole('combobox', { name: '目标节点' });
    await waitFor(() => expect(picker).not.toBeDisabled());
    await user.click(picker);
    const listbox = await within(form).findByRole('listbox', {
      name: '目标节点选项',
    });
    const options = within(listbox).getAllByRole('option');
    expect(options.map((option) => option.textContent)).toEqual([
      expect.stringContaining('东京 01'),
      expect.stringContaining('大阪 02'),
    ]);
  });

  it('refreshes occupancy after a manual pick is saved and allows another save on the same exit', async () => {
    const entry = makeEntry({
      id: 1,
      name: '指定入口',
      mode: 'specify',
      failover: { rank_by: 'latency', minimize_reuse: true },
    });
    const accountsState: { items: Account[] } = { items: [] };
    let candidateRequests = 0;
    const posts: unknown[] = [];
    installReferenceHandlers();
    installSpecifyDrawerHandlers(entry, accountsState);
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) => {
        candidateRequests += 1;
        return response(200).json(
          makeEntryCandidates([
            makeEntryCandidate({ occupancy: accountsState.items.length }),
          ]),
        );
      }),
      mockHttp.post(
        '/api/v1/entries/{id}/accounts',
        async ({ request, response }) => {
          const body = (await request.json()) as Record<string, unknown>;
          posts.push(body);
          const created = makeAccount({
            id: 30 + posts.length,
            entry_id: 1,
            username: String(body.username),
            target: { kind: 'node', node_key: 'nk_tokyo' },
          });
          accountsState.items = [...accountsState.items, created];
          return response(201).json(created);
        },
      ),
    );

    const { user } = await renderPortsPage();
    expect(await screen.findByText('指定入口')).toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: '管理 指定入口 的账号' }),
    );
    const drawer = await screen.findByRole('dialog', {
      name: '账号管理 · 指定入口',
    });

    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const first = await within(drawer).findByRole('form', { name: '新建账号' });
    await user.click(
      within(first).getByRole('combobox', { name: '目标节点' }),
    );
    const firstOptions = await within(first).findByRole('listbox', {
      name: '目标节点选项',
    });
    await user.click(within(firstOptions).getAllByRole('option')[0]!);
    expect(within(first).queryByText(/该出口已有 .* 个账号占用/)).toBeNull();
    await user.type(within(first).getByLabelText('用户名'), 'carol');
    await user.click(within(first).getByRole('button', { name: '保存账号' }));
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(posts[0]).toEqual({
      username: 'carol',
      enabled: true,
      target: { kind: 'node', node_key: 'nk_tokyo' },
    });

    await within(drawer).findByText('carol');
    await user.click(within(drawer).getByRole('button', { name: '新建账号' }));
    const second = await within(drawer).findByRole('form', {
      name: '新建账号',
    });
    await user.click(
      within(second).getByRole('combobox', { name: '目标节点' }),
    );
    const secondOptions = await within(second).findByRole('listbox', {
      name: '目标节点选项',
    });
    await user.click(within(secondOptions).getAllByRole('option')[0]!);
    expect(
      await within(second).findByText('该出口已有 1 个账号占用，仍可保存'),
    ).toBeInTheDocument();
    expect(candidateRequests).toBeGreaterThanOrEqual(2);

    await user.type(within(second).getByLabelText('用户名'), 'dave');
    await user.click(within(second).getByRole('button', { name: '保存账号' }));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1]).toEqual({
      username: 'dave',
      enabled: true,
      target: { kind: 'node', node_key: 'nk_tokyo' },
    });
  });
});
