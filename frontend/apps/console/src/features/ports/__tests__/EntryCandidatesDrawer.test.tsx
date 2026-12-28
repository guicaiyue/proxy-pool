import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { HttpResponse } from 'msw';
import { afterEach, describe, expect, it } from 'vitest';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { formatTimestamp } from '../../../shared/format/format';
import { server } from '../../../shared/test-utils/server';
import type { Entry, EntryCandidates } from '../api';
import { EntryCandidatesDrawer } from '../EntryCandidatesDrawer';

const EMPTY_FILTER: Entry['filter'] = {
  countries: [],
  exclude_countries: [],
  protocols: [],
  source_ids: [],
  tags: [],
  ip_families: [],
};

const QUALITY_UPDATED_AT = '2026-12-22T03:04:05Z';

function makeEntry(overrides: Partial<Entry> = {}): Entry {
  return {
    id: 1,
    name: '低延迟口',
    listen_host: '127.0.0.1',
    port: 20000,
    enabled: true,
    mode: 'random',
    strategy: 'least_conn',
    filter: EMPTY_FILTER,
    system_slot: '',
    category_id: null,
    chain_id: null,
    listener: { state: 'running', error: '', since: null },
    revision: 'rev-1',
    created_at: '2026-12-21T00:00:00Z',
    updated_at: '2026-12-21T00:00:00Z',
    ...overrides,
  };
}

function makeCandidates(
  overrides: Partial<EntryCandidates> = {},
): EntryCandidates {
  const items = overrides.items ?? [];
  return {
    entry_id: 1,
    mode: 'random',
    items,
    missing_outbound: [],
    engine_checked: true,
    view_source: 'runtime',
    quality_state: 'ok',
    quality_source: 'runtime',
    quality_updated_at: '2026-12-21T00:00:00Z',
    generated_at: '2026-12-21T00:00:00Z',
    candidate_count: items.length,
    known_exit_count: 0,
    unknown_exit_count: 0,
    eligible_count: items.length,
    to_explore_count: items.filter((item) => item.latency_ms == null).length,
    over_limit_count: 0,
    failover_preview: null,
    ...overrides,
  };
}

function serveCandidates(payload: EntryCandidates): void {
  server.use(
    mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
      response(200).json(payload),
    ),
  );
}

async function renderDrawer(entry: Entry) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  const user = userEvent.setup();
  const result = render(
    <QueryClientProvider client={queryClient}>
      <EntryCandidatesDrawer entry={entry} onClose={() => undefined} />
    </QueryClientProvider>,
  );
  return { ...result, user };
}

afterEach(() => cleanup());

describe('EntryCandidatesDrawer', () => {
  it('shows the live candidates with latency, missing outbounds and refetches on demand', async () => {
    let calls = 0;
    const payload = makeCandidates({
      items: [
        {
          node_key: 'nk_fast',
          name: 'Fast 01',
          protocol: 'vless',
          country: 'JP',
          ip_family: 'v4',
          path_type: 'direct',
          latency_ms: 120,
          health_state: 'healthy',
          quality_tier: 1,
          checked_at: '2026-12-21T00:00:00Z',
        },
        {
          node_key: 'nk_mid',
          name: 'Mid 01',
          protocol: 'ss',
          country: 'HK',
          ip_family: 'v6',
          path_type: 'direct',
          latency_ms: 430,
          health_state: 'degraded',
          checked_at: null,
        },
      ],
      missing_outbound: ['nk_pending'],
    });
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) => {
        calls += 1;
        return response(200).json(payload);
      }),
    );

    const { user } = await renderDrawer(makeEntry());
    expect(await screen.findByText('Fast 01')).toBeInTheDocument();
    expect(screen.getByText('当前候选 2 个')).toBeInTheDocument();
    expect(screen.getByText('未进引擎 1 个')).toBeInTheDocument();
    expect(screen.getByText('nk_pending')).toBeInTheDocument();

    const fastRow = screen.getByRole('row', { name: /Fast 01/ });
    expect(within(fastRow).getByText('120 ms')).toBeInTheDocument();
    expect(within(fastRow).getByText('JP')).toBeInTheDocument();
    expect(within(fastRow).getByText('正常')).toBeInTheDocument();
    // Quality tiers keep rendering as T1/T2/T3 with ok quality data.
    expect(within(fastRow).getByText('T1')).toBeInTheDocument();

    const midRow = screen.getByRole('row', { name: /Mid 01/ });
    expect(within(midRow).getByText('430 ms')).toBeInTheDocument();
    expect(within(midRow).getByText('降级')).toBeInTheDocument();
    expect(within(midRow).getByText('未评')).toBeInTheDocument();

    // Nothing is said about quality when the data is current.
    expect(screen.queryByText(/质量数据/)).not.toBeInTheDocument();

    expect(calls).toBe(1);
    await user.click(screen.getByRole('button', { name: '重新计算候选' }));
    await waitFor(() => expect(calls).toBe(2));
  });

  it('warns when the runtime could not be asked', async () => {
    serveCandidates(
      makeCandidates({ items: [], engine_checked: false }),
    );
    await renderDrawer(makeEntry());
    expect(
      await screen.findByText(/运行时的出站视图不可用/),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/当前没有可用候选/),
    ).toBeInTheDocument();
  });

  it('warns about stale quality data and shows the last successful read time', async () => {
    serveCandidates(
      makeCandidates({
        quality_state: 'stale',
        quality_source: 'store',
        quality_updated_at: QUALITY_UPDATED_AT,
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            quality_tier: 2,
            checked_at: '2026-12-21T00:00:00Z',
          },
        ],
      }),
    );
    await renderDrawer(makeEntry());

    const banner = await screen.findByText(/质量数据更新失败/);
    expect(banner).toHaveTextContent('正按上次成功快照选路');
    expect(banner).toHaveTextContent('上次成功读取');
    // Localized time, not the raw ISO timestamp.
    expect(banner).toHaveTextContent(formatTimestamp(QUALITY_UPDATED_AT));
    expect(banner.textContent).not.toContain(QUALITY_UPDATED_AT);

    // The tier from the last successful snapshot is still listed.
    const row = screen.getByRole('row', { name: /Fast 01/ });
    expect(within(row).getByText('T2')).toBeInTheDocument();
  });

  it('marks the quality column as unavailable when no snapshot exists', async () => {
    serveCandidates(
      makeCandidates({
        quality_state: 'unavailable',
        quality_source: 'none',
        quality_updated_at: null,
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            checked_at: '2026-12-21T00:00:00Z',
          },
        ],
      }),
    );
    await renderDrawer(makeEntry());

    expect(
      await screen.findByText(/质量数据暂不可用/),
    ).toBeInTheDocument();

    const row = screen.getByRole('row', { name: /Fast 01/ });
    expect(within(row).getByText('暂不可用')).toBeInTheDocument();
    // "No snapshot" must not read as "not yet evaluated".
    expect(within(row).queryByText('未评')).not.toBeInTheDocument();
  });

  it('explains that candidates came from stored data when the runtime view is unreadable', async () => {
    serveCandidates(
      makeCandidates({
        view_source: 'store',
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            quality_tier: 1,
            checked_at: '2026-12-21T00:00:00Z',
          },
        ],
      }),
    );
    await renderDrawer(makeEntry());

    expect(
      await screen.findByText(/运行时状态不可读，候选来自已保存数据/),
    ).toBeInTheDocument();
  });

  it('does not warn when quality data is not part of the entry filter', async () => {
    serveCandidates(
      makeCandidates({
        quality_state: 'not_applicable',
        quality_source: 'none',
        quality_updated_at: null,
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            checked_at: '2026-12-21T00:00:00Z',
          },
        ],
      }),
    );
    await renderDrawer(makeEntry());

    expect(await screen.findByText('Fast 01')).toBeInTheDocument();
    expect(screen.queryByText(/质量数据/)).not.toBeInTheDocument();
    expect(
      screen.queryByText(/运行时状态不可读/),
    ).not.toBeInTheDocument();

    // Tiers do not gate this entry, so the quality column is a plain dash.
    const row = screen.getByRole('row', { name: /Fast 01/ });
    expect(within(row).queryByText('未评')).not.toBeInTheDocument();
    expect(within(row).getByText('—')).toBeInTheDocument();
  });

  it('shows an explicit quality_unavailable error instead of an empty candidate list', async () => {
    const problem = {
      type: 'about:blank',
      title: '质量数据不可用',
      status: 503,
      code: 'quality_unavailable',
      detail: '该端口要求质量层级，但没有可用的质量数据快照，不会放宽质量筛选条件',
      instance: '/api/v1/entries/1/candidates',
      trace_id: 'trace-quality-unavailable',
    };
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        // 503 is a documented contract behaviour but not (yet) a status code in
        // the generated schema, so the response has to be untyped.
        response.untyped(HttpResponse.json(problem, { status: 503 })),
      ),
    );
    await renderDrawer(makeEntry());

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('质量数据不可用，无法计算候选');
    expect(alert).toHaveTextContent(
      '该端口启用了质量条件；质量数据不可用时不会放宽筛选条件，所以这里不列出候选，也不代表候选为零。',
    );
    // Server detail is surfaced verbatim.
    expect(alert).toHaveTextContent(
      '该端口要求质量层级，但没有可用的质量数据快照，不会放宽质量筛选条件',
    );

    // A refused computation must never look like "zero candidates".
    expect(screen.queryByText(/当前候选/)).not.toBeInTheDocument();
    expect(screen.queryByText(/当前没有可用候选/)).not.toBeInTheDocument();
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
  });

  it('explains chain entries instead of listing filter matches', async () => {
    serveCandidates(makeCandidates({ mode: 'chain' }));
    await renderDrawer(makeEntry({ mode: 'chain', chain_id: 7 }));
    expect(
      await screen.findByText(/chain 模式由链路/),
    ).toBeInTheDocument();
    expect(screen.getByText(/#7/)).toBeInTheDocument();
  });

  it('shows exit, occupancy and service evidence in random candidates', async () => {
    serveCandidates(
      makeCandidates({
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            quality_tier: 1,
            checked_at: '2026-12-21T00:00:00Z',
            exit_ip: '203.0.113.20',
            exit_country: 'jp',
            occupancy: 2,
            source_missing: true,
            services: [
              {
                service: 'openai',
                status: 'pass',
                fresh: true,
                stale_reason: '',
                checked_at: '2026-12-21T00:00:00Z',
              },
              {
                service: 'gemini',
                status: 'pass',
                fresh: false,
                stale_reason: 'exit_changed',
              },
            ],
          },
        ],
      }),
    );
    await renderDrawer(makeEntry());

    expect(
      await screen.findByText('1 个候选节点 · 0 个已知独立出口 · 0 个出口待确认'),
    ).toBeInTheDocument();
    const row = screen.getByRole('row', { name: /Fast 01/ });
    expect(within(row).getByText('203.0.113.20')).toBeInTheDocument();
    expect(within(row).getByText('来源缺失')).toBeInTheDocument();
    expect(within(row).getByText('OpenAI 通过')).toBeInTheDocument();
    // A stale pass never reads as current evidence.
    expect(within(row).getByText('Gemini 出口变更')).toBeInTheDocument();
  });

  it('shows the specify landing pool with exit, occupancy and service evidence', async () => {
    serveCandidates(
      makeCandidates({
        mode: 'specify',
        candidate_count: 2,
        known_exit_count: 1,
        unknown_exit_count: 1,
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'direct',
            latency_ms: 120,
            health_state: 'healthy',
            quality_tier: 1,
            checked_at: '2026-12-21T00:00:00Z',
            exit_ip: '203.0.113.10',
            exit_country: 'jp',
            occupancy: 2,
            source_missing: true,
            services: [
              {
                service: 'openai',
                status: 'pass',
                fresh: true,
                stale_reason: '',
                checked_at: '2026-12-21T00:00:00Z',
              },
              {
                service: 'anthropic',
                status: 'fail',
                fresh: true,
                stale_reason: '',
              },
            ],
          },
          {
            node_key: 'nk_mid',
            name: 'Mid 01',
            protocol: 'ss',
            country: 'HK',
            ip_family: 'v6',
            path_type: 'direct',
            latency_ms: null,
            health_state: 'degraded',
            checked_at: null,
            exit_country: 'hk',
            occupancy: 0,
          },
        ],
        failover_preview: {
          enabled: false,
          rank_by: 'country',
          minimize_reuse: true,
          total_accounts: 2,
          keep_accounts: 1,
          degraded_accounts: 0,
          switch_accounts: 1,
          waiting_accounts: 0,
          unavailable_accounts: 0,
          accounts: [
            {
              account_id: 1,
              username: 'alice',
              current_node_key: 'nk_fast',
              status: 'switch',
              reason: 'latency_exceeded',
              detail: '延迟 900 ms 超过触发线',
              replacement_node_key: 'nk_mid',
            },
            {
              account_id: 2,
              username: 'bob',
              current_node_key: 'nk_mid',
              status: 'keep',
              reason: '',
              detail: '',
            },
          ],
        },
      }),
    );
    await renderDrawer(makeEntry({ mode: 'specify' }));

    expect(
      await screen.findByText(
        '2 个候选节点 · 1 个已知独立出口 · 1 个出口待确认',
      ),
    ).toBeInTheDocument();
    const table = screen.getByRole('table', { name: '指定端口候选池' });
    const fastRow = within(table).getByRole('row', { name: /Fast 01/ });
    expect(within(fastRow).getByText('#1')).toBeInTheDocument();
    expect(within(fastRow).getByText('合格')).toBeInTheDocument();
    expect(within(fastRow).getByText('120 ms')).toBeInTheDocument();
    expect(within(fastRow).getByText('203.0.113.10')).toBeInTheDocument();
    expect(within(fastRow).getByText('2 个账号占用')).toBeInTheDocument();
    expect(within(fastRow).getByText('OpenAI 通过')).toBeInTheDocument();
    expect(within(fastRow).getByText('Claude 失败')).toBeInTheDocument();
    expect(within(fastRow).getByText('来源缺失')).toBeInTheDocument();

    const midRow = within(table).getByRole('row', { name: /Mid 01/ });
    expect(within(midRow).getByText('延迟未知')).toBeInTheDocument();
    expect(within(midRow).getByText('待确认')).toBeInTheDocument();
    expect(within(midRow).getByText('0 个账号占用')).toBeInTheDocument();
    expect(within(midRow).getByText('未检测')).toBeInTheDocument();

    // A disabled policy still explains the impact, without claiming a switch.
    expect(
      screen.getByText(
        '开启自动换绑后预计影响：2 个账号（换绑 1、超限等待 0、等待数据 0、不可用 0）',
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/当前未启用自动换绑：specify 账号仍严格固定/),
    ).toBeInTheDocument();
    expect(screen.getByText('alice')).toBeInTheDocument();
    expect(
      screen.getByText('延迟超过触发线（latency_exceeded）：延迟 900 ms 超过触发线'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('排序：国家优先 · 尽量分散出口 IP'),
    ).toBeInTheDocument();
  });

  it('shows current statuses when failover is enabled', async () => {
    serveCandidates(
      makeCandidates({
        mode: 'specify',
        candidate_count: 0,
        items: [],
        failover_preview: {
          enabled: true,
          rank_by: 'latency',
          minimize_reuse: false,
          total_accounts: 2,
          keep_accounts: 1,
          degraded_accounts: 1,
          switch_accounts: 0,
          waiting_accounts: 0,
          unavailable_accounts: 0,
          accounts: [
            {
              account_id: 1,
              username: 'alice',
              current_node_key: 'nk_fast',
              status: 'keep',
              reason: '',
              detail: '',
            },
            {
              account_id: 2,
              username: 'bob',
              current_node_key: 'nk_mid',
              status: 'degraded',
              reason: 'latency_exceeded',
              detail: '等待替补',
            },
          ],
        },
      }),
    );
    await renderDrawer(makeEntry({ mode: 'specify' }));

    expect(
      await screen.findByText(
        '自动换绑已启用：2 个账号（保持 1、换绑 0、超限等待 1、等待数据 0、不可用 0）',
      ),
    ).toBeInTheDocument();
    expect(screen.getByText('已启用')).toBeInTheDocument();
    expect(screen.getByText('超限等待替补')).toBeInTheDocument();
    expect(screen.getByText('保持')).toBeInTheDocument();
    expect(
      screen.getByText(/当前没有合格落地候选/),
    ).toBeInTheDocument();
  });

  it('shows eligible/to-explore/over-limit counts and per-candidate path type for specify candidates', async () => {
    serveCandidates(
      makeCandidates({
        mode: 'specify',
        candidate_count: 2,
        known_exit_count: 1,
        unknown_exit_count: 1,
        eligible_count: 5,
        to_explore_count: 2,
        over_limit_count: 1,
        items: [
          {
            node_key: 'nk_fast',
            name: 'Fast 01',
            protocol: 'vless',
            country: 'JP',
            ip_family: 'v4',
            path_type: 'transit',
            latency_ms: 120,
            health_state: 'healthy',
            quality_tier: 1,
            checked_at: '2026-12-21T00:00:00Z',
            exit_ip: '203.0.113.10',
            exit_country: 'jp',
            occupancy: 1,
          },
          {
            node_key: 'nk_mid',
            name: 'Mid 01',
            protocol: 'ss',
            country: 'HK',
            ip_family: 'v6',
            path_type: 'unknown',
            latency_ms: null,
            health_state: 'degraded',
            checked_at: null,
          },
        ],
      }),
    );
    await renderDrawer(makeEntry({ mode: 'specify' }));

    expect(await screen.findByTestId('candidates-eligible-count')).toHaveTextContent(
      '合格基础 5 个',
    );
    expect(
      screen.getByTestId('candidates-to-explore-count'),
    ).toHaveTextContent('待探索 2 个');
    expect(
      screen.getByTestId('candidates-over-limit-count'),
    ).toHaveTextContent('超限待优化 1 个');

    const fastRow = screen.getByRole('row', { name: /Fast 01/ });
    const fastPath = within(fastRow).getByTestId('candidate-path-type-nk_fast');
    expect(fastPath).toHaveAttribute('data-path-type', 'transit');
    expect(fastPath).toHaveTextContent('中转');

    const midRow = screen.getByRole('row', { name: /Mid 01/ });
    const midPath = within(midRow).getByTestId('candidate-path-type-nk_mid');
    expect(midPath).toHaveAttribute('data-path-type', 'unknown');
    expect(midPath).toHaveTextContent('未知');
  });
});
