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
  return {
    entry_id: 1,
    mode: 'random',
    items: [],
    missing_outbound: [],
    engine_checked: true,
    view_source: 'runtime',
    quality_state: 'ok',
    quality_source: 'runtime',
    quality_updated_at: '2026-12-21T00:00:00Z',
    generated_at: '2026-12-21T00:00:00Z',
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

  it('explains specify and chain entries instead of listing filter matches', async () => {
    serveCandidates(makeCandidates({ mode: 'specify' }));
    const { unmount } = await renderDrawer(makeEntry({ mode: 'specify' }));
    expect(
      await screen.findByText(/specify 模式不使用过滤候选/),
    ).toBeInTheDocument();
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
    unmount();

    serveCandidates(makeCandidates({ mode: 'chain' }));
    await renderDrawer(makeEntry({ mode: 'chain', chain_id: 7 }));
    expect(
      await screen.findByText(/chain 模式由链路/),
    ).toBeInTheDocument();
    expect(screen.getByText(/#7/)).toBeInTheDocument();
  });
});
