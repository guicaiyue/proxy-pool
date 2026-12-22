import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import { mockHttp } from '@proxy-pool/api-client/mocks';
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
    generated_at: '2026-12-21T00:00:00Z',
    ...overrides,
  };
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

    const midRow = screen.getByRole('row', { name: /Mid 01/ });
    expect(within(midRow).getByText('430 ms')).toBeInTheDocument();
    expect(within(midRow).getByText('降级')).toBeInTheDocument();

    expect(calls).toBe(1);
    await user.click(screen.getByRole('button', { name: '重新计算候选' }));
    await waitFor(() => expect(calls).toBe(2));
  });

  it('warns when the runtime could not be asked', async () => {
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(
          200,
        ).json(makeCandidates({ items: [], engine_checked: false })),
      ),
    );
    await renderDrawer(makeEntry());
    expect(
      await screen.findByText(/运行时的出站视图不可用/),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/当前没有可用候选/),
    ).toBeInTheDocument();
  });

  it('explains specify and chain entries instead of listing filter matches', async () => {
    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(makeCandidates({ mode: 'specify' })),
      ),
    );
    const { unmount } = await renderDrawer(makeEntry({ mode: 'specify' }));
    expect(
      await screen.findByText(/specify 模式不使用过滤候选/),
    ).toBeInTheDocument();
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
    unmount();

    server.use(
      mockHttp.get('/api/v1/entries/{id}/candidates', ({ response }) =>
        response(200).json(makeCandidates({ mode: 'chain' })),
      ),
    );
    await renderDrawer(makeEntry({ mode: 'chain', chain_id: 7 }));
    expect(
      await screen.findByText(/chain 模式由链路/),
    ).toBeInTheDocument();
    expect(screen.getByText(/#7/)).toBeInTheDocument();
  });
});
