import './test-env';
import type { components } from '@proxy-pool/api-client';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import { KNOWN_EVENT_TYPES, eventTypeTone } from './model';

type Event = components['schemas']['Event'];
type Problem = components['schemas']['Problem'];

const realtime = vi.hoisted(() => {
  type SseListener = (event: { event: string; data: string; id?: string }) => void;
  const eventListeners = new Set<SseListener>();
  const statusListeners = new Set<(status: string) => void>();
  const state = { coreStatus: 'open' };
  const manager = {
    addEventListener(listener: SseListener) {
      eventListeners.add(listener);
      return () => {
        eventListeners.delete(listener);
      };
    },
    addGapListener() {
      return () => undefined;
    },
    addLogListener() {
      return () => undefined;
    },
    subscribeStatus(listener: (status: string) => void) {
      statusListeners.add(listener);
      return () => {
        statusListeners.delete(listener);
      };
    },
    startCore() {},
    stopCore() {},
    startLogs() {},
    stopLogs() {},
    getStatus: () => state.coreStatus,
    getLogsStatus: () => 'idle',
  };
  return {
    manager,
    state,
    eventListeners,
    emit(type: string, payload: unknown) {
      const sse = { event: type, data: JSON.stringify(payload) };
      for (const listener of [...eventListeners]) listener(sse);
    },
    reset() {
      eventListeners.clear();
      statusListeners.clear();
      state.coreStatus = 'open';
    },
  };
});

vi.mock('../../shared/realtime', () => ({ streamManager: realtime.manager }));

const historyEvents: Event[] = [
  {
    seq: 1,
    type: 'engine.rebuilt',
    at: '2026-12-18T05:10:00Z',
    data: { hash: 'hash-one', generation: 1, outbounds: 2 },
  },
  {
    seq: 2,
    type: 'source.run_finished',
    at: '2026-12-18T05:11:00Z',
    data: { source_id: 7, run_id: 9, state: 'applied' },
  },
];

const internalProblem: Problem = {
  type: 'https://proxy-pool.local/problems/internal',
  title: 'Internal error',
  status: 500,
  code: 'internal',
  detail: 'events exploded',
  instance: '/api/v1/events',
  trace_id: 'trace-events-1',
};

async function renderEventsPage() {
  const { EventsPage } = await import('./EventsPage');
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <EventsPage />
    </QueryClientProvider>,
  );
}

describe('EventsPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
    realtime.reset();
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('loads history, expands event JSON and filters by type', async () => {
    const requests: URL[] = [];
    server.use(
      mockHttp.get('/api/v1/events', ({ request, response }) => {
        requests.push(new URL(request.url));
        return response(200).json({ items: historyEvents, latest_seq: 2 });
      }),
    );
    const user = userEvent.setup();
    await renderEventsPage();

    const list = await screen.findByRole('list', { name: '事件列表' });
    expect(within(list).getByText('engine.rebuilt')).toBeInTheDocument();
    expect(within(list).getByText('source.run_finished')).toBeInTheDocument();
    expect(within(list).getByText(/hash=hash-one/)).toBeInTheDocument();
    expect(within(list).getByText(/source_id=7/)).toBeInTheDocument();
    expect(requests[0]?.searchParams.get('after_seq')).toBe('0');
    expect(requests[0]?.searchParams.get('limit')).toBe('200');

    await user.click(screen.getByRole('button', { name: '查看事件 #1 详情' }));
    const detail = screen.getByTestId('event-detail-1');
    expect(detail).toHaveTextContent('hash-one');
    expect(detail).toHaveTextContent('generation');
    await user.click(screen.getByRole('button', { name: '收起事件 #1 详情' }));
    expect(screen.queryByTestId('event-detail-1')).not.toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText('事件类型筛选'), 'engine.rebuilt');
    expect(within(list).queryByText('source.run_finished')).not.toBeInTheDocument();
    expect(within(list).getByText('engine.rebuilt')).toBeInTheDocument();
    expect(screen.getByTestId('events-count')).toHaveTextContent('显示 1 / 共 2 条');
  });

  it('prepends live SSE events and buffers them while paused', async () => {
    server.use(
      mockHttp.get('/api/v1/events', ({ response }) =>
        response(200).json({ items: [historyEvents[0]!], latest_seq: 1 }),
      ),
    );
    const user = userEvent.setup();
    await renderEventsPage();
    const list = await screen.findByRole('list', { name: '事件列表' });
    expect(within(list).getByText('engine.rebuilt')).toBeInTheDocument();

    act(() => {
      realtime.emit('engine.build_failed', {
        seq: 2,
        type: 'engine.build_failed',
        at: '2026-12-18T05:12:00Z',
        data: { error: 'build blew up', hash: 'bad-hash' },
      });
    });
    expect(await within(list).findByText('engine.build_failed')).toBeInTheDocument();
    expect(within(list).getByText(/error=build blew up/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '暂停' }));
    expect(screen.getByRole('button', { name: '继续' })).toHaveAttribute('aria-pressed', 'true');

    act(() => {
      realtime.emit('settings.changed', {
        seq: 3,
        type: 'settings.changed',
        at: '2026-12-18T05:13:00Z',
        data: { keys: ['probe_interval_s'] },
      });
    });
    expect(within(list).queryByText('settings.changed')).not.toBeInTheDocument();
    expect(screen.getByTestId('events-pending')).toHaveTextContent('1 条待显示');

    await user.click(screen.getByRole('button', { name: '继续' }));
    expect(await within(list).findByText('settings.changed')).toBeInTheDocument();
    expect(screen.queryByTestId('events-pending')).not.toBeInTheDocument();
    expect(within(list).getByText(/probe_interval_s/)).toBeInTheDocument();
  });

  it('refetches history after stream.gap', async () => {
    let calls = 0;
    server.use(
      mockHttp.get('/api/v1/events', ({ response }) => {
        calls += 1;
        if (calls === 1) {
          return response(200).json({ items: [historyEvents[0]!], latest_seq: 1 });
        }
        return response(200).json({
          items: [
            ...historyEvents.slice(0, 1),
            {
              seq: 5,
              type: 'probe.sweep_finished',
              at: '2026-12-18T05:20:00Z',
              data: { total: 8, failed: 1, suspect: false, applied: true },
            },
          ],
          latest_seq: 5,
        });
      }),
    );
    await renderEventsPage();
    await screen.findByRole('list', { name: '事件列表' });
    expect(calls).toBe(1);

    act(() => {
      realtime.emit('stream.gap', { latest_seq: 5, window: 1000 });
    });

    expect(
      await within(screen.getByRole('list', { name: '事件列表' })).findByText(
        'probe.sweep_finished',
      ),
    ).toBeInTheDocument();
    expect(calls).toBeGreaterThanOrEqual(2);
  });

  it('backfills a sequence hole through GET /events?after_seq=<lastSeq>', async () => {
    const requests: URL[] = [];
    server.use(
      mockHttp.get('/api/v1/events', ({ request, response }) => {
        const url = new URL(request.url);
        requests.push(url);
        const after = url.searchParams.get('after_seq');
        if (after === '1') {
          return response(200).json({
            items: [
              {
                seq: 2,
                type: 'node.catalog_changed',
                at: '2026-12-18T05:14:00Z',
                data: { source_id: 3, count: 4 },
              },
              {
                seq: 3,
                type: 'node.health_changed',
                at: '2026-12-18T05:15:00Z',
                data: { node_key: 'nk_1', state: 'healthy' },
              },
            ],
            latest_seq: 4,
          });
        }
        return response(200).json({ items: [historyEvents[0]!], latest_seq: 1 });
      }),
    );
    await renderEventsPage();
    const list = await screen.findByRole('list', { name: '事件列表' });

    act(() => {
      realtime.emit('node.profile_updated', {
        seq: 4,
        type: 'node.profile_updated',
        at: '2026-12-18T05:16:00Z',
        data: { node_key: 'nk_1', purity_score: 80 },
      });
    });

    expect(await within(list).findByText('node.catalog_changed')).toBeInTheDocument();
    expect(within(list).getByText('node.health_changed')).toBeInTheDocument();
    expect(within(list).getByText('node.profile_updated')).toBeInTheDocument();
    await waitFor(() =>
      expect(requests.some((url) => url.searchParams.get('after_seq') === '1')).toBe(true),
    );
  });

  it('shows an ApiError code when history fails', async () => {
    server.use(
      mockHttp.get('/api/v1/events', ({ response }) => response(500).json(internalProblem)),
    );
    await renderEventsPage();

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Internal error');
    expect(alert).toHaveTextContent('events exploded');
    expect(alert).toHaveTextContent('code: internal');
    expect(alert).toHaveTextContent('trace-events-1');
  });

  it('knows chain.auto_switched and offers it in the type filter', async () => {
    server.use(
      mockHttp.get('/api/v1/events', ({ response }) =>
        response(200).json({
          items: [
            {
              seq: 1,
              type: 'chain.auto_switched',
              at: '2026-12-18T05:10:00Z',
              data: { chain_id: 2, from: 'demo-a', to: 'demo-b' },
            },
          ],
          latest_seq: 1,
        }),
      ),
    );
    expect(KNOWN_EVENT_TYPES).toContain('chain.auto_switched');
    expect(eventTypeTone('chain.auto_switched')).toBe('info');

    await renderEventsPage();
    const list = await screen.findByRole('list', { name: '事件列表' });
    expect(within(list).getByText('chain.auto_switched')).toBeInTheDocument();
    expect(
      screen.getByRole('option', { name: 'chain.auto_switched' }),
    ).toBeInTheDocument();
  });

  it('knows chain.node_switched and node.tier_changed and exposes them in the filter', async () => {
    server.use(
      mockHttp.get('/api/v1/events', ({ response }) =>
        response(200).json({
          items: [
            {
              seq: 2,
              type: 'chain.node_switched',
              at: '2026-12-18T05:12:00Z',
              data: {
                chain_id: 3,
                landing_node_key: 'nk_landing',
                old_prefix: ['nk_a'],
                new_prefix: [],
                reason: 'faster',
              },
            },
            {
              seq: 1,
              type: 'node.tier_changed',
              at: '2026-12-18T05:11:00Z',
              data: {
                node_key: 'nk_landing',
                old_tier: 2,
                new_tier: 1,
                quality_score: 88,
                reason: 'quality improved',
              },
            },
          ],
          latest_seq: 2,
        }),
      ),
    );
    expect(KNOWN_EVENT_TYPES).toContain('chain.node_switched');
    expect(KNOWN_EVENT_TYPES).toContain('node.tier_changed');
    expect(eventTypeTone('chain.node_switched')).toBe('info');
    expect(eventTypeTone('node.tier_changed')).toBe('warning');

    await renderEventsPage();
    const list = await screen.findByRole('list', { name: '事件列表' });
    expect(within(list).getByText('chain.node_switched')).toBeInTheDocument();
    expect(within(list).getByText('node.tier_changed')).toBeInTheDocument();
    expect(
      screen.getByRole('option', { name: 'chain.node_switched' }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('option', { name: 'node.tier_changed' }),
    ).toBeInTheDocument();
  });
});
