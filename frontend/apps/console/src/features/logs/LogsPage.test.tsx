import './test-env';
import type { components } from '@proxy-pool/api-client';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';

type LogEntry = components['schemas']['LogEntry'];
type Problem = components['schemas']['Problem'];

const realtime = vi.hoisted(() => {
  type SseListener = (event: { event: string; data: string; id?: string }) => void;
  const logListeners = new Set<SseListener>();
  const statusListeners = new Set<(status: string) => void>();
  const gapListeners = new Set<() => void>();
  const state = {
    startLogsCalls: 0,
    stopLogsCalls: 0,
    logsStatus: 'open',
    coreStatus: 'open',
  };
  const manager = {
    startLogs() {
      state.startLogsCalls += 1;
      state.logsStatus = 'open';
    },
    stopLogs() {
      state.stopLogsCalls += 1;
      state.logsStatus = 'stopped';
    },
    addLogListener(listener: SseListener) {
      logListeners.add(listener);
      return () => {
        logListeners.delete(listener);
      };
    },
    subscribeStatus(listener: (status: string) => void) {
      statusListeners.add(listener);
      return () => {
        statusListeners.delete(listener);
      };
    },
    addGapListener(listener: () => void) {
      gapListeners.add(listener);
      return () => {
        gapListeners.delete(listener);
      };
    },
    getStatus: () => state.coreStatus,
    getLogsStatus: () => state.logsStatus,
  };
  return {
    manager,
    state,
    logListeners,
    gapListeners,
    emitLog(entry: unknown) {
      for (const listener of [...logListeners]) {
        listener({ event: 'log', data: JSON.stringify(entry) });
      }
    },
    reset() {
      logListeners.clear();
      statusListeners.clear();
      gapListeners.clear();
      state.startLogsCalls = 0;
      state.stopLogsCalls = 0;
      state.logsStatus = 'open';
      state.coreStatus = 'open';
    },
  };
});

vi.mock('../../shared/realtime', () => ({ streamManager: realtime.manager }));

const initialLogs: LogEntry[] = [
  { seq: 1, at: '2026-12-18T05:00:00Z', level: 'info', message: 'server started' },
  { seq: 2, at: '2026-12-18T05:00:01Z', level: 'error', message: 'boom happens' },
];

const internalProblem: Problem = {
  type: 'https://proxy-pool.local/problems/internal',
  title: 'Internal error',
  status: 500,
  code: 'internal',
  detail: 'logs exploded',
  instance: '/api/v1/logs',
  trace_id: 'trace-logs-1',
};

const snapshotFixture = {
  revision: 'cat-1',
  generated_at: '2026-12-22T00:00:00Z',
  engine: {
    hash: 'engine-1',
    state: 'ready' as const,
    generation: 1,
    outbounds: 1,
    since: '2026-12-22T00:00:00Z',
  },
  nodes: [],
  entries: [],
  chains: [],
  zones: [],
  counts: { nodes: 0, entries: 0, chains: 0, sources: 0, zones: 0 },
};

async function renderLogsPage(options: { view?: 'raw' | 'connections' } = {}) {
  const { LogsPage } = await import('./LogsPage');
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  const view = options.view ?? 'raw';
  if (view === 'raw') {
    // The connections tab mounts first; keep its request answered so the raw
    // log tests do not depend on an unhandled request.
    server.use(
      mockHttp.get('/api/v1/connections', ({ response }) =>
        response(200).json({ items: [], active: 0 }),
      ),
    );
  }
  const result = render(
    <QueryClientProvider client={client}>
      <LogsPage />
    </QueryClientProvider>,
  );
  if (view === 'raw') {
    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: '原始日志' }));
  }
  return result;
}

describe('LogsPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
    realtime.reset();
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('loads persisted history, starts the logs stream and shows connection status', async () => {
    const requests: URL[] = [];
    server.use(
      mockHttp.get('/api/v1/logs', ({ request, response }) => {
        requests.push(new URL(request.url));
        return response(200).json({ items: initialLogs, latest: 2 });
      }),
    );

    const { unmount } = await renderLogsPage();

    expect(await screen.findByText(/server started/)).toBeInTheDocument();
    expect(screen.getByText(/boom happens/)).toBeInTheDocument();
    expect(realtime.state.startLogsCalls).toBe(1);
    expect(requests[0]?.searchParams.get('after')).toBe('0');
    expect(requests[0]?.searchParams.get('limit')).toBe('200');
    expect(requests[0]?.searchParams.get('level')).toBeNull();
    expect(screen.getByText(/日志流：已连接/)).toBeInTheDocument();
    expect(screen.getByTestId('logs-count')).toHaveTextContent('显示 2 条');

    unmount();
    expect(realtime.state.stopLogsCalls).toBe(1);
    expect(realtime.logListeners.size).toBe(0);
  });

  it('appends live SSE log events and supports clear', async () => {
    server.use(
      mockHttp.get('/api/v1/logs', ({ response }) =>
        response(200).json({ items: initialLogs, latest: 2 }),
      ),
    );
    const user = userEvent.setup();
    await renderLogsPage();
    await screen.findByText(/server started/);

    act(() => {
      realtime.emitLog({
        seq: 3,
        at: '2026-12-18T05:00:02Z',
        level: 'warn',
        message: 'live warning line',
      });
    });

    expect(await screen.findByText(/live warning line/)).toBeInTheDocument();
    expect(screen.getByTestId('logs-count')).toHaveTextContent('显示 3 条');

    await user.click(screen.getByRole('button', { name: '清空' }));
    expect(screen.queryByText(/server started/)).not.toBeInTheDocument();
    expect(screen.queryByText(/live warning line/)).not.toBeInTheDocument();
    expect(screen.getByTestId('logs-count')).toHaveTextContent('显示 0 条');
  });

  it('filters history through the backend level param and filters live events locally', async () => {
    const requests: URL[] = [];
    server.use(
      mockHttp.get('/api/v1/logs', ({ request, response }) => {
        const url = new URL(request.url);
        requests.push(url);
        const level = url.searchParams.get('level');
        const items = level ? initialLogs.filter((entry) => entry.level === level) : initialLogs;
        return response(200).json({
          items,
          latest: items[items.length - 1]?.seq ?? 0,
        });
      }),
    );
    const user = userEvent.setup();
    await renderLogsPage();
    await screen.findByText(/server started/);

    await user.selectOptions(screen.getByLabelText('日志级别'), 'error');
    await waitFor(() =>
      expect(requests.some((url) => url.searchParams.get('level') === 'error')).toBe(true),
    );
    await waitFor(() =>
      expect(screen.queryByText(/server started/)).not.toBeInTheDocument(),
    );
    expect(await screen.findByText(/boom happens/)).toBeInTheDocument();

    act(() => {
      realtime.emitLog({
        seq: 3,
        at: '2026-12-18T05:00:02Z',
        level: 'info',
        message: 'hidden live info',
      });
      realtime.emitLog({
        seq: 4,
        at: '2026-12-18T05:00:03Z',
        level: 'error',
        message: 'live error line',
      });
    });

    expect(await screen.findByText(/live error line/)).toBeInTheDocument();
    expect(screen.queryByText(/hidden live info/)).not.toBeInTheDocument();
  });

  it('pauses and resumes follow via LogViewer paused state', async () => {
    server.use(
      mockHttp.get('/api/v1/logs', ({ response }) =>
        response(200).json({ items: initialLogs, latest: 2 }),
      ),
    );
    const user = userEvent.setup();
    await renderLogsPage();
    await screen.findByText(/server started/);

    const logRegion = screen.getByRole('log', { name: '日志' });
    expect(logRegion).not.toHaveAttribute('data-paused');

    await user.click(screen.getByRole('button', { name: '暂停跟随' }));
    expect(screen.getByRole('button', { name: '继续跟随' })).toHaveAttribute(
      'aria-pressed',
      'true',
    );
    expect(screen.getByRole('log', { name: '日志' })).toHaveAttribute('data-paused', 'true');

    act(() => {
      realtime.emitLog({
        seq: 3,
        at: '2026-12-18T05:00:02Z',
        level: 'info',
        message: 'buffered while paused',
      });
    });
    expect(await screen.findByText(/buffered while paused/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '继续跟随' }));
    expect(screen.getByRole('button', { name: '暂停跟随' })).toHaveAttribute(
      'aria-pressed',
      'false',
    );
    expect(screen.getByRole('log', { name: '日志' })).not.toHaveAttribute('data-paused');
  });

  it('refetches history when the stream reports a gap', async () => {
    let calls = 0;
    server.use(
      mockHttp.get('/api/v1/logs', ({ response }) => {
        calls += 1;
        if (calls === 1) {
          return response(200).json({ items: initialLogs, latest: 2 });
        }
        return response(200).json({
          items: [
            ...initialLogs,
            { seq: 3, at: '2026-12-18T05:00:02Z', level: 'info', message: 'refetched line' },
          ],
          latest: 3,
        });
      }),
    );
    await renderLogsPage();
    await screen.findByText(/server started/);

    act(() => {
      for (const listener of [...realtime.gapListeners]) listener();
    });

    expect(await screen.findByText(/refetched line/)).toBeInTheDocument();
    expect(calls).toBeGreaterThanOrEqual(2);
  });

  it('shows an ApiError code when history fails', async () => {
    server.use(
      mockHttp.get('/api/v1/logs', ({ response }) => response(500).json(internalProblem)),
    );
    await renderLogsPage();

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Internal error');
    expect(alert).toHaveTextContent('logs exploded');
    expect(alert).toHaveTextContent('code: internal');
    expect(alert).toHaveTextContent('trace-logs-1');
  });

  it('lists live connections with route, traffic and close', async () => {
    const started = new Date(Date.now() - 5000).toISOString();
    let closed = false;
    server.use(
      mockHttp.get('/api/v1/connections', ({ response }) =>
        response(200).json({
          items: [
            {
              id: 12,
              entry_id: 3,
              listen_addr: '127.0.0.1:20006',
              client_addr: '127.0.0.1:5555',
              username: 'team-xirizhi01',
              protocol: 'socks5',
              network: 'tcp',
              host: 'www.google.com',
              port: 443,
              route: {
                node_key: 'nk_jp',
                chain_id: null,
                path_key: '',
                tag: 'nk_jp',
                country: 'jp',
              },
              state: closed ? 'closed' : 'active',
              error: closed ? 'closed by operator' : '',
              started_at: started,
              closed_at: closed ? new Date().toISOString() : null,
              bytes_up: 1024,
              bytes_down: 2048,
            },
          ],
          active: closed ? 0 : 1,
        }),
      ),
      mockHttp.get('/api/v1/snapshot', ({ response }) =>
        response(200).json(snapshotFixture),
      ),
      mockHttp.post('/api/v1/connections/{id}/close', ({ response }) => {
        closed = true;
        return response(204).empty();
      }),
    );

    await renderLogsPage({ view: 'connections' });
    expect(await screen.findByText('www.google.com:443')).toBeInTheDocument();
    expect(screen.getByText('账号 team-xirizhi01')).toBeInTheDocument();
    expect(screen.getByText('JP')).toBeInTheDocument();
    expect(screen.getByText('2.0 KiB')).toBeInTheDocument();
    expect(screen.getByTestId('connections-count')).toHaveTextContent(
      '进行中 1 个 · 历史 0 条',
    );

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: '关闭连接 12' }));
    await waitFor(() => expect(screen.getByText('已关闭')).toBeInTheDocument());
    expect(screen.getByTestId('connections-count')).toHaveTextContent(
      '进行中 0 个 · 历史 1 条',
    );
  });
});
