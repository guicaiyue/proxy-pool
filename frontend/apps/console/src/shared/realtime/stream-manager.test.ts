import { describe, expect, it, vi } from 'vitest';
import { StreamManager, buildStreamUrl } from './stream-manager';
import type { SseEvent } from './sse-parser';

function openResponse(): Response {
  const stream = new ReadableStream<Uint8Array>({
    start() {
      // keep the stream open
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { 'Content-Type': 'text/event-stream' },
  });
}

describe('buildStreamUrl', () => {
  it('builds the single stream endpoint with channels and no token', () => {
    expect(buildStreamUrl('', ['events', 'operations'])).toBe(
      '/api/v1/stream?channels=events%2Coperations',
    );
    expect(buildStreamUrl('https://pool.example/', ['logs'])).toBe(
      'https://pool.example/api/v1/stream?channels=logs',
    );
  });
});

describe('StreamManager', () => {
  it('starts core (events,operations) and logs (logs) on separate connections and stops all', async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () => openResponse());
    const manager = new StreamManager({
      baseUrl: '',
      getToken: () => 'tok',
      fetchImpl,
    });

    const statuses: string[] = [];
    const unsubscribe = manager.subscribeStatus((status) => statuses.push(status));
    manager.startCore();
    manager.startCore();
    manager.startLogs();

    await vi.waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(2));
    const urls = fetchImpl.mock.calls.map(([url]) => String(url));
    expect(urls).toEqual([
      '/api/v1/stream?channels=events%2Coperations',
      '/api/v1/stream?channels=logs',
    ]);
    for (const [, init] of fetchImpl.mock.calls) {
      expect((init?.headers as Headers).get('Authorization')).toBe('Bearer tok');
    }
    await vi.waitFor(() => expect(manager.getStatus()).toBe('open'));
    expect(manager.getLogsStatus()).toBe('open');
    expect(statuses).toContain('open');

    manager.stopAll();
    expect(manager.getStatus()).toBe('stopped');
    expect(manager.getLogsStatus()).toBe('stopped');
    unsubscribe();
  });

  it('invokes gap listeners on stream.gap and forwards events to subscribers', async () => {
    const encoder = new TextEncoder();
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    const stream = new ReadableStream<Uint8Array>({
      start(c) {
        controller = c;
      },
    });
    const fetchImpl = vi.fn<typeof fetch>(
      async () =>
        new Response(stream, {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        }),
    );
    const manager = new StreamManager({
      baseUrl: '',
      getToken: () => 'tok',
      fetchImpl,
    });
    const seen: SseEvent[] = [];
    const gaps = vi.fn();
    manager.addEventListener((event) => seen.push(event));
    manager.addGapListener(gaps);
    manager.startCore();
    await vi.waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(1));

    controller.enqueue(
      encoder.encode(
        'event: node.health_changed\ndata: {"node_key":"nk_1"}\n\nevent: stream.gap\ndata: {}\n\n',
      ),
    );
    await vi.waitFor(() => expect(seen).toHaveLength(2));
    expect(seen[0]).toMatchObject({ event: 'node.health_changed', data: '{"node_key":"nk_1"}' });
    expect(gaps).toHaveBeenCalledTimes(1);
    manager.stopAll();
  });

  it('routes 401 to onUnauthorized and stops', async () => {
    const onUnauthorized = vi.fn();
    const fetchImpl = vi.fn<typeof fetch>(
      async () => new Response(null, { status: 401 }),
    );
    const manager = new StreamManager({
      baseUrl: '',
      getToken: () => 'expired',
      onUnauthorized,
      fetchImpl,
    });
    manager.startCore();
    await vi.waitFor(() => expect(onUnauthorized).toHaveBeenCalledTimes(1));
    expect(manager.getStatus()).toBe('stopped');
  });

  it('keeps public methods bound when destructured or passed as callbacks', async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () => openResponse());
    const manager = new StreamManager({
      baseUrl: '',
      getToken: () => 'tok',
      fetchImpl,
    });
    const {
      startCore,
      startLogs,
      stopAll,
      getStatus,
      getLogsStatus,
      subscribeStatus,
      subscribeLogsStatus,
      addEventListener,
      addLogListener,
      addGapListener,
    } = manager;
    const coreStatuses: string[] = [];
    const logsStatuses: string[] = [];
    const cleanups = [
      subscribeStatus((status) => coreStatuses.push(status)),
      subscribeLogsStatus((status) => logsStatuses.push(status)),
      addEventListener(() => {}),
      addLogListener(() => {}),
      addGapListener(() => {}),
    ];

    expect(getStatus()).toBe('idle');
    expect(getLogsStatus()).toBe('idle');

    startCore();
    startLogs();
    await vi.waitFor(() => {
      expect(getStatus()).toBe('open');
      expect(getLogsStatus()).toBe('open');
    });
    expect(coreStatuses).toContain('open');
    expect(logsStatuses).toContain('open');

    stopAll();
    expect(coreStatuses).toContain('stopped');
    expect(logsStatuses).toContain('stopped');
    expect(getStatus()).toBe('stopped');
    expect(getLogsStatus()).toBe('stopped');
    for (const cleanup of cleanups) cleanup();
  });
});
