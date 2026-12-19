import { describe, expect, it, vi } from 'vitest';
import { StreamConnection, type ConnectionStatus } from './stream-connection';
import type { SseEvent } from './sse-parser';

function openStream() {
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const stream = new ReadableStream<Uint8Array>({
    start(c) {
      controller = c;
    },
  });
  const encoder = new TextEncoder();
  return {
    response() {
      return new Response(stream, {
        status: 200,
        headers: { 'Content-Type': 'text/event-stream' },
      });
    },
    send(text: string) {
      controller.enqueue(encoder.encode(text));
    },
    close() {
      controller.close();
    },
  };
}

type FetchFn = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

describe('StreamConnection', () => {
  it('sends Bearer + Last-Event-ID headers never a token in the URL, parses events and stops cleanly', async () => {
    const stream = openStream();
    const fetchImpl = vi.fn<FetchFn>(async () => stream.response());
    const events: SseEvent[] = [];
    const statuses: ConnectionStatus[] = [];
    const connection = new StreamConnection({
      url: '/api/v1/stream?channels=events,operations',
      getToken: () => 'secret-token',
      fetchImpl,
      onEvent: (event) => events.push(event),
      onStatus: (status) => statuses.push(status),
    });

    connection.start();
    await vi.waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(1));
    const [url, init] = fetchImpl.mock.calls[0]!;
    expect(String(url)).toBe('/api/v1/stream?channels=events,operations');
    expect(String(url)).not.toContain('secret-token');
    const headers = init?.headers as Headers;
    expect(headers.get('Authorization')).toBe('Bearer secret-token');
    expect(headers.get('Accept')).toBe('text/event-stream');
    expect(headers.get('Last-Event-ID')).toBeNull();

    stream.send(
      ': ping\n\nevent: engine.rebuilt\nid: 7\ndata: {"hash":"abc"}\n\nevent: stream.gap\ndata: {}\n\n',
    );
    await vi.waitFor(() => expect(events).toHaveLength(2));
    expect(events[0]).toEqual({ id: '7', event: 'engine.rebuilt', data: '{"hash":"abc"}' });
    expect(events[1]).toEqual({ id: '7', event: 'stream.gap', data: '{}' });
    expect(connection.getLastEventId()).toBe('7');

    expect(statuses).toContain('open');
    connection.stop();
    expect(connection.getStatus()).toBe('stopped');
  });

  it('reconnects after EOF with backoff and Last-Event-ID replay header', async () => {
    const second = openStream();
    const fetchImpl = vi
      .fn<FetchFn>()
      .mockResolvedValueOnce(
        new Response('id: 5\nevent: x\ndata: first\n\n', {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        }),
      )
      .mockImplementation(async () => second.response());
    const sleep = vi.fn<(ms: number, signal: AbortSignal) => Promise<void>>(async () => {});
    const events: SseEvent[] = [];
    const statuses: ConnectionStatus[] = [];
    const connection = new StreamConnection({
      url: '/api/v1/stream?channels=events,operations',
      getToken: () => 'tok',
      fetchImpl,
      sleep,
      random: () => 0.5,
      backoff: { baseMs: 100, maxMs: 1000, factor: 2, jitter: 0.2 },
      onEvent: (event) => events.push(event),
      onStatus: (status) => statuses.push(status),
    });

    connection.start();
    await vi.waitFor(() => expect(fetchImpl).toHaveBeenCalledTimes(2));
    expect(sleep).toHaveBeenCalledTimes(1);
    expect(sleep.mock.calls[0]?.[0]).toBe(100);
    const secondHeaders = fetchImpl.mock.calls[1]?.[1]?.headers as Headers;
    expect(secondHeaders.get('Last-Event-ID')).toBe('5');
    expect(events[0]).toEqual({ id: '5', event: 'x', data: 'first' });
    expect(statuses).toEqual(['connecting', 'open', 'reconnecting', 'connecting', 'open']);

    connection.stop();
  });

  it('grows backoff exponentially up to the cap with jitter', async () => {
    let closed = 0;
    const fetchImpl = vi.fn<FetchFn>(async () => {
      closed += 1;
      return new Response('', { status: 200, headers: { 'Content-Type': 'text/event-stream' } });
    });
    const delays: number[] = [];
    const sleep = vi.fn(async (ms: number) => {
      delays.push(ms);
      if (delays.length >= 4) connection.stop();
    });
    const connection = new StreamConnection({
      url: '/stream',
      getToken: () => 'tok',
      fetchImpl,
      sleep,
      random: () => 0.5,
      backoff: { baseMs: 1000, maxMs: 3000, factor: 2, jitter: 0.2 },
      onEvent: () => {},
    });

    connection.start();
    await vi.waitFor(() => expect(delays).toHaveLength(4));
    expect(delays).toEqual([1000, 2000, 3000, 3000]);
    expect(closed).toBe(4);
  });

  it('calls onUnauthorized once on 401 and does not retry', async () => {
    const fetchImpl = vi.fn<FetchFn>(
      async () =>
        new Response(JSON.stringify({ title: 'Unauthenticated', status: 401 }), {
          status: 401,
          headers: { 'Content-Type': 'application/problem+json' },
        }),
    );
    const onUnauthorized = vi.fn();
    const sleep = vi.fn(async () => {});
    const connection = new StreamConnection({
      url: '/stream',
      getToken: () => 'bad',
      fetchImpl,
      sleep,
      onUnauthorized,
      onEvent: () => {},
    });

    connection.start();
    await vi.waitFor(() => expect(onUnauthorized).toHaveBeenCalledTimes(1));
    expect(connection.getStatus()).toBe('stopped');
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(fetchImpl).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('stops without fetching when no token is available', async () => {
    const fetchImpl = vi.fn<FetchFn>();
    const connection = new StreamConnection({
      url: '/stream',
      getToken: () => null,
      fetchImpl,
      onEvent: () => {},
    });
    connection.start();
    await vi.waitFor(() => expect(connection.getStatus()).toBe('stopped'));
    expect(fetchImpl).not.toHaveBeenCalled();
  });
});
