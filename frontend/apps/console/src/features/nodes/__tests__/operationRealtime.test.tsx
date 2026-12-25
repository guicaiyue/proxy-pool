import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import type { components } from '@proxy-pool/api-client';
import { mockHttp, problemFixture } from '@proxy-pool/api-client/mocks';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { operationQueryKey } from '../../../shared/operations';
import { streamManager, type SseEvent } from '../../../shared/realtime';
import { server } from '../../../shared/test-utils/server';
import { ProbeOperationsPanel } from '../components/ProbeOperationsPanel';
import { useNodeRealtime } from '../realtime';

type Operation = components['schemas']['Operation'];

const CHECKED = '2026-12-24T05:00:00.000Z';

const notFoundProblem: components['schemas']['Problem'] = {
  ...problemFixture,
  status: 404,
  title: 'Not Found',
  code: 'not_found',
  detail: 'resource not found',
  trace_id: 'mock-trace-404',
};

function makeOperation(overrides: Partial<Operation> & Pick<Operation, 'id'>): Operation {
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

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((next) => {
    resolve = next;
  });
  return { promise, resolve };
}

function NodeRealtimeHarness() {
  useNodeRealtime();
  return null;
}

function captureStreamEvents() {
  let listener: ((event: SseEvent) => void) | undefined;
  vi.spyOn(streamManager, 'addEventListener').mockImplementation((fn) => {
    listener = fn;
    return () => {
      if (listener === fn) listener = undefined;
    };
  });
  return (event: SseEvent) => {
    const fn = listener;
    if (!fn) throw new Error('nodes realtime did not subscribe to SSE');
    act(() => {
      fn(event);
    });
  };
}

function operationEvent(id: string, state: Operation['state']): SseEvent {
  return {
    event: 'operation.updated',
    data: JSON.stringify({
      seq: 1,
      type: 'operation.updated',
      at: CHECKED,
      data: { id, state },
    }),
  };
}

const activeClients: QueryClient[] = [];

function makeClient(): QueryClient {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  activeClients.push(client);
  return client;
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
});

describe('nodes operation.updated events', () => {
  it('invalidates the shared detail key instead of writing the partial state into the cache', async () => {
    const id = 'op-panel';
    const gate = deferred();
    let gets = 0;
    let statusReads = 0;
    const running = makeOperation({ id, state: 'running' });
    const failed = makeOperation({
      id,
      state: 'failed',
      error: { code: 'probe_timeout', detail: 'source timeout' },
    });
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ params, response }) => {
        if (params.id !== id) return response(404).json(notFoundProblem);
        gets += 1;
        // The first read reports progress; the read triggered by the event is
        // the full detail and is held open.
        if (gets === 1) return response(200).json(running);
        await gate.promise;
        return response(200).json(failed);
      }),
      mockHttp.get('/api/v1/node-status', ({ response }) => {
        statusReads += 1;
        return response(200).json({ revision: 'rev-1', items: [] });
      }),
    );
    const send = captureStreamEvents();
    const onTerminal = vi.fn();
    const client = makeClient();

    render(
      <QueryClientProvider client={client}>
        <NodeRealtimeHarness />
        <ProbeOperationsPanel
          operations={[running]}
          onTerminal={onTerminal}
          onDismiss={() => {}}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(gets).toBe(1));
    expect(await screen.findByText(/节点测速 · 进行中/)).toBeInTheDocument();
    expect(onTerminal).not.toHaveBeenCalled();

    // The event carries only `{id, state}`: it must invalidate, not merge.
    send(operationEvent(id, 'failed'));
    await waitFor(() => expect(gets).toBe(2));

    expect(screen.getByText(/节点测速 · 进行中/)).toBeInTheDocument();
    expect(screen.queryByText(/source timeout/)).toBeNull();
    expect(onTerminal).not.toHaveBeenCalled();
    expect(client.getQueryData<Operation>(operationQueryKey(id))?.state).toBe('running');

    await act(async () => {
      gate.resolve();
    });

    await waitFor(() => expect(onTerminal).toHaveBeenCalledTimes(1));
    expect(screen.getByText(/节点测速 · 失败/)).toBeInTheDocument();
    expect(screen.getByText('source timeout')).toBeInTheDocument();
    expect(client.getQueryData<Operation>(operationQueryKey(id))).toMatchObject({
      id,
      state: 'failed',
      error: { code: 'probe_timeout', detail: 'source timeout' },
    });
    // No observer of /node-status: the terminal event's business refresh must
    // not turn into a request nobody is watching.
    expect(gets).toBe(2);
    expect(statusReads).toBe(0);
  });

  it('leaves other operation ids alone', async () => {
    const ids = ['op-a', 'op-b'];
    const gets: Record<string, number> = { 'op-a': 0, 'op-b': 0 };
    const operation = (id: string, state: Operation['state']) =>
      makeOperation({ id, state, ...(state === 'failed' ? { error: { code: 'x', detail: 'y' } } : {}) });
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ params, response }) => {
        if (!ids.includes(params.id)) return response(404).json(notFoundProblem);
        gets[params.id] += 1;
        return response(200).json(
          operation(params.id, params.id === 'op-a' ? 'running' : 'succeeded'),
        );
      }),
    );
    const send = captureStreamEvents();
    const client = makeClient();

    render(
      <QueryClientProvider client={client}>
        <NodeRealtimeHarness />
        <ProbeOperationsPanel
          operations={[operation('op-a', 'running'), operation('op-b', 'running')]}
          onTerminal={() => {}}
          onDismiss={() => {}}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(gets['op-a']).toBe(1));
    await waitFor(() => expect(gets['op-b']).toBe(1));

    // An event for op-b refetches only op-b's detail key.
    send(operationEvent('op-b', 'succeeded'));
    await waitFor(() => expect(gets['op-b']).toBe(2));
    expect(gets['op-a']).toBe(1);
  });
});
