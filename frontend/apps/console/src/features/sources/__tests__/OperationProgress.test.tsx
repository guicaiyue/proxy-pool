import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { operationQueryKey } from '../../../shared/operations';
import { server } from '../../../shared/test-utils/server';
import type { Operation } from '../api';
import { OperationProgress } from '../OperationProgress';
import { makeOperation } from '../test-fixtures';

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((next) => {
    resolve = next;
  });
  return { promise, resolve };
}

async function sleep(ms: number): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, ms));
  });
}

const activeClients: QueryClient[] = [];

function makeClient(): QueryClient {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  activeClients.push(client);
  return client;
}

function renderProgress(
  client: QueryClient,
  props: {
    operationId: string;
    label: string;
    onTerminal?: (operation: Operation) => void;
  },
) {
  return render(
    <QueryClientProvider client={client}>
      <OperationProgress {...props} />
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
});

describe('OperationProgress', () => {
  it('reports an already-terminal 202 seed once without waiting for the GET', async () => {
    const id = 'op-seeded';
    const seeded = makeOperation({ id, state: 'succeeded', result: { applied: 3 } });
    const gate = deferred();
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        gets += 1;
        await gate.promise;
        return response(200).json(seeded);
      }),
    );
    const onTerminal = vi.fn();
    const client = makeClient();
    client.setQueryData(operationQueryKey(id), seeded);

    const view = renderProgress(client, { operationId: id, label: '刷新', onTerminal });

    // The terminal seed from the 202 response is delivered before the GET
    // response arrives, and the badge already reflects it.
    await waitFor(() => expect(onTerminal).toHaveBeenCalledTimes(1));
    expect(onTerminal.mock.calls[0]?.[0]).toEqual(seeded);
    expect(screen.getByText('成功')).toBeInTheDocument();

    await act(async () => {
      gate.resolve();
    });
    await waitFor(() => expect(gets).toBe(1));

    // The GET re-read the same terminal task; polling stopped and the
    // callback was not delivered a second time.
    await sleep(1100);
    expect(onTerminal).toHaveBeenCalledTimes(1);
    expect(gets).toBe(1);
    view.unmount();
  });

  it('reports once when a later GET changes the terminal error detail', async () => {
    const id = 'op-repeat';
    const queryKey = operationQueryKey(id);
    let detail = 'source timeout';
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          makeOperation({ id, state: 'failed', error: { code: 'internal', detail } }),
        );
      }),
    );
    const onTerminal = vi.fn();
    const client = makeClient();
    client.setQueryData(queryKey, makeOperation({ id, state: 'running', finished_at: null }));

    renderProgress(client, { operationId: id, label: '刷新', onTerminal });

    await waitFor(() => expect(onTerminal).toHaveBeenCalledTimes(1));
    expect(onTerminal.mock.calls[0]?.[0]).toMatchObject({
      id,
      state: 'failed',
      error: { code: 'internal', detail: 'source timeout' },
    });
    expect(gets).toBe(1);

    // A second read (reconnect replay / poll) carries a different detail.
    detail = 'source still unavailable';
    await act(async () => {
      await client.invalidateQueries({ queryKey, exact: true });
    });
    await screen.findByText(/source still unavailable/);

    expect(gets).toBe(2);
    expect(client.getQueryData(queryKey)).toMatchObject({
      state: 'failed',
      error: { code: 'internal', detail: 'source still unavailable' },
    });
    // The component followed the new detail but did not report the task again.
    expect(onTerminal).toHaveBeenCalledTimes(1);
  });

  it('delivers the complete failed detail once after the first GET finishes', async () => {
    const id = 'op-first';
    const gate = deferred();
    let gets = 0;
    const failed = makeOperation({
      id,
      state: 'failed',
      error: { code: 'source_timeout', detail: 'source timeout' },
    });
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        gets += 1;
        await gate.promise;
        return response(200).json(failed);
      }),
    );
    const onTerminal = vi.fn();
    const client = makeClient();

    renderProgress(client, { operationId: id, label: '刷新', onTerminal });

    expect(await screen.findByText('读取操作状态…')).toBeInTheDocument();
    await waitFor(() => expect(gets).toBe(1));
    expect(onTerminal).not.toHaveBeenCalled();

    await act(async () => {
      gate.resolve();
    });
    await waitFor(() => expect(onTerminal).toHaveBeenCalledTimes(1));
    const reported = onTerminal.mock.calls[0]?.[0] as Operation;
    expect(reported.error).toEqual({ code: 'source_timeout', detail: 'source timeout' });
    expect(screen.getByText('source_timeout：source timeout')).toBeInTheDocument();

    // A reconnect replay re-reads the same terminal detail without reporting it
    // a second time.
    await act(async () => {
      await client.invalidateQueries({ queryKey: operationQueryKey(id), exact: true });
    });
    await waitFor(() => expect(gets).toBe(2));
    await sleep(50);
    expect(onTerminal).toHaveBeenCalledTimes(1);
  });

  it('delivers a canceled operation once with its terminal state', async () => {
    const id = 'op-canceled';
    const canceled = makeOperation({ id, state: 'canceled' });
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(canceled);
      }),
    );
    const onTerminal = vi.fn();
    const client = makeClient();

    renderProgress(client, { operationId: id, label: '刷新', onTerminal });

    await waitFor(() => expect(onTerminal).toHaveBeenCalledTimes(1));
    const reported = onTerminal.mock.calls[0]?.[0] as Operation;
    expect(reported.state).toBe('canceled');
    expect(screen.getByText('已取消')).toBeInTheDocument();
    expect(gets).toBe(1);

    // A later detail read of the same terminal operation is not reported again.
    await act(async () => {
      await client.invalidateQueries({ queryKey: operationQueryKey(id), exact: true });
    });
    await waitFor(() => expect(gets).toBe(2));
    await sleep(50);
    expect(onTerminal).toHaveBeenCalledTimes(1);
    expect(screen.getByText('已取消')).toBeInTheDocument();
  });
});
