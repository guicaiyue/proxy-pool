import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import type { ReactElement } from 'react';
import type { components } from '@proxy-pool/api-client';
import { mockHttp, problemFixture } from '@proxy-pool/api-client/mocks';
import { afterEach, describe, expect, it } from 'vitest';
import {
  isTerminalOperationState,
  operationQueryKey,
  operationQueryOptions,
} from '../operations';
import { server } from '../test-utils/server';

type Operation = components['schemas']['Operation'];
type OperationState = Operation['state'];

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

function renderWithClient(client: QueryClient, ui: ReactElement) {
  return render(<QueryClientProvider client={client}>{ui}</QueryClientProvider>);
}

/**
 * A plain observer of the shared operation detail query. The shared layer owns
 * the query rule (key, cache sharing, polling); a terminal callback state
 * machine belongs to the feature components and is covered by the real
 * `features/sources/__tests__/OperationProgress.test.tsx`, while the real SSE
 * consumer lives in `features/nodes/__tests__/operationRealtime.test.tsx`.
 */
function StateProbe({ id }: { id: string }) {
  const query = useQuery(operationQueryOptions(id));
  return <span data-testid={`state-${id}`}>{query.data?.state ?? 'none'}</span>;
}

/** An observer whose operation id is not known yet (e.g. before a POST). */
function NullIdProbe() {
  const query = useQuery(operationQueryOptions(null));
  return <span data-testid="state-null">{query.data?.state ?? 'none'}</span>;
}

/**
 * The event writer's post-fix contract: an operation.updated event only
 * invalidates the exact shared detail key and never writes its partial state
 * into the cache.
 */
function invalidateOperationDetail(client: QueryClient, id: string) {
  // Not awaited: a held-open detail GET would keep the invalidation promise
  // pending, exactly as the SSE writer must not block on the network.
  act(() => {
    void client.invalidateQueries({ queryKey: operationQueryKey(id), exact: true });
  });
}

afterEach(() => {
  cleanup();
  for (const client of activeClients.splice(0)) client.clear();
});

describe('shared operation query rule', () => {
  it('keeps the sources detail key as the single cache key', () => {
    expect(operationQueryKey('op-1')).toEqual(['operations', 'detail', 'op-1']);
    expect(operationQueryKey('op-2')).not.toEqual(operationQueryKey('op-1'));
    expect(operationQueryOptions('op-1').queryKey).toEqual(operationQueryKey('op-1'));
  });

  it.each([
    ['succeeded', true],
    ['failed', true],
    ['canceled', true],
    ['queued', false],
    ['running', false],
  ] as const)('isTerminalOperationState(%s) === %s', (state, expected) => {
    expect(isTerminalOperationState(state)).toBe(expected);
  });

  it('treats a missing or unknown state as still running', () => {
    expect(isTerminalOperationState(undefined)).toBe(false);
    expect(isTerminalOperationState(null)).toBe(false);
    expect(isTerminalOperationState('mystery')).toBe(false);
  });

  it.each([null, undefined, ''])('disables the query without an id (%s)', (id) => {
    const options = operationQueryOptions(id);
    expect(options.enabled).toBe(false);
    expect(options.queryKey).toEqual(['operations', 'detail', '']);
  });

  it('enables the query once an id is known', () => {
    expect(operationQueryOptions('op-1').enabled).toBe(true);
  });

  function refetchIntervalFor(state?: OperationState): number | false | undefined {
    const options = operationQueryOptions('op-1');
    const interval = options.refetchInterval;
    if (typeof interval !== 'function') return undefined;
    const query = {
      state: { data: state ? makeOperation({ id: 'op-1', state }) : undefined },
    };
    return interval(query as never) as number | false | undefined;
  }

  it.each([
    ['queued', 1000],
    ['running', 1000],
    ['succeeded', false],
    ['failed', false],
    ['canceled', false],
  ] as const)('polls every second while %s, stops when terminal', (state, expected) => {
    expect(refetchIntervalFor(state)).toBe(expected);
  });

  it('polls before the first detail arrives', () => {
    expect(refetchIntervalFor(undefined)).toBe(1000);
  });

  it('queued/running keeps polling over HTTP and stops once succeeded', async () => {
    const id = 'op-poll';
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        const state: OperationState = gets === 1 ? 'queued' : gets === 2 ? 'running' : 'succeeded';
        return response(200).json(makeOperation({ id, state }));
      }),
    );

    renderWithClient(makeClient(), <StateProbe id={id} />);

    await waitFor(() => expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('queued'));
    await waitFor(() => expect(gets).toBe(2), { timeout: 2500 });
    expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('running');
    await waitFor(() => expect(gets).toBe(3), { timeout: 2500 });
    expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('succeeded');

    await sleep(1200);
    expect(gets).toBe(3);
  });

  it('issues no request while the operation id is unknown', async () => {
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(makeOperation({ id: 'op-1', state: 'succeeded' }));
      }),
    );

    renderWithClient(makeClient(), <NullIdProbe />);

    await sleep(100);
    expect(screen.getByTestId('state-null')).toHaveTextContent('none');
    expect(gets).toBe(0);
  });
});

describe('shared operation cache and polling', () => {
  it('shares one request and one cache entry between observers of the same id', async () => {
    const id = 'op-shared';
    const gate = deferred();
    let gets = 0;
    let inFlight = 0;
    let maxInFlight = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        gets += 1;
        inFlight += 1;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await gate.promise;
        inFlight -= 1;
        return response(200).json(
          makeOperation({ id, state: 'succeeded', result: { ok: true } }),
        );
      }),
    );
    const client = makeClient();

    renderWithClient(
      client,
      <>
        <StateProbe id={id} />
        <StateProbe id={id} />
      </>,
    );

    await waitFor(() => expect(gets).toBe(1));
    expect(maxInFlight).toBe(1);
    expect(screen.getAllByTestId(`state-${id}`)).toHaveLength(2);
    expect(screen.getAllByText('none')).toHaveLength(2);
    expect(client.getQueryData(operationQueryKey(id))).toBeUndefined();

    await act(async () => {
      gate.resolve();
    });

    await waitFor(() => expect(screen.getAllByText('succeeded')).toHaveLength(2));
    // One shared cache entry and one request for both observers.
    expect(client.getQueryData(operationQueryKey(id))).toMatchObject({
      id,
      state: 'succeeded',
      result: { ok: true },
    });
    expect(gets).toBe(1);

    // Terminal data stops polling for every observer.
    await sleep(1200);
    expect(gets).toBe(1);
  });

  it('keeps different operation ids isolated', async () => {
    const gateA = deferred();
    const gets = { a: 0, b: 0 };
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ params, response }) => {
        if (params.id === 'op-a') {
          gets.a += 1;
          await gateA.promise;
          return response(200).json(makeOperation({ id: 'op-a', state: 'succeeded' }));
        }
        if (params.id === 'op-b') {
          gets.b += 1;
          return response(200).json(makeOperation({ id: 'op-b', state: 'canceled' }));
        }
        return response(404).json(notFoundProblem);
      }),
    );
    const client = makeClient();

    renderWithClient(
      client,
      <>
        <StateProbe id="op-a" />
        <StateProbe id="op-b" />
      </>,
    );

    await waitFor(() => expect(screen.getByTestId('state-op-b')).toHaveTextContent('canceled'));
    expect(screen.getByTestId('state-op-a')).toHaveTextContent('none');
    expect(gets).toEqual({ a: 1, b: 1 });
    expect(client.getQueryData(operationQueryKey('op-a'))).toBeUndefined();
    expect(client.getQueryData(operationQueryKey('op-b'))).toMatchObject({
      id: 'op-b',
      state: 'canceled',
    });

    // An event for one id only re-reads that id's key.
    invalidateOperationDetail(client, 'op-b');
    await waitFor(() => expect(gets.b).toBe(2));
    expect(gets.a).toBe(1);

    await act(async () => {
      gateA.resolve();
    });
    await waitFor(() => expect(screen.getByTestId('state-op-a')).toHaveTextContent('succeeded'));
    expect(gets).toEqual({ a: 1, b: 2 });
  });

  it('waits for the first GET before exposing any detail', async () => {
    const id = 'op-first';
    const gate = deferred();
    let gets = 0;
    const failed = makeOperation({
      id,
      state: 'failed',
      error: { code: 'probe_timeout', detail: 'source timeout' },
    });
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        gets += 1;
        await gate.promise;
        return response(200).json(failed);
      }),
    );
    const client = makeClient();

    renderWithClient(client, <StateProbe id={id} />);

    await waitFor(() => expect(gets).toBe(1));
    expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('none');
    expect(client.getQueryData(operationQueryKey(id))).toBeUndefined();

    await act(async () => {
      gate.resolve();
    });

    await waitFor(() => expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('failed'));
    expect(client.getQueryData(operationQueryKey(id))).toEqual(failed);
  });

  it('recovers through polling while the stream is down and re-reads on reconnect', async () => {
    const id = 'op-reconnect';
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(
          makeOperation({
            id,
            state: gets === 1 ? 'running' : 'succeeded',
            ...(gets === 1 ? {} : { result: { ok: true } }),
          }),
        );
      }),
    );
    const client = makeClient();

    renderWithClient(client, <StateProbe id={id} />);

    await waitFor(() => expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('running'));

    // No SSE events at all: the shared query still polls to completion.
    await waitFor(() => expect(gets).toBe(2), { timeout: 2500 });
    await waitFor(() => expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('succeeded'));

    // Terminal data stops polling.
    await sleep(1200);
    expect(gets).toBe(2);

    // Reconnect replays a terminal event: the exact key is re-read once and
    // the query stays terminal instead of restarting the poll.
    invalidateOperationDetail(client, id);
    await waitFor(() => expect(gets).toBe(3));
    await waitFor(() => expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('succeeded'));
    await sleep(1200);
    expect(gets).toBe(3);
  });

  it('prefills a terminal detail from a POST response before the GET answers', async () => {
    const id = 'op-seeded';
    const gate = deferred();
    let gets = 0;
    const seeded = makeOperation({
      id,
      state: 'failed',
      error: { code: 'probe_timeout', detail: 'source timeout' },
    });
    server.use(
      mockHttp.get('/api/v1/operations/{id}', async ({ response }) => {
        gets += 1;
        await gate.promise;
        return response(200).json(seeded);
      }),
    );
    const client = makeClient();
    client.setQueryData(operationQueryKey(id), seeded);

    renderWithClient(client, <StateProbe id={id} />);

    // The prefilled operation is visible before any GET answers.
    expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('failed');
    expect(client.getQueryData(operationQueryKey(id))).toEqual(seeded);

    await waitFor(() => expect(gets).toBe(1));
    await act(async () => {
      gate.resolve();
    });
    await sleep(50);
    expect(gets).toBe(1);
    expect(screen.getByTestId(`state-${id}`)).toHaveTextContent('failed');
  });

  it('does not fetch a detail nobody observes when an operation event arrives', async () => {
    let gets = 0;
    server.use(
      mockHttp.get('/api/v1/operations/{id}', ({ response }) => {
        gets += 1;
        return response(200).json(makeOperation({ id: 'op-idle', state: 'succeeded' }));
      }),
    );
    const client = makeClient();

    renderWithClient(client, <div />);

    // No cache entry and no observer.
    invalidateOperationDetail(client, 'op-idle');
    // Cached but unobserved: still no request.
    client.setQueryData(
      operationQueryKey('op-idle'),
      makeOperation({ id: 'op-idle', state: 'running' }),
    );
    invalidateOperationDetail(client, 'op-idle');
    await sleep(150);

    expect(gets).toBe(0);
  });
});
