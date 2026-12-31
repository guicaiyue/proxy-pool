import './test-env';
import type { components } from '@proxy-pool/api-client';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';

type Diagnostics = components['schemas']['Diagnostics'];
type EngineStatus = components['schemas']['EngineStatus'];
type Operation = components['schemas']['Operation'];
type Problem = components['schemas']['Problem'];
type StatusResponse = components['schemas']['StatusResponse'];

const engineFixture: EngineStatus = {
  hash: 'engine-hash-xyz',
  state: 'draining',
  generation: 9,
  outbounds: 5,
  since: '2026-12-18T05:10:00Z',
  last_error: 'drain timeout; force-closed 2 connections',
};

const countsFixture: components['schemas']['CatalogCounts'] = {
  nodes: 10,
  entries: 2,
  node_access_landings: 1,
  sources: 3,
  zones: 4,
};

const healthFixture: components['schemas']['HealthCounts'] = {
  total: 10,
  healthy: 8,
  degraded: 1,
  down: 1,
  unknown: 0,
  stale: 0,
};

const statusFixture: StatusResponse = {
  ok: true,
  version: '1.2.3',
  commit: 'deadbeef',
  go_version: 'go1.27.4',
  uptime_s: 90061,
  engine: engineFixture,
  counts: countsFixture,
  health: healthFixture,
};

const diagnosticsFixture: Diagnostics = {
  generated_at: '2026-12-18T05:20:00Z',
  version: '1.9.0-diag',
  engine: engineFixture,
  counts: countsFixture,
  listeners: [
    { entry_id: 1, state: 'running', error: '' },
    {
      entry_id: 2,
      state: 'error',
      error: 'listen tcp 127.0.0.1:1081: bind: address already in use',
    },
  ],
  health: healthFixture,
};

const runningOperation: Operation = {
  id: 'op-rec-1',
  kind: 'engine.reconcile',
  state: 'running',
  progress: { done: 0, total: 2 },
  result: null,
  error: null,
  created_at: '2026-12-18T05:21:00Z',
  started_at: '2026-12-18T05:21:01Z',
  finished_at: null,
};

const succeededOperation: Operation = {
  ...runningOperation,
  state: 'succeeded',
  progress: { done: 2, total: 2 },
  result: { hash: 'new-engine-hash', state: 'ready' },
  finished_at: '2026-12-18T05:21:02Z',
};

const failedOperation: Operation = {
  ...runningOperation,
  state: 'failed',
  progress: { done: 1, total: 2 },
  error: { code: 'operation_failed', detail: 'sing-box build failed' },
  finished_at: '2026-12-18T05:21:02Z',
};

const buildFailedProblem: Problem = {
  type: 'https://proxy-pool.local/problems/engine_build_failed',
  title: 'Engine build failed',
  status: 500,
  code: 'engine_build_failed',
  detail: 'sing-box build failed',
  instance: '/api/v1/engine/reconcile',
  trace_id: 'trace-rec-1',
};

function installHappyHandlers(onDiagnostics?: () => void): void {
  server.use(
    mockHttp.get('/api/v1/diagnostics', ({ response }) => {
      onDiagnostics?.();
      return response(200).json(diagnosticsFixture);
    }),
    mockHttp.get('/api/v1/status', ({ response }) => response(200).json(statusFixture)),
    mockHttp.get('/api/v1/engine', ({ response }) => response(200).json(engineFixture)),
  );
}

async function renderDiagnosticsPage() {
  const { DiagnosticsPage } = await import('./DiagnosticsPage');
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <DiagnosticsPage />
    </QueryClientProvider>,
  );
}

describe('DiagnosticsPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('renders versions, engine state/failure, listener errors, counts and JSON details', async () => {
    const user = userEvent.setup();
    let diagnosticsCalls = 0;
    installHappyHandlers(() => {
      diagnosticsCalls += 1;
    });
    await renderDiagnosticsPage();

    expect(await screen.findByText('1.9.0-diag')).toBeInTheDocument();
    expect(screen.getByText('1.2.3')).toBeInTheDocument();
    expect(screen.getByText('deadbeef')).toBeInTheDocument();
    expect(screen.getByText('go1.27.4')).toBeInTheDocument();
    expect(screen.getAllByText('engine-hash-xyz').length).toBeGreaterThan(0);
    expect(screen.getByText('排空中')).toBeInTheDocument();
    expect(screen.getByText(/draining（排空中）/)).toBeInTheDocument();
    expect(
      screen.getByText('drain timeout; force-closed 2 connections'),
    ).toBeInTheDocument();

    const errorList = screen.getByRole('list', { name: '监听器错误列表' });
    expect(within(errorList).getByText('entry #2')).toBeInTheDocument();
    expect(
      within(errorList).getByText('listen tcp 127.0.0.1:1081: bind: address already in use'),
    ).toBeInTheDocument();

    expect(screen.getByTestId('diagnostics-count-nodes')).toHaveTextContent('10');
    expect(screen.getByTestId('diagnostics-count-node_access_landings')).toHaveTextContent('1');
    expect(screen.getByTestId('diagnostics-count-sources')).toHaveTextContent('3');
    expect(screen.getByText(/总 10 · healthy 8/)).toBeInTheDocument();

    // Raw JSON is collapsed until requested, then shows copyable views.
    expect(screen.queryByTestId('raw-json-diagnostics')).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '展开 JSON' }));
    const raw = screen.getByTestId('raw-json-diagnostics');
    expect(raw).toHaveTextContent('1.9.0-diag');
    expect(raw).toHaveTextContent('listen tcp 127.0.0.1:1081');
    expect(within(raw).getByLabelText('diagnostics JSON')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '收起 JSON' }));
    expect(screen.queryByTestId('raw-json-diagnostics')).not.toBeInTheDocument();

    const before = diagnosticsCalls;
    await user.click(screen.getByRole('button', { name: '刷新' }));
    await waitFor(() => expect(diagnosticsCalls).toBeGreaterThan(before));

    // Tokens must never be rendered on the diagnostics page.
    expect(document.body).not.toHaveTextContent('test-token');
  });

  it('posts reconcile, shows 202 progress and polls the operation to completion', async () => {
    let postSeen = false;
    let getCalls = 0;
    installHappyHandlers();
    server.use(
      mockHttp.post('/api/v1/engine/reconcile', ({ request, response }) => {
        expect(request.headers.get('Authorization')).toBe('Bearer test-token');
        expect(request.headers.get('Idempotency-Key')).toBeTruthy();
        postSeen = true;
        return response(202).json(runningOperation, {
          headers: { Location: '/api/v1/operations/op-rec-1' },
        });
      }),
      mockHttp.get('/api/v1/operations/{id}', ({ params, response }) => {
        expect(params.id).toBe('op-rec-1');
        getCalls += 1;
        if (getCalls === 1) {
          return response(200).json({
            ...runningOperation,
            progress: { done: 1, total: 2 },
          });
        }
        return response(200).json(succeededOperation);
      }),
    );
    const user = userEvent.setup();
    await renderDiagnosticsPage();

    await user.click(await screen.findByRole('button', { name: /重建引擎（reconcile）/ }));
    expect(postSeen).toBe(true);

    const panel = await screen.findByTestId('diagnostics-operation-panel');
    expect(within(panel).getByText('op-rec-1')).toBeInTheDocument();
    expect(within(panel).getByText('engine.reconcile')).toBeInTheDocument();
    await waitFor(
      () => expect(screen.getByTestId('diagnostics-operation-panel')).toHaveTextContent('进度 1 / 2'),
      { timeout: 2500 },
    );

    await waitFor(
      () => expect(screen.getByTestId('diagnostics-operation-panel')).toHaveTextContent('成功'),
      { timeout: 3500 },
    );
    expect(screen.getByTestId('diagnostics-operation-result')).toHaveTextContent(
      'new-engine-hash',
    );
    expect(getCalls).toBeGreaterThanOrEqual(2);
  });

  it('shows the ApiError code when reconcile is rejected', async () => {
    installHappyHandlers();
    server.use(
      mockHttp.post('/api/v1/engine/reconcile', ({ response }) =>
        response(500).json(buildFailedProblem),
      ),
    );
    const user = userEvent.setup();
    await renderDiagnosticsPage();
    await screen.findByText('1.9.0-diag');

    await user.click(screen.getByRole('button', { name: /重建引擎（reconcile）/ }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Engine build failed');
    expect(alert).toHaveTextContent('sing-box build failed');
    expect(alert).toHaveTextContent('code: engine_build_failed');
    expect(alert).toHaveTextContent('trace-rec-1');
  });

  it('shows operation failure details from the polled Operation', async () => {
    installHappyHandlers();
    server.use(
      mockHttp.post('/api/v1/engine/reconcile', ({ response }) =>
        response(202).json(runningOperation, {
          headers: { Location: '/api/v1/operations/op-rec-1' },
        }),
      ),
      mockHttp.get('/api/v1/operations/{id}', ({ response }) =>
        response(200).json(failedOperation),
      ),
    );
    const user = userEvent.setup();
    await renderDiagnosticsPage();
    await screen.findByText('1.9.0-diag');

    await user.click(screen.getByRole('button', { name: /重建引擎（reconcile）/ }));

    const panel = await screen.findByTestId('diagnostics-operation-panel');
    await waitFor(() => expect(panel).toHaveTextContent('op-rec-1'));
    await waitFor(() => expect(panel).toHaveTextContent('失败'));
    expect(panel).toHaveTextContent('operation_failed：sing-box build failed');
  });
});
