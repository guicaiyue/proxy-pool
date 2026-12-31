import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import type { EngineStatus, StatusResponse } from './api';
import { ApiPage } from './ApiPage';

vi.mock('../../shared/api/client', async () => {
  const { createApiClient } = await import('@proxy-pool/api-client');
  const { authStore } = await import('../../shared/auth/auth-store');
  const baseUrl = 'http://localhost';
  return {
    API_BASE_URL: baseUrl,
    apiClient: createApiClient({
      baseUrl,
      getToken: () => authStore.getToken(),
      onUnauthorized: () => authStore.handleUnauthorized(),
      fetch: (request: Request) => globalThis.fetch(request),
    }),
  };
});

const statusFixture: StatusResponse = {
  ok: true,
  version: 'v1.2.3',
  commit: 'abc1234',
  go_version: 'go1.27.4',
  uptime_s: 3600,
  engine: {
    hash: 'engine-hash-1',
    state: 'ready',
    generation: 3,
    outbounds: 12,
    since: '2026-12-18T09:00:00Z',
  },
  counts: { nodes: 12, entries: 2, node_access_landings: 1, sources: 1, zones: 3 },
  health: { total: 12, healthy: 10, degraded: 1, down: 1, unknown: 0, stale: 0 },
};

const engineFixture: EngineStatus = {
  hash: 'engine-hash-1',
  state: 'ready',
  generation: 3,
  outbounds: 12,
  since: '2026-12-18T09:00:00Z',
};

function renderWithClient(ui: ReactNode) {
  const client = new QueryClient({
    defaultOptions: {
      queries: { retry: false, staleTime: 5000 },
      mutations: { retry: false },
    },
  });
  return render(<QueryClientProvider client={client}>{ui}</QueryClientProvider>);
}

describe('ApiPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('展示服务地址、会话、版本和带 token 占位符的示例', async () => {
    server.use(
      mockHttp.get('/api/v1/auth/session', ({ response }) =>
        response(200).json({ authenticated: true, kind: 'bootstrap' }),
      ),
      mockHttp.get('/api/v1/status', ({ response }) => response(200).json(statusFixture)),
      mockHttp.get('/api/v1/engine', ({ response }) => response(200).json(engineFixture)),
    );

    renderWithClient(<ApiPage />);

    expect(await screen.findByText('已认证')).toBeInTheDocument();
    expect(screen.getByText('bootstrap')).toBeInTheDocument();
    expect(await screen.findByText('v1.2.3')).toBeInTheDocument();
    expect(screen.getByText('ready')).toBeInTheDocument();
    expect(screen.getByText(/outbounds 12/)).toBeInTheDocument();
    expect(screen.getByTestId('service-url')).toHaveTextContent('http://localhost');

    expect(screen.getByTestId('curl-sources')).toHaveTextContent('$POOL_ADMIN_TOKEN');
    expect(screen.getByTestId('curl-sources')).toHaveTextContent('/api/v1/sources');
    expect(screen.getByTestId('curl-nodes')).toHaveTextContent('/api/v1/nodes?limit=50');
    expect(screen.getByTestId('curl-entries')).toHaveTextContent('/api/v1/entries');
    expect(screen.getByTestId('python-example')).toHaveTextContent('POOL_ADMIN_TOKEN');
    expect(screen.getByTestId('python-example')).toHaveTextContent('/api/v1/sources');
    expect(screen.getByTestId('python-example')).toHaveTextContent('/api/v1/nodes');

    // The real bearer token must never be rendered on the page.
    expect(screen.queryByText(/test-token/)).not.toBeInTheDocument();
  });

  it('会话与状态读取失败时显示错误但仍展示接入示例', async () => {
    server.use(
      mockHttp.get('/api/v1/auth/session', ({ response }) =>
        response(401).json({
          type: 'about:blank',
          title: 'unauthenticated',
          status: 401,
          code: 'unauthenticated',
          detail: 'token rejected',
          instance: '/api/v1/auth/session',
          trace_id: 'test-trace-0003',
        }),
      ),
      mockHttp.get('/api/v1/status', ({ response }) =>
        response(500).json({
          type: 'about:blank',
          title: 'internal',
          status: 500,
          code: 'internal',
          detail: 'status unavailable',
          instance: '/api/v1/status',
          trace_id: 'test-trace-0004',
        }),
      ),
      mockHttp.get('/api/v1/engine', ({ response }) =>
        response(500).json({
          type: 'about:blank',
          title: 'internal',
          status: 500,
          code: 'internal',
          detail: 'engine unavailable',
          instance: '/api/v1/engine',
          trace_id: 'test-trace-0005',
        }),
      ),
    );

    renderWithClient(<ApiPage />);

    expect(await screen.findByText('读取会话失败：token rejected')).toBeInTheDocument();
    expect(await screen.findByText('读取失败：status unavailable')).toBeInTheDocument();
    expect(await screen.findByText('读取失败：engine unavailable')).toBeInTheDocument();
    expect(screen.getByTestId('curl-sources')).toHaveTextContent('$POOL_ADMIN_TOKEN');
    expect(screen.getByTestId('python-example')).toHaveTextContent('POOL_ADMIN_TOKEN');
  });
});
