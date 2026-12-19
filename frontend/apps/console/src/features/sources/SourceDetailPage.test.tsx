import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import type { SourceRun } from './api';
import { SourceDetailPage } from './SourceDetailPage';
import {
  makeNodeRef,
  makeOperation,
  makeProblem,
  makeRun,
  makeSource,
} from './test-fixtures';

const routeParams = vi.hoisted(() => ({ id: '7' }));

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

vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    params,
    children,
    ...rest
  }: {
    to: string;
    params?: Record<string, string>;
    children?: ReactNode;
  } & Record<string, unknown>) => {
    let href = to;
    if (params) {
      for (const [key, value] of Object.entries(params)) {
        href = href.replace(`$${key}`, value);
      }
    }
    return (
      <a href={href} {...rest}>
        {children}
      </a>
    );
  },
  useParams: () => routeParams,
}));

function renderWithClient(ui: ReactNode) {
  const client = new QueryClient({
    defaultOptions: {
      queries: { retry: false, staleTime: 5000 },
      mutations: { retry: false },
    },
  });
  return render(<QueryClientProvider client={client}>{ui}</QueryClientProvider>);
}

const addedNodes = Array.from({ length: 25 }, (_, index) => makeNodeRef(index));

const suspectRun = makeRun({
  id: 5,
  source_id: 7,
  state: 'suspect',
  trigger: 'manual',
  sha256: 'deadbeefdeadbeefdeadbeefdeadbeef',
  node_count: 3,
  prev_node_count: 12,
  diff: {
    added: addedNodes,
    removed: [makeNodeRef(99)],
    changed: [{ before: makeNodeRef(1), after: makeNodeRef(2) }],
    unchanged: [],
  },
  skipped: [{ index: 7, name: '坏节点', reason: 'missing server' }],
});

const appliedRun = makeRun({
  id: 4,
  source_id: 7,
  state: 'applied',
  trigger: 'schedule',
  node_count: 12,
  prev_node_count: 12,
});

const detailSource = makeSource({
  id: 7,
  name: '来源七',
  state: { last_run_id: 5, node_count: 12 },
});

function setupDetailHandlers(options: {
  approveHandler: (info: {
    params: { id: string | number; runId: string | number };
    request: Request;
  }) => ReturnType<typeof makeOperation> | 'conflict' | 'ok';
  onRuns?: () => void;
}) {
  server.use(
    mockHttp.get('/api/v1/sources/{id}', ({ params, response }) => {
      expect(String(params.id)).toBe('7');
      return response(200).json(detailSource);
    }),
    mockHttp.get('/api/v1/sources/{id}/runs', ({ params, response }) => {
      expect(String(params.id)).toBe('7');
      options.onRuns?.();
      return response(200).json({ items: [suspectRun, appliedRun], next_cursor: null });
    }),
    mockHttp.get('/api/v1/sources/{id}/runs/{runId}', ({ params, response }) => {
      expect(String(params.id)).toBe('7');
      const run: SourceRun = String(params.runId) === '5' ? suspectRun : appliedRun;
      return response(200).json(run);
    }),
    mockHttp.post('/api/v1/sources/{id}/runs/{runId}/approve', async ({ params, request, response }) => {
      expect(request.headers.get('Authorization')).toBe('Bearer test-token');
      expect(request.headers.get('Idempotency-Key')).toBeTruthy();
      const result = options.approveHandler({ params, request });
      if (result === 'conflict') {
        return response(409).json(
          makeProblem({
            status: 409,
            code: 'conflict',
            detail: 'run is not suspect',
          }),
        );
      }
      if (result === 'ok') {
        return response(202).json(makeOperation({ id: 'op-approve-1', kind: 'source.approve' }));
      }
      return response(202).json(result);
    }),
  );
}

describe('SourceDetailPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('展示来源与刷新历史，查看 suspect 差值并应用运行', async () => {
    const user = userEvent.setup();
    let approveCalls = 0;
    setupDetailHandlers({
      approveHandler: ({ params }) => {
        approveCalls += 1;
        expect(String(params.id)).toBe('7');
        expect(String(params.runId)).toBe('5');
        return 'ok';
      },
    });

    renderWithClient(<SourceDetailPage />);

    expect(await screen.findByRole('heading', { name: '来源七' })).toBeInTheDocument();
    expect(screen.getByText(/来源 #7/)).toBeInTheDocument();
    expect(await screen.findByText('疑似变更待处理')).toBeInTheDocument();
    expect(screen.getAllByText('已应用').length).toBeGreaterThan(0);

    await user.click(screen.getByRole('button', { name: '查看并处理' }));
    expect(await screen.findByTestId('run-detail')).toBeInTheDocument();
    expect(screen.getByText('仅显示前 20 项，共 25 项。')).toBeInTheDocument();
    expect(screen.getByText(/missing server/)).toBeInTheDocument();
    expect(
      screen.getByText('该运行被标记为疑似变更（节点数可能骤降），尚未应用。确认差值无误后可以应用此运行。'),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '应用此运行' }));
    await waitFor(() => expect(approveCalls).toBe(1));
    expect(await screen.findByText('应用运行 #5 已完成。')).toBeInTheDocument();
  });

  it('应用运行返回 409 时显示错误', async () => {
    const user = userEvent.setup();
    setupDetailHandlers({ approveHandler: () => 'conflict' });

    renderWithClient(<SourceDetailPage />);
    expect(await screen.findByRole('heading', { name: '来源七' })).toBeInTheDocument();
    await screen.findByText('疑似变更待处理');
    await user.click(screen.getByRole('button', { name: '查看并处理' }));
    await user.click(await screen.findByRole('button', { name: '应用此运行' }));

    expect(await screen.findByText('应用运行失败：run is not suspect')).toBeInTheDocument();
  });
});
