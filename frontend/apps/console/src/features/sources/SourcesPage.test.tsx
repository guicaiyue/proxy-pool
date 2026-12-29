import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import { SourcesPage } from './SourcesPage';
import { makeOperation, makeProblem, makeSource } from './test-fixtures';

// The shared API client captures globalThis.fetch when it is first created,
// before MSW starts listening. Bind fetch lazily in tests so MSW intercepts
// requests issued by the singleton client.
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

describe('SourcesPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('加载来源列表字段，并在手动刷新完成后失效列表', async () => {
    const user = userEvent.setup();
    let listCalls = 0;
    let refreshCalls = 0;
    const source = makeSource();
    server.use(
      mockHttp.get('/api/v1/sources', ({ response, query }) => {
        listCalls += 1;
        expect(query.get('limit')).toBe('50');
        return response(200).json({ items: [source], next_cursor: null });
      }),
      mockHttp.post('/api/v1/sources/{id}/refresh', ({ params, request, response }) => {
        refreshCalls += 1;
        expect(String(params.id)).toBe('1');
        expect(request.headers.get('Authorization')).toBe('Bearer test-token');
        return response(202).json(makeOperation({ id: 'op-refresh-1' }));
      }),
    );

    renderWithClient(<SourcesPage />);

    const nameLink = await screen.findByRole('link', { name: '机场 A' });
    const row = nameLink.closest('tr');
    expect(row).not.toBeNull();
    const rowScope = within(row as HTMLElement);
    expect(rowScope.getByText('https://example.com/sub-a')).toBeInTheDocument();
    expect(rowScope.getByText('已启用')).toBeInTheDocument();
    expect(rowScope.getByText('每 3600 秒')).toBeInTheDocument();
    expect(rowScope.getByText('12')).toBeInTheDocument();
    expect(rowScope.getByText('rev-a-1')).toBeInTheDocument();
    expect(rowScope.getByText('—')).toBeInTheDocument();

    const callsBeforeRefresh = listCalls;
    await user.click(rowScope.getByRole('button', { name: '刷新' }));
    expect(refreshCalls).toBe(1);
    expect(await screen.findByText('刷新「机场 A」完成。')).toBeInTheDocument();
    await waitFor(() => expect(listCalls).toBeGreaterThan(callsBeforeRefresh));
  });

  it('新建来源提交 POST 并在成功后刷新列表', async () => {
    const user = userEvent.setup();
    let sources = [makeSource()];
    let createdBody: Record<string, unknown> | null = null;
    server.use(
      mockHttp.get('/api/v1/sources', ({ response }) =>
        response(200).json({ items: sources, next_cursor: null }),
      ),
      mockHttp.post('/api/v1/sources', async ({ request, response }) => {
        expect(request.headers.get('Authorization')).toBe('Bearer test-token');
        createdBody = await request.json();
        const created = makeSource({
          id: 2,
          name: '新来源',
          url: 'https://example.com/new',
          revision: 'rev-new-1',
        });
        sources = [...sources, created];
        return response(201).json(created);
      }),
    );

    renderWithClient(<SourcesPage />);
    await screen.findByRole('link', { name: '机场 A' });
    await user.click(screen.getByRole('button', { name: '新建来源' }));
    await user.type(screen.getByLabelText('名称'), '新来源');
    await user.type(screen.getByLabelText('URL / 路径'), 'https://example.com/new');
    await user.click(screen.getByRole('button', { name: '创建来源' }));

    expect(await screen.findByRole('link', { name: '新来源' })).toBeInTheDocument();
    expect(createdBody).toMatchObject({
      name: '新来源',
      url: 'https://example.com/new',
      kind: 'url',
      enabled: true,
      schedule: { interval_seconds: 3600 },
      priority: 0,
      options: {
        header_names: [],
        timeout_ms: 0,
        max_bytes: 0,
        suspect_min_ratio: 0.6,
      },
    });
    expect(createdBody).not.toHaveProperty('headers');
  });

  it('新建手动节点来源无需 URL，提交节点内容并显示手动节点类型', async () => {
    const user = userEvent.setup();
    const yaml = '- name: xirizhi-us\n  type: vless\n  server: 172.245.22.18';
    let sources = [makeSource()];
    let createdBody: Record<string, unknown> | null = null;
    server.use(
      mockHttp.get('/api/v1/sources', ({ response }) =>
        response(200).json({ items: sources, next_cursor: null }),
      ),
      mockHttp.post('/api/v1/sources', async ({ request, response }) => {
        createdBody = (await request.json()) as Record<string, unknown>;
        const created = makeSource({
          id: 3,
          name: 'xirizhi-us',
          kind: 'manual',
          url: '',
          content: yaml,
          schedule: { interval_seconds: 0 },
          state: { node_count: 1 },
          revision: 'rev-manual-1',
        });
        sources = [...sources, created];
        return response(201).json(created);
      }),
    );

    renderWithClient(<SourcesPage />);
    await screen.findByRole('link', { name: '机场 A' });
    await user.click(screen.getByRole('button', { name: '新建来源' }));
    await user.selectOptions(screen.getByLabelText('类型'), 'manual');
    expect(screen.queryByLabelText('URL / 路径')).not.toBeInTheDocument();
    await user.type(screen.getByLabelText('名称'), 'xirizhi-us');
    await user.type(screen.getByLabelText('节点内容'), yaml);
    await user.click(screen.getByRole('button', { name: '创建来源' }));

    expect(await screen.findByRole('link', { name: 'xirizhi-us' })).toBeInTheDocument();
    expect(createdBody).toMatchObject({
      name: 'xirizhi-us',
      kind: 'manual',
      url: '',
      content: yaml,
      schedule: { interval_seconds: 0 },
    });
    const row = (await screen.findByRole('link', { name: 'xirizhi-us' })).closest('tr');
    expect(row).not.toBeNull();
    const rowScope = within(row as HTMLElement);
    expect(rowScope.getByText('手动节点')).toBeInTheDocument();
    expect(rowScope.getByText('保存时应用')).toBeInTheDocument();
  });

  it('PATCH 收到 412 时提示已修改并可重新加载列表', async () => {
    const user = userEvent.setup();
    let listCalls = 0;
    server.use(
      mockHttp.get('/api/v1/sources', ({ response }) => {
        listCalls += 1;
        return response(200).json({ items: [makeSource()], next_cursor: null });
      }),
      mockHttp.patch('/api/v1/sources/{id}', ({ params, request, response }) => {
        expect(String(params.id)).toBe('1');
        expect(request.headers.get('If-Match')).toBe('"rev-a-1"');
        return response(412).json(
          makeProblem({
            status: 412,
            code: 'precondition_failed',
            detail: 'revision mismatch',
            revision: 'rev-a-2',
          }),
        );
      }),
    );

    renderWithClient(<SourcesPage />);
    await screen.findByRole('link', { name: '机场 A' });
    const callsBefore = listCalls;
    await user.click(screen.getByRole('button', { name: '停用' }));

    expect(await screen.findByText(/来源已被修改（412）/)).toBeInTheDocument();
    const reload = screen.getByRole('button', { name: '重新加载' });
    await user.click(reload);
    await waitFor(() => expect(listCalls).toBeGreaterThan(callsBefore));
  });
});
