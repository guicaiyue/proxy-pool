import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import type { Settings } from '../../shared/api/settings';
import { SettingsPage } from './SettingsPage';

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

const baseSettings: Settings = {
  revision: 'set-rev-1',
  probe_latency_url: 'https://www.gstatic.com/generate_204',
  probe_latency_urls: ['https://www.gstatic.com/generate_204'],
  probe_ip_url: 'https://api.ipify.org?format=json',
  probe_ip_urls: ['https://api.ipify.org?format=json'],
  probe_timeout_ms: 8000,
  probe_concurrency: 16,
  node_probe_ladder_s: [5, 20, 60, 600, 3600],
  probe_round_suspect_ratio: 0.8,
  engine_drain_timeout_s: 30,
  default_source_user_agent: 'proxy-pool/1.0',
  default_source_timeout_ms: 20000,
  default_source_max_bytes: 4194304,
  default_source_suspect_ratio: 0.6,
  dns_servers: [],
  dns_strategy: 'prefer_ipv4',
  dns_disable_cache: true,
  dns_timeout_ms: 3000,
  probe_geo_url:
    'http://ip-api.com/batch?fields=status,message,query,countryCode,city,lat,lon,timezone,isp,org,as,asname,proxy,hosting,mobile',
  probe_geo_fallback_url: 'https://ipwho.is/{ip}',
  probe_geo_ttl_s: 21600,
  log_level: 'info',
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

describe('SettingsPage', () => {
  beforeEach(() => {
    authStore.setToken('test-token');
  });

  afterEach(() => {
    cleanup();
    authStore.reset();
  });

  it('加载设置并按字段类型渲染，保存时只 PATCH 修改项且带 If-Match', async () => {
    const user = userEvent.setup();
    let patchBody: unknown = null;
    let patchIfMatch: string | null = null;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', async ({ request, response }) => {
        patchBody = await request.json();
        patchIfMatch = request.headers.get('If-Match');
        return response(200).json({
          ...baseSettings,
          revision: 'set-rev-2',
          probe_timeout_ms: 5000,
          log_level: 'debug',
        });
      }),
    );

    renderWithClient(<SettingsPage />);

    expect(await screen.findByTestId('settings-revision')).toHaveTextContent('set-rev-1');
    const timeoutInput = screen.getByLabelText(/探测超时（毫秒）/) as HTMLInputElement;
    expect(timeoutInput).toHaveValue(8000);
    expect(timeoutInput).toHaveAttribute('type', 'number');
    const logLevelSelect = screen.getByLabelText(/日志级别/) as HTMLSelectElement;
    expect(logLevelSelect).toHaveValue('info');

    await user.clear(timeoutInput);
    await user.type(timeoutInput, '5000');
    await user.selectOptions(logLevelSelect, 'debug');
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(await screen.findByText(/设置已保存（revision set-rev-2）/)).toBeInTheDocument();
    expect(patchIfMatch).toBe('"set-rev-1"');
    expect(patchBody).toEqual({ probe_timeout_ms: 5000, log_level: 'debug' });
    expect(screen.getByTestId('settings-revision')).toHaveTextContent('set-rev-2');
    expect(screen.getByText('没有未保存修改')).toBeInTheDocument();
  });

  it('PATCH 收到 412 时提示冲突并可重新加载最新设置', async () => {
    const user = userEvent.setup();
    let getCalls = 0;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => {
        getCalls += 1;
        return response(200).json(baseSettings);
      }),
      mockHttp.patch('/api/v1/settings', ({ response }) =>
        response(412).json({
          type: 'about:blank',
          title: 'precondition_failed',
          status: 412,
          code: 'precondition_failed',
          detail: 'settings revision mismatch',
          instance: '/api/v1/settings',
          trace_id: 'test-trace-0002',
          revision: 'set-rev-9',
        }),
      ),
    );

    renderWithClient(<SettingsPage />);
    const concurrencyInput = (await screen.findByLabelText(
      /探测并发数/,
    )) as HTMLInputElement;
    const callsBefore = getCalls;
    await user.clear(concurrencyInput);
    await user.type(concurrencyInput, '32');
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(
      await screen.findByText('设置已被其他操作修改（412），请重新加载最新设置后再保存。'),
    ).toBeInTheDocument();
    const reload = screen.getByRole('button', { name: '重新加载' });
    await user.click(reload);
    await waitFor(() => expect(getCalls).toBeGreaterThan(callsBefore));
    await waitFor(() =>
      expect(screen.queryByText(/设置已被其他操作修改（412）/)).not.toBeInTheDocument(),
    );
    expect(concurrencyInput).toHaveValue(16);
  });

  it('数字字段非法时不发送请求并提示校验错误', async () => {
    const user = userEvent.setup();
    let patchCalls = 0;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', ({ response }) => {
        patchCalls += 1;
        return response(200).json(baseSettings);
      }),
    );

    renderWithClient(<SettingsPage />);
    const concurrencyInput = (await screen.findByLabelText(
      /探测并发数/,
    )) as HTMLInputElement;
    await user.clear(concurrencyInput);
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(await screen.findByText('探测并发数 不能为空')).toBeInTheDocument();
    expect(patchCalls).toBe(0);
  });

  it('节点禁用探测阶梯按逗号分隔编辑，非法输入不发请求，合法输入按数组 PATCH', async () => {
    const user = userEvent.setup();
    let patchBody: unknown = null;
    let patchCalls = 0;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', async ({ request, response }) => {
        patchCalls += 1;
        patchBody = await request.json();
        return response(200).json({
          ...baseSettings,
          revision: 'set-rev-6',
          node_probe_ladder_s: [5, 30, 120],
        });
      }),
    );

    renderWithClient(<SettingsPage />);
    const ladderInput = (await screen.findByLabelText(
      /节点禁用探测阶梯/,
    )) as HTMLInputElement;
    expect(ladderInput).toHaveValue('5, 20, 60, 600, 3600');
    const save = screen.getByRole('button', { name: '保存更改' });

    // 非整数 / 越界 / 不严格递增 / 超过 8 档：均在本地校验拦截。
    const cases: Array<[string, string]> = [
      ['5,abc', '节点禁用探测阶梯（秒，逗号分隔） 第 2 档必须是整数秒'],
      ['0,20', '节点禁用探测阶梯（秒，逗号分隔） 第 1 档需在 1–86400 秒之间'],
      ['20,20', '节点禁用探测阶梯（秒，逗号分隔） 必须严格递增（第 2 档不大于上一档）'],
      [
        '1,2,3,4,5,6,7,8,9',
        '节点禁用探测阶梯（秒，逗号分隔） 最多 8 档',
      ],
    ];
    for (const [raw, error] of cases) {
      await user.clear(ladderInput);
      await user.type(ladderInput, raw);
      await user.click(save);
      expect(await screen.findByText(error)).toBeInTheDocument();
    }
    expect(patchCalls).toBe(0);

    await user.clear(ladderInput);
    await user.type(ladderInput, '5, 30, 120');
    await user.click(save);
    expect(await screen.findByText(/设置已保存（revision set-rev-6）/)).toBeInTheDocument();
    expect(patchBody).toEqual({ node_probe_ladder_s: [5, 30, 120] });
    expect(ladderInput).toHaveValue('5, 30, 120');
  });

  it('可编辑 DNS 服务器列表与禁用缓存开关，并按数组/布尔 PATCH', async () => {
    const user = userEvent.setup();
    let patchBody: unknown = null;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', async ({ request, response }) => {
        patchBody = await request.json();
        return response(200).json({
          ...baseSettings,
          revision: 'set-rev-3',
          dns_servers: ['https://dns.alidns.com/dns-query', 'udp://223.5.5.5'],
          dns_disable_cache: false,
        });
      }),
    );

    renderWithClient(<SettingsPage />);
    const dnsInput = (await screen.findByLabelText(
      /DNS 服务器（节点域名解析）/,
    )) as HTMLTextAreaElement;
    const cacheCheckbox = screen.getByLabelText(/禁用 DNS 缓存/) as HTMLInputElement;
    expect(cacheCheckbox).toBeChecked();
    await user.type(
      dnsInput,
      'https://dns.alidns.com/dns-query{enter}udp://223.5.5.5',
    );
    await user.click(cacheCheckbox);
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(await screen.findByText(/设置已保存（revision set-rev-3）/)).toBeInTheDocument();
    expect(patchBody).toEqual({
      dns_servers: ['https://dns.alidns.com/dns-query', 'udp://223.5.5.5'],
      dns_disable_cache: false,
    });
  });

  it('多行编辑探测地址：去空白、按顺序去重，只提交列表字段并回显新列表', async () => {
    const user = userEvent.setup();
    let patchBody: unknown = null;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', async ({ request, response }) => {
        patchBody = await request.json();
        return response(200).json({
          ...baseSettings,
          revision: 'set-rev-4',
          probe_latency_url: 'https://www.gstatic.com/generate_204',
          probe_latency_urls: [
            'https://www.gstatic.com/generate_204',
            'https://cp.cloudflare.com/generate_204',
          ],
        });
      }),
    );

    renderWithClient(<SettingsPage />);
    const latencyInput = (await screen.findByLabelText(
      /探测心跳地址/,
    )) as HTMLTextAreaElement;
    expect(latencyInput.tagName).toBe('TEXTAREA');
    expect(latencyInput).toHaveValue('https://www.gstatic.com/generate_204');

    await user.clear(latencyInput);
    await user.type(
      latencyInput,
      '  https://www.gstatic.com/generate_204  {enter}{enter}https://cp.cloudflare.com/generate_204{enter}https://www.gstatic.com/generate_204',
    );
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(await screen.findByText(/设置已保存（revision set-rev-4）/)).toBeInTheDocument();
    expect(patchBody).toEqual({
      probe_latency_urls: [
        'https://www.gstatic.com/generate_204',
        'https://cp.cloudflare.com/generate_204',
      ],
    });
    expect(patchBody).not.toHaveProperty('probe_latency_url');
    expect(patchBody).not.toHaveProperty('probe_ip_url');
    expect(latencyInput).toHaveValue(
      'https://www.gstatic.com/generate_204\nhttps://cp.cloudflare.com/generate_204',
    );
    expect(screen.getByText('没有未保存修改')).toBeInTheDocument();
  });

  it('探测地址为空、非法或超过 8 个时不发请求并提示字段错误', async () => {
    const user = userEvent.setup();
    let patchCalls = 0;
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', ({ response }) => {
        patchCalls += 1;
        return response(200).json(baseSettings);
      }),
    );

    renderWithClient(<SettingsPage />);
    const latencyInput = (await screen.findByLabelText(
      /探测心跳地址/,
    )) as HTMLTextAreaElement;
    const save = screen.getByRole('button', { name: '保存更改' });

    // 只有空行：忽略后 0 项。
    await user.clear(latencyInput);
    await user.click(save);
    expect(await screen.findByText('探测心跳地址 至少需要 1 个地址')).toBeInTheDocument();

    // 非 HTTP(S) 地址。
    await user.type(latencyInput, 'ftp://example.com/204');
    await user.click(save);
    expect(
      await screen.findByText('探测心跳地址 第 1 个地址不是合法的 HTTP(S) 地址'),
    ).toBeInTheDocument();

    // 超过 8 项。
    await user.clear(latencyInput);
    await user.type(
      latencyInput,
      Array.from({ length: 9 }, (_, index) => `https://p${index + 1}.example/204`).join(
        '{enter}',
      ),
    );
    await user.click(save);
    expect(await screen.findByText('探测心跳地址 最多 8 个地址')).toBeInTheDocument();

    expect(patchCalls).toBe(0);
  });

  it('列表为空时回落到单值字段回显，修改后仍只提交列表', async () => {
    const user = userEvent.setup();
    let patchBody: unknown = null;
    const legacySettings: Settings = {
      ...baseSettings,
      probe_latency_url: 'https://legacy.example.com/204',
      probe_latency_urls: [],
      probe_ip_url: 'https://legacy.example.com/ip',
      probe_ip_urls: [],
    };
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(legacySettings)),
      mockHttp.patch('/api/v1/settings', async ({ request, response }) => {
        patchBody = await request.json();
        return response(200).json({
          ...legacySettings,
          revision: 'set-rev-5',
          probe_latency_urls: [
            'https://legacy.example.com/204',
            'https://backup.example.com/204',
          ],
        });
      }),
    );

    renderWithClient(<SettingsPage />);
    const latencyInput = (await screen.findByLabelText(
      /探测心跳地址/,
    )) as HTMLTextAreaElement;
    expect(latencyInput).toHaveValue('https://legacy.example.com/204');
    const ipInput = screen.getByLabelText(/出口 IP 查询地址/) as HTMLTextAreaElement;
    expect(ipInput).toHaveValue('https://legacy.example.com/ip');

    await user.clear(latencyInput);
    await user.type(
      latencyInput,
      'https://legacy.example.com/204{enter}https://backup.example.com/204',
    );
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(await screen.findByText(/设置已保存（revision set-rev-5）/)).toBeInTheDocument();
    expect(patchBody).toEqual({
      probe_latency_urls: [
        'https://legacy.example.com/204',
        'https://backup.example.com/204',
      ],
    });
    expect(latencyInput).toHaveValue(
      'https://legacy.example.com/204\nhttps://backup.example.com/204',
    );
  });

  it('PATCH 400 时展示服务端字段错误', async () => {
    const user = userEvent.setup();
    server.use(
      mockHttp.get('/api/v1/settings', ({ response }) => response(200).json(baseSettings)),
      mockHttp.patch('/api/v1/settings', ({ response }) =>
        response(400).json({
          type: 'about:blank',
          title: 'Bad Request',
          status: 400,
          code: 'validation_failed',
          detail: 'validation failed',
          instance: '/api/v1/settings',
          trace_id: 'test-trace-0003',
          errors: [
            {
              path: 'probe_latency_urls',
              message: 'probe_latency_urls 与 probe_latency_url 不能同时提交',
            },
          ],
        }),
      ),
    );

    renderWithClient(<SettingsPage />);
    const latencyInput = (await screen.findByLabelText(
      /探测心跳地址/,
    )) as HTMLTextAreaElement;
    await user.clear(latencyInput);
    await user.type(
      latencyInput,
      'https://www.gstatic.com/generate_204{enter}https://cp.cloudflare.com/generate_204',
    );
    await user.click(screen.getByRole('button', { name: '保存更改' }));

    expect(
      await screen.findByText(
        '保存失败：validation failed（probe_latency_urls：probe_latency_urls 与 probe_latency_url 不能同时提交）',
      ),
    ).toBeInTheDocument();
  });
});
