import { useQuery } from '@tanstack/react-query';
import { API_BASE_URL } from '../../shared/api/client';
import { formatDurationMs, formatTimestamp } from '../../shared/format/format';
import {
  apiSessionQueryOptions,
  describeError,
  engineStatusQueryOptions,
  serviceStatusQueryOptions,
} from './api';

const CODE_CLASS =
  'overflow-x-auto rounded-md border border-border bg-bg p-3 font-mono text-xs leading-relaxed text-text';

const ENDPOINTS: Array<{ method: string; path: string; description: string }> = [
  { method: 'GET', path: '/api/v1/sources', description: '来源列表' },
  { method: 'GET', path: '/api/v1/nodes', description: '节点查询（q/country/protocol/source_id/health/disabled/tag）' },
  { method: 'GET', path: '/api/v1/entries', description: '端口条目查询' },
  {
    method: 'GET',
    path: '/api/v1/entry-categories',
    description: '端口分类查询（系统分类固定排第一，不可删除）',
  },
  { method: 'GET', path: '/api/v1/status', description: '服务状态与版本' },
  { method: 'GET', path: '/api/v1/engine', description: '引擎状态' },
  { method: 'GET', path: '/api/v1/settings', description: '控制面设置' },
  { method: 'GET', path: '/api/v1/openapi.yaml', description: 'OpenAPI 契约文档' },
];

function buildCurl(serviceUrl: string, path: string): string {
  return `curl -sS \\
  -H "Authorization: Bearer $POOL_ADMIN_TOKEN" \\
  "${serviceUrl}${path}"`;
}

function buildPythonExample(serviceUrl: string): string {
  return `import os
import requests

base = "${serviceUrl}"
headers = {"Authorization": f"Bearer {os.environ['POOL_ADMIN_TOKEN']}"}

# 来源列表
sources = requests.get(f"{base}/api/v1/sources", headers=headers, timeout=10)
sources.raise_for_status()
print(sources.json()["items"])

# 节点查询
nodes = requests.get(f"{base}/api/v1/nodes", headers=headers, params={"limit": 50}, timeout=10)
nodes.raise_for_status()
print(nodes.json()["items"])

# 端口条目（Entry）查询
entries = requests.get(f"{base}/api/v1/entries", headers=headers, timeout=10)
entries.raise_for_status()
print(entries.json()["items"])
`;
}

export function ApiPage() {
  const serviceUrl =
    API_BASE_URL || (typeof window !== 'undefined' ? window.location.origin : '');
  const sessionQuery = useQuery(apiSessionQueryOptions());
  const statusQuery = useQuery(serviceStatusQueryOptions());
  const engineQuery = useQuery(engineStatusQueryOptions());

  const status = statusQuery.data;
  const engine = engineQuery.data ?? status?.engine;
  const session = sessionQuery.data;

  return (
    <section className="space-y-4">
      <header>
        <h1 className="text-2xl font-semibold">API 接入</h1>
        <p className="mt-1 text-sm text-text-muted">
          控制面 API（/api/v1）的接入说明与只读示例。v1 仅支持单个管理员 Bearer token。
        </p>
      </header>

      <div className="rounded-lg border border-border bg-surface p-4">
        <h2 className="text-base font-semibold">服务地址与鉴权</h2>
        <dl className="mt-3 grid gap-x-4 gap-y-2 text-sm sm:grid-cols-2">
          <div>
            <dt className="text-xs text-text-muted">当前服务地址</dt>
            <dd className="break-all font-mono text-xs" data-testid="service-url">
              {serviceUrl || '同源（当前页面 origin）'}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-text-muted">鉴权方式</dt>
            <dd>
              <code className="text-xs">Authorization: Bearer $POOL_ADMIN_TOKEN</code>
            </dd>
          </div>
        </dl>
        <p className="mt-3 text-sm text-text-muted">
          除 <code className="text-xs">/healthz</code>、<code className="text-xs">/readyz</code>{' '}
          外，所有接口都需要 Bearer 鉴权。管理员 token 由服务端环境变量{' '}
          <code className="text-xs">POOL_ADMIN_TOKEN</code> 或{' '}
          <code className="text-xs">POOL_ADMIN_TOKEN_FILE</code> 提供；不使用 Cookie/CSRF。v1
          不提供 token 增删改查接口，控制台也不会在页面中显示真实 token。
        </p>
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <div className="rounded-lg border border-border bg-surface p-4">
          <h2 className="text-base font-semibold">当前会话</h2>
          {sessionQuery.isPending ? (
            <p role="status" className="mt-2 text-sm text-text-muted">
              读取会话…
            </p>
          ) : sessionQuery.isError || !session ? (
            <p className="mt-2 text-sm text-danger" role="alert">
              读取会话失败：{describeError(sessionQuery.error)}
            </p>
          ) : (
            <dl className="mt-2 space-y-1 text-sm">
              <div className="flex gap-2">
                <dt className="text-text-muted">认证状态</dt>
                <dd className={session.authenticated ? 'text-success' : 'text-danger'}>
                  {session.authenticated ? '已认证' : '未认证'}
                </dd>
              </div>
              <div className="flex gap-2">
                <dt className="text-text-muted">会话类型</dt>
                <dd>
                  <code className="text-xs">{session.kind}</code>
                </dd>
              </div>
              <div className="text-xs text-text-muted">
                来自 <code>GET /api/v1/auth/session</code>
              </div>
            </dl>
          )}
        </div>

        <div className="rounded-lg border border-border bg-surface p-4">
          <h2 className="text-base font-semibold">版本与引擎</h2>
          {statusQuery.isPending && engineQuery.isPending ? (
            <p role="status" className="mt-2 text-sm text-text-muted">
              读取版本…
            </p>
          ) : (
            <dl className="mt-2 grid gap-x-4 gap-y-1 text-sm sm:grid-cols-2">
              <div>
                <dt className="text-xs text-text-muted">服务版本（/status）</dt>
                <dd>
                  {statusQuery.isError ? (
                    <span className="text-danger" role="alert">
                      读取失败：{describeError(statusQuery.error)}
                    </span>
                  ) : status ? (
                    <>
                      <code className="text-xs">{status.version}</code>
                      {status.commit ? (
                        <span className="ml-2 text-xs text-text-muted">
                          commit {status.commit}
                        </span>
                      ) : null}
                      {status.go_version ? (
                        <span className="ml-2 text-xs text-text-muted">
                          Go {status.go_version}
                        </span>
                      ) : null}
                    </>
                  ) : (
                    '—'
                  )}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-text-muted">运行时长</dt>
                <dd>
                  {status ? formatDurationMs(status.uptime_s * 1000) : '—'}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-text-muted">引擎状态（/engine）</dt>
                <dd>
                  {engineQuery.isError ? (
                    <span className="text-danger" role="alert">
                      读取失败：{describeError(engineQuery.error)}
                    </span>
                  ) : engine ? (
                    <>
                      <code className="text-xs">{engine.state}</code>
                      <span className="ml-2 text-xs text-text-muted">
                        outbounds {engine.outbounds}
                      </span>
                    </>
                  ) : (
                    '—'
                  )}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-text-muted">引擎 generation / hash</dt>
                <dd className="break-all">
                  {engine ? (
                    <>
                      <span className="text-xs">{engine.generation}</span>
                      <code className="ml-2 text-xs">{engine.hash || '—'}</code>
                    </>
                  ) : (
                    '—'
                  )}
                </dd>
              </div>
              <div className="sm:col-span-2">
                <dt className="text-xs text-text-muted">引擎更新时间</dt>
                <dd title={engine?.since ?? undefined}>{formatTimestamp(engine?.since)}</dd>
              </div>
            </dl>
          )}
        </div>
      </div>

      <div className="rounded-lg border border-border bg-surface p-4">
        <h2 className="text-base font-semibold">curl 示例</h2>
        <p className="mt-1 text-xs text-text-muted">
          先从环境变量提供 <code>$POOL_ADMIN_TOKEN</code>（示例中不包含真实 token）。
        </p>
        <div className="mt-3 space-y-3">
          <div>
            <h3 className="mb-1 text-xs font-medium text-text-muted">来源列表</h3>
            <pre className={CODE_CLASS} data-testid="curl-sources">
              <code>{buildCurl(serviceUrl, '/api/v1/sources')}</code>
            </pre>
          </div>
          <div>
            <h3 className="mb-1 text-xs font-medium text-text-muted">节点查询</h3>
            <pre className={CODE_CLASS} data-testid="curl-nodes">
              <code>{buildCurl(serviceUrl, '/api/v1/nodes?limit=50')}</code>
            </pre>
          </div>
          <div>
            <h3 className="mb-1 text-xs font-medium text-text-muted">端口条目查询</h3>
            <pre className={CODE_CLASS} data-testid="curl-entries">
              <code>{buildCurl(serviceUrl, '/api/v1/entries')}</code>
            </pre>
          </div>
        </div>
      </div>

      <div className="rounded-lg border border-border bg-surface p-4">
        <h2 className="text-base font-semibold">Python 示例</h2>
        <p className="mt-1 text-xs text-text-muted">
          读取 <code>POOL_ADMIN_TOKEN</code> 环境变量，查询来源、节点与端口条目。
        </p>
        <pre className={`${CODE_CLASS} mt-3`} data-testid="python-example">
          <code>{buildPythonExample(serviceUrl)}</code>
        </pre>
      </div>

      <div className="rounded-lg border border-border bg-surface p-4">
        <h2 className="text-base font-semibold">常用端点</h2>
        <ul className="mt-2 space-y-1 text-sm">
          {ENDPOINTS.map((endpoint) => (
            <li key={endpoint.path} className="flex flex-wrap items-baseline gap-2">
              <code className="text-xs text-info">{endpoint.method}</code>
              <code className="text-xs">{endpoint.path}</code>
              <span className="text-xs text-text-muted">{endpoint.description}</span>
            </li>
          ))}
        </ul>
      </div>
    </section>
  );
}
