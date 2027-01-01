import { useQuery } from '@tanstack/react-query';
import { Badge, Button, Drawer, EmptyState, Input, type BadgeTone } from '@proxy-pool/ui';
import type { components } from '@proxy-pool/api-client/schema';
import { useState } from 'react';
import { apiClient } from '../../shared/api/client';
import { describeError } from '../../shared/api/settings';
import { RelayRulesDialog } from './RelayRulesDialog';

type RelayItem = components['schemas']['RelayItem'];
const relaysKey = ['relays'] as const;
const number = new Intl.NumberFormat('zh-CN');
const regionNames = new Intl.DisplayNames('zh-CN', { type: 'region', fallback: 'none' });
const selectClass = 'h-9 w-full rounded-md border border-border bg-surface px-2 text-sm text-text focus-visible:outline-2 focus-visible:outline-primary';
const cardClass = 'rounded-xl border border-border bg-surface';

function countryLabel(code: string): string {
  if (!code) return '未知地区';
  return /^[A-Z]{2}$/i.test(code) ? (regionNames.of(code.toUpperCase()) ?? code) : code;
}

function stateInfo(state: string): [string, BadgeTone] {
  switch (state) {
    case 'healthy': return ['健康', 'success'];
    case 'degraded': return ['降级', 'warning'];
    case 'down': return ['不可用', 'danger'];
    case 'unknown':
    case '': return ['未知', 'neutral'];
    default: return [state, 'neutral'];
  }
}

function latencyLabel(ms: number | null): string {
  return ms === null ? '未测速' : `${number.format(ms)} ms`;
}

function Metric({ label, value, detail }: { label: string; value: number; detail: string }) {
  return (
    <div className={`${cardClass} min-w-0 p-4`}>
      <dt className="text-xs font-medium text-text-muted">{label}</dt>
      <dd className="mt-1 text-2xl font-semibold tabular-nums tracking-tight">{number.format(value)}</dd>
      <dd className="mt-1 text-xs text-text-muted">{detail}</dd>
    </div>
  );
}

function UsageChart({ items, onSelect }: { items: RelayItem[]; onSelect: (key: string) => void }) {
  const ranked = [...items].sort((a, b) => b.usage_count - a.usage_count || a.node_key.localeCompare(b.node_key));
  const max = ranked[0]?.usage_count ?? 0;
  return (
    <section className={`${cardClass} min-w-0 p-4 sm:p-5`} aria-labelledby="relay-usage-title">
      <h2 id="relay-usage-title" className="text-base font-semibold">使用分布</h2>
      <p className="mt-1 text-xs text-text-muted">当前池按成功业务拨号次数排名，最多显示前 8 个。不含探测；服务重启后重新计数。</p>
      {max === 0 ? <p className="mt-4 text-sm text-text-muted">暂无成功业务拨号记录</p> : (
        <ol className="mt-4 grid gap-x-6 gap-y-2 lg:grid-cols-2">
          {ranked.slice(0, 8).map((item) => (
            <li key={item.node_key} className="min-w-0">
              <button type="button" onClick={() => onSelect(item.node_key)} title={item.name || item.node_key}
                className="grid w-full grid-cols-[minmax(0,1fr)_minmax(2rem,1fr)_auto] items-center gap-3 rounded-md p-2 text-left text-xs hover:bg-hover-weak focus-visible:outline-2 focus-visible:outline-primary">
                <span className="truncate">{item.name || item.node_key}</span>
                <span aria-hidden="true" className="h-2 overflow-hidden rounded-full bg-surface-muted">
                  <span className="block h-full rounded-full bg-primary" style={{ width: `${item.usage_count / max * 100}%` }} />
                </span>
                <span className="tabular-nums text-text-muted">{number.format(item.usage_count)} 次</span>
              </button>
            </li>
          ))}
        </ol>
      )}
    </section>
  );
}

function RelayDetails({ item, onClose }: { item: RelayItem | null; onClose: () => void }) {
  return (
    <Drawer open={item !== null} onOpenChange={(open) => { if (!open) onClose(); }}
      title="中继详情" description={item?.name || item?.node_key}>
      {item && (
        <div className="space-y-5">
          <dl className="grid grid-cols-2 gap-3">
            <Metric label="累计使用次数" value={item.usage_count} detail="本进程成功拨号" />
            <Metric label="活跃连接" value={item.active_connections} detail="当前业务连接" />
          </dl>
          <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-3 rounded-xl border border-border p-4">
            <dt className="text-text-muted">节点标识</dt><dd className="break-all font-mono text-xs">{item.node_key}</dd>
            <dt className="text-text-muted">地区</dt><dd>{countryLabel(item.country)}</dd>
            <dt className="text-text-muted">状态</dt><dd><Badge tone={stateInfo(item.state)[1]}>{stateInfo(item.state)[0]}</Badge></dd>
            <dt className="text-text-muted">直连延迟</dt><dd className="tabular-nums">{latencyLabel(item.latency_ms)}</dd>
          </dl>
          <section>
            <h3 className="font-semibold">当前选用此中继的落地（{number.format(item.landing_count)}）</h3>
            {item.landing_keys.length ? (
              <ul className="mt-2 divide-y divide-border rounded-xl border border-border">
                {item.landing_keys.map((key) => <li key={key} className="break-all px-3 py-2 font-mono text-xs">{key}</li>)}
              </ul>
            ) : <p className="mt-2 text-text-muted">暂无落地选用此中继。</p>}
          </section>
        </div>
      )}
    </Drawer>
  );
}

export function RelaysPage() {
  const [rulesOpen, setRulesOpen] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  const [search, setSearch] = useState('');
  const [region, setRegion] = useState<string | null>(null);
  const [state, setState] = useState<string | null>(null);
  const [sort, setSort] = useState('latency');
  const query = useQuery({
    queryKey: relaysKey,
    queryFn: async ({ signal }) => apiClient.unwrap(await apiClient.raw.GET('/api/v1/relays', { signal })),
    refetchInterval: 15_000,
  });
  const items = query.data?.items ?? [];
  const needle = search.trim().toLowerCase();
  const regions = [...new Set(items.map((item) => item.country))].sort();
  const states = [...new Set(items.map((item) => item.state))].sort();
  const filtered = items.filter((item) =>
    (region === null || item.country === region) && (state === null || item.state === state) &&
    (!needle || `${item.name} ${item.node_key}`.toLowerCase().includes(needle)),
  ).sort((a, b) => {
    const delta = sort === 'usage' ? b.usage_count - a.usage_count : sort === 'active'
      ? b.active_connections - a.active_connections
      : (a.latency_ms ?? Infinity) - (b.latency_ms ?? Infinity);
    return delta || a.node_key.localeCompare(b.node_key);
  });
  const current = items.find((item) => item.node_key === selected);

  function resetFilters() { setSearch(''); setRegion(null); setState(null); setSort('latency'); }

  return (
    <section className="space-y-4">
      <header className="flex flex-wrap items-end justify-between gap-3 pb-1">
        <div className="min-w-0">
          <p className="text-xs font-semibold text-text-muted">链路管理 / 中继池</p>
          <h1 className="mt-1 text-2xl font-semibold tracking-tight">中继节点</h1>
          <p className="mt-1 text-sm text-text-muted">查看当前中继、落地关联与实际使用量，管理自动选路的筛选规则。</p>
        </div>
        <div className="flex flex-wrap gap-2">
          <Button onClick={() => void query.refetch()} disabled={query.isFetching}>刷新数据</Button>
          <Button variant="primary" onClick={() => setRulesOpen(true)}>筛选规则</Button>
        </div>
      </header>
      {query.isPending && <p role="status" className={`${cardClass} p-5 text-sm text-text-muted`}>正在加载中继池…</p>}
      {query.isError && <div role="alert" className={`${cardClass} p-4 text-sm`}>
        <p className="text-danger">加载中继池失败：{describeError(query.error)}</p>
        {query.data && <p className="mt-1 text-text-muted">下方保留上次成功加载的数据。</p>}
        <Button className="mt-2" disabled={query.isFetching} onClick={() => void query.refetch()}>重试</Button>
      </div>}
      {query.data && <>
        <dl className="grid grid-cols-2 gap-3 xl:grid-cols-4">
          <Metric label="在池中继" value={items.length} detail="当前可参与中继选路" />
          <Metric label="累计使用次数" value={items.reduce((n, item) => n + item.usage_count, 0)} detail="仅当前池 · 本进程" />
          <Metric label="活跃连接" value={items.reduce((n, item) => n + item.active_connections, 0)} detail="当前池的业务连接" />
          <Metric label="关联落地" value={items.reduce((n, item) => n + item.landing_count, 0)} detail="当前选用池内中继的落地" />
        </dl>
        <UsageChart items={items} onSelect={setSelected} />
        <section className={cardClass} aria-labelledby="relay-list-title">
          <div className="space-y-4 p-4 sm:p-5">
            <div className="flex flex-wrap items-baseline justify-between gap-2">
              <h2 id="relay-list-title" className="text-base font-semibold">中继列表</h2>
              <p className="text-xs tabular-nums text-text-muted">{filtered.length} / {items.length} 个 · 每 15 秒刷新</p>
            </div>
            <div className="grid grid-cols-2 gap-2 lg:grid-cols-[minmax(8rem,1fr)_repeat(3,minmax(0,8rem))_auto]">
              <Input className="col-span-2 lg:col-span-1" aria-label="搜索中继" placeholder="搜索节点名称或标识" value={search} onChange={(e) => setSearch(e.target.value)} />
              <select aria-label="筛选地区" className={selectClass} value={region === null ? 'all' : `:${region}`} onChange={(e) => setRegion(e.target.value === 'all' ? null : e.target.value.slice(1))}>
                <option value="all">全部地区</option>
                {[...new Set(region === null ? regions : [...regions, region])].map((code) => <option key={code} value={`:${code}`}>{countryLabel(code)}</option>)}
              </select>
              <select aria-label="筛选状态" className={selectClass} value={state === null ? 'all' : `:${state}`} onChange={(e) => setState(e.target.value === 'all' ? null : e.target.value.slice(1))}>
                <option value="all">全部状态</option>
                {[...new Set(state === null ? states : [...states, state])].map((value) => <option key={value} value={`:${value}`}>{stateInfo(value)[0]}</option>)}
              </select>
              <select aria-label="排序方式" className={selectClass} value={sort} onChange={(e) => setSort(e.target.value)}>
                <option value="latency">延迟最低</option><option value="usage">使用最多</option><option value="active">连接最多</option>
              </select>
              <Button onClick={resetFilters}>重置</Button>
            </div>
          </div>
          {filtered.length > 0 ? (
            <div className="overflow-x-auto border-t border-border">
              <table className="w-full min-w-[600px] text-left text-sm">
                <thead className="bg-surface-muted text-xs text-text-muted">
                  <tr>{['节点 / 地区', '状态', '直连延迟', '使用次数', '活跃连接', '关联落地'].map((label) => <th key={label} scope="col" className="whitespace-nowrap px-4 py-2.5 font-medium">{label}</th>)}</tr>
                </thead>
                <tbody className="divide-y divide-border">
                  {filtered.map((item) => (
                    <tr key={item.node_key} className="hover:bg-hover-weak">
                      <th scope="row" className="max-w-[16rem] px-4 py-2.5 text-left font-medium">
                        <button type="button" onClick={() => setSelected(item.node_key)} className="block w-full truncate rounded text-left hover:underline focus-visible:outline-2 focus-visible:outline-primary" title={item.name || item.node_key}>{item.name || item.node_key}</button>
                        <span className="text-xs font-normal text-text-muted">{countryLabel(item.country)}</span>
                      </th>
                      <td className="whitespace-nowrap px-4 py-2.5"><Badge tone={stateInfo(item.state)[1]}>{stateInfo(item.state)[0]}</Badge></td>
                      <td className="whitespace-nowrap px-4 py-2.5 tabular-nums">{latencyLabel(item.latency_ms)}</td>
                      {[item.usage_count, item.active_connections, item.landing_count].map((value, index) => <td key={index} className="px-4 py-2.5 tabular-nums">{number.format(value)}</td>)}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <EmptyState title={items.length ? '没有符合条件的中继' : '中继池暂无节点'}
              description={items.length ? '试试调整搜索词、地区或状态。' : '当探测到符合准入规则的节点后，这里会自动更新。'} />
          )}
        </section>
      </>}
      <RelayDetails item={current ?? null} onClose={() => setSelected(null)} />
      {rulesOpen && <RelayRulesDialog onClose={() => setRulesOpen(false)} items={query.data?.items} relaysKey={relaysKey} />}
    </section>
  );
}
