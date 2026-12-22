import { useId } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Badge, Button, ErrorBanner, type BadgeTone } from './ui';
import { candidatesQueryOptions, apiErrorMessage, type Entry, type EntryCandidate } from './api';
import { formatTimestamp } from '../../shared/format/format';
import { useEscapeKey } from './useEscapeKey';

const HEALTH_LABELS: Record<string, string> = {
  healthy: '正常',
  degraded: '降级',
  unknown: '未知',
  down: '不可用',
};

const HEALTH_TONES: Record<string, BadgeTone> = {
  healthy: 'success',
  degraded: 'warning',
  unknown: 'neutral',
  down: 'danger',
};

function latencyTone(latencyMs: number | null): BadgeTone {
  if (latencyMs == null) return 'neutral';
  if (latencyMs <= 200) return 'success';
  if (latencyMs <= 500) return 'info';
  return 'warning';
}

function CandidateRow({ row }: { row: EntryCandidate }) {
  return (
    <tr className="align-top">
      <td className="px-3 py-2">
        <Badge tone={latencyTone(row.latency_ms)}>
          {row.latency_ms == null ? '未测速' : `${row.latency_ms} ms`}
        </Badge>
      </td>
      <td className="px-3 py-2">
        <div className="font-medium">{row.name || row.node_key}</div>
        <div className="font-mono text-xs text-text-muted">{row.node_key}</div>
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {row.country || '—'}
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {row.ip_family || '未测'}
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">{row.protocol}</td>
      <td className="px-3 py-2">
        <Badge tone={HEALTH_TONES[row.health_state] ?? 'neutral'}>
          {HEALTH_LABELS[row.health_state] ?? row.health_state}
        </Badge>
      </td>
    </tr>
  );
}

/**
 * Read-only view of the nodes an entry would route to right now. The server
 * computes the list per request (filter ∧ health ∧ engine outbounds); nothing
 * is scheduled or cached here, so 刷新 simply asks again.
 */
export function EntryCandidatesDrawer({
  entry,
  onClose,
}: {
  entry: Entry;
  onClose: () => void;
}) {
  const titleId = useId();
  useEscapeKey(onClose);

  const query = useQuery(candidatesQueryOptions(entry.id));
  const data = query.data;
  const items = data?.items ?? [];
  const missing = data?.missing_outbound ?? [];
  const computedMode = data?.mode ?? entry.mode;

  return (
    <div className="fixed inset-0 z-40">
      <div
        className="absolute inset-0 bg-text/30"
        aria-hidden="true"
        onClick={onClose}
      />
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="absolute inset-y-0 right-0 z-10 flex w-full max-w-xl flex-col border-l border-border bg-surface shadow-xl"
      >
        <header className="flex items-start justify-between gap-3 border-b border-border px-5 py-4">
          <div className="min-w-0">
            <h2 id={titleId} className="text-lg font-semibold">
              候选节点 · {entry.name}
            </h2>
            <p className="mt-1 truncate font-mono text-xs text-text-muted">
              {entry.listen_host}:{entry.port} · 模式 {computedMode}
            </p>
          </div>
          <div className="flex shrink-0 items-center gap-2">
            <Button
              onClick={() => void query.refetch()}
              disabled={query.isFetching}
              aria-label="重新计算候选"
            >
              {query.isFetching ? '计算中…' : '刷新'}
            </Button>
            <Button variant="ghost" onClick={onClose} aria-label="关闭候选面板">
              关闭
            </Button>
          </div>
        </header>

        <div className="flex-1 space-y-4 overflow-y-auto px-5 py-4">
          <p className="text-xs text-text-muted">
            候选在服务端按请求现算（过滤 ∧ 健康 ∧ 引擎现有出站），不缓存、不定时刷新；这里显示的是本次计算的结果。
          </p>

          {query.isPending ? (
            <p role="status" className="text-sm text-text-muted">
              计算中…
            </p>
          ) : null}

          {query.isError ? (
            <div className="space-y-2">
              <ErrorBanner
                message={`计算候选失败：${apiErrorMessage(query.error)}`}
              />
              <Button onClick={() => void query.refetch()}>重试</Button>
            </div>
          ) : null}

          {data ? (
            <>
              <div className="flex flex-wrap items-center gap-2 text-sm">
                <Badge tone={items.length > 0 ? 'success' : 'warning'}>
                  当前候选 {items.length} 个
                </Badge>
                {missing.length > 0 ? (
                  <Badge tone="warning">未进引擎 {missing.length} 个</Badge>
                ) : null}
                <span className="text-xs text-text-muted">
                  计算于 {formatTimestamp(data.generated_at)}
                </span>
              </div>

              {!data.engine_checked && (computedMode === 'random' || computedMode === 'sticky') ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  运行时的出站视图不可用：下面的列表只按过滤条件与健康状态计算，拨号时还可能被引擎拒掉。
                </p>
              ) : null}

              {missing.length > 0 ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  这 {missing.length} 个节点符合过滤与健康条件，但当前引擎里没有它们的出站，暂时拨不通；等下一次引擎重建后才进入候选：
                  <span className="ml-1 font-mono break-all">
                    {missing.join('、')}
                  </span>
                </p>
              ) : null}

              {computedMode === 'random' || computedMode === 'sticky' ? (
                items.length === 0 ? (
                  <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                    当前没有可用候选：可能节点都还没测过速、都超过延迟上限、被国家或 IP 版本条件排除，或全部落在上面那批「未进引擎」里。
                  </p>
                ) : (
                  <div className="overflow-x-auto rounded-md border border-border">
                    <table
                      className="w-full border-collapse text-left text-sm"
                      aria-label="当前候选节点"
                    >
                      <thead className="bg-surface-muted text-xs uppercase text-text-muted">
                        <tr>
                          <th scope="col" className="px-3 py-2 font-medium">
                            延迟
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            节点
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            国家
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            出口 IP
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            协议
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            健康
                          </th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border">
                        {items.map((row) => (
                          <CandidateRow key={row.node_key} row={row} />
                        ))}
                      </tbody>
                    </table>
                  </div>
                )
              ) : null}

              {computedMode === 'specify' ? (
                <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                  specify 模式不使用过滤候选：出口由每个账号自己的目标（节点或链路）决定。到「账号」里给账号选目标即可钉住出口。
                </p>
              ) : null}

              {computedMode === 'chain' ? (
                <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                  chain 模式由链路
                  {entry.chain_id != null ? ` #${entry.chain_id} ` : ' '}
                  决定出口；节点候选请看链路的候选列表（链路页）。
                </p>
              ) : null}
            </>
          ) : null}
        </div>
      </div>
    </div>
  );
}
