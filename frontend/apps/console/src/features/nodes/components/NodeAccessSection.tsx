import { useQuery } from '@tanstack/react-query';
import { Badge, StatusBadge, type BadgeTone } from '@proxy-pool/ui';
import type { ReactNode } from 'react';
import { formatTimestamp } from '../../../shared/format/format';
import {
  describeApiError,
  isNotFoundError,
  type NodeAccessCandidate,
  type NodeAccessPath,
  type NodeAccessView,
} from '../api';
import type { NodeRow } from '../model';
import { nodeAccessQueryOptions } from '../queries';

/**
 * Chinese labels for NodeAccessView.state. Keep in sync with the API enum
 * (optimized / direct / unmeasured / unavailable / disabled).
 */
export const NODE_ACCESS_STATE_LABELS: Record<string, string> = {
  optimized: '已优化',
  direct: '直连',
  unmeasured: '未测',
  unavailable: '不可用',
  disabled: '已停用',
};

const NODE_ACCESS_STATE_TONES: Record<string, BadgeTone> = {
  optimized: 'success',
  direct: 'info',
  unmeasured: 'neutral',
  unavailable: 'danger',
  disabled: 'neutral',
};

/**
 * Why the current path is what it is. Every reason_code in the API contract is
 * covered; an unknown code falls back to the raw code instead of guessing.
 * The wording keeps "never probed", "unavailable" and "not switched (yet)"
 * distinct.
 */
export const NODE_ACCESS_REASON_LABELS: Record<string, string> = {
  transit_faster: '中转快于直连，已切换到中转路径',
  direct_faster: '直连快于中转，当前使用直连',
  direct_unmeasured: '直连尚未测量',
  transit_unmeasured: '中转候选尚未测量，暂用直连',
  within_tolerance_or_dwell: '收益仍在容差或驻留期内，暂不切换',
  direct_unavailable: '直连不可用，经中转访问',
  landing_unavailable: '落地节点直连不可用且无可用中转路径',
  no_usable_path: '暂无可用路径',
  pending_engine: '引擎构建中，候选出站尚未就绪',
  not_demanded: '尚未被普通端口或指定端口使用，保持直连',
  no_candidates: '尚未生成可用的自动优化候选路径',
  cap_exceeded: '受管自动优化链数量已达上限，暂保持直连',
  budget_exhausted: '中转出站预算不足，暂保持直连',
  disabled: '节点已停用，不参与自动路径优化',
};

function stateLabel(state: string): string {
  return NODE_ACCESS_STATE_LABELS[state] ?? state;
}

function stateTone(state: string): BadgeTone {
  return NODE_ACCESS_STATE_TONES[state] ?? 'neutral';
}

function reasonLabel(reason: string): string {
  return NODE_ACCESS_REASON_LABELS[reason] ?? reason;
}

function fullPathText(hops: readonly string[]): string {
  return hops.length > 0 ? hops.join(' → ') : '—';
}

/**
 * End-to-end latency for comparison: EWMA when positive, otherwise the last
 * measured latency. A missing/zero sample is "not measured", never 0 ms.
 */
export function accessPathLatencyMs(
  path: NodeAccessPath | null | undefined,
): number | null {
  if (!path) return null;
  if ((path.sample_count ?? 0) <= 0) return null;
  if (path.state === 'down') return null;
  const ewma = path.ewma_ms;
  if (typeof ewma === 'number' && Number.isFinite(ewma) && ewma > 0) return ewma;
  const latency = path.latency_ms;
  if (typeof latency === 'number' && Number.isFinite(latency) && latency > 0) {
    return latency;
  }
  return null;
}

function formatMs(value: number): string {
  return `${Math.round(value)} ms`;
}

/**
 * The path a new connection would use, taken verbatim from the server's
 * `current` selection (prefix → landing). A direct selection reads "直连落地";
 * without a current path the state explains why.
 */
function currentPathText(view: NodeAccessView): string {
  const current = view.current;
  if (current) {
    const prefix = current.prefix ?? [];
    if (current.direct || prefix.length === 0) return '直连落地';
    const hops = current.hops ?? [];
    const landing = hops.length > 0 ? hops[hops.length - 1] : '落地节点';
    return `${prefix.join(' → ')} → ${landing}`;
  }
  switch (view.state) {
    case 'direct':
      return '直连落地';
    case 'disabled':
      return '已停用';
    case 'unavailable':
      return '不可用：无可用路径';
    case 'unmeasured':
      return '未测量（仍按直连）';
    default:
      return '暂无当前路径';
  }
}

function directLatencyText(view: NodeAccessView): string {
  const direct = view.direct;
  if (!direct) return view.state === 'unavailable' ? '直连不可用' : '未测';
  if (direct.state === 'down') return '直连不可用';
  const latency = accessPathLatencyMs(direct);
  return latency === null ? '未测' : formatMs(latency);
}

function currentLatencyText(view: NodeAccessView): string {
  const current = view.current;
  if (!current) {
    if (view.state === 'unavailable') return '不可用';
    return '未测';
  }
  if (current.state === 'down') return '不可用';
  const latency = accessPathLatencyMs(current);
  return latency === null ? '未测' : formatMs(latency);
}

function checkedAtText(path: NodeAccessPath | null | undefined): string {
  return path?.checked_at ? formatTimestamp(path.checked_at) : '未测';
}

/**
 * Gain = direct baseline minus the current path, computed by the backend from
 * same-scope end-to-end samples. Only a positive value is a saving; a missing
 * one is "no comparable data" (never a made-up 0 or "fastest").
 */
function gainText(view: NodeAccessView): string {
  const gain = view.gain_ms;
  if (typeof gain !== 'number' || !Number.isFinite(gain)) return '暂无可比数据';
  if (gain > 0) {
    const percent = view.gain_percent;
    const pct =
      typeof percent === 'number' && Number.isFinite(percent)
        ? ` · ${Math.round(percent)}%`
        : '';
    return `节省 ${Math.round(gain)} ms${pct}`;
  }
  if (gain < 0) return `当前路径更慢 ${Math.round(-gain)} ms`;
  return '与直连持平';
}

function gainToneClass(view: NodeAccessView): string {
  const gain = view.gain_ms;
  if (typeof gain !== 'number' || !Number.isFinite(gain)) return 'text-text-muted';
  if (gain > 0) return 'text-success';
  if (gain < 0) return 'text-warning';
  return 'text-text';
}

function candidateLatencyText(health: NodeAccessCandidate['health']): string {
  if ((health.sample_count ?? 0) <= 0) return '未测';
  const parts: string[] = [];
  if (typeof health.ewma_ms === 'number' && health.ewma_ms > 0) {
    parts.push(`EWMA ${Math.round(health.ewma_ms)} ms`);
  }
  if (typeof health.p95_ms === 'number' && health.p95_ms > 0) {
    parts.push(`P95 ${Math.round(health.p95_ms)} ms`);
  }
  if (
    parts.length === 0 &&
    typeof health.latency_ms === 'number' &&
    health.latency_ms > 0
  ) {
    parts.push(formatMs(health.latency_ms));
  }
  return parts.length > 0 ? parts.join(' · ') : '未测';
}

function candidateSuccessRateText(health: NodeAccessCandidate['health']): string {
  const success = health.success_count ?? 0;
  const failure = health.failure_count ?? 0;
  const total = success + failure;
  if (total <= 0) return '未测';
  return `${Math.round((success / total) * 100)}%`;
}

function candidateCheckedAtText(health: NodeAccessCandidate['health']): string {
  return health.checked_at ? formatTimestamp(health.checked_at) : '未测';
}

function CandidateRow({ candidate }: { candidate: NodeAccessCandidate }) {
  const selected = candidate.selected === true;
  const hops = candidate.hops ?? [];
  const health = candidate.health;
  return (
    <li
      data-access-candidate={candidate.path_key}
      data-selected={selected ? 'true' : 'false'}
      className={
        selected
          ? 'rounded-md border border-success/50 bg-success/5 p-2'
          : 'rounded-md border border-border bg-surface-muted/40 p-2'
      }
    >
      <div className="flex flex-wrap items-center gap-1.5">
        <code className="break-all font-mono text-xs text-text">{fullPathText(hops)}</code>
        {selected ? (
          <Badge tone="success" data-access-selected="true">
            当前选中
          </Badge>
        ) : null}
        <StatusBadge status={health.state} />
        {candidate.active === false ? <Badge tone="neutral">未启用</Badge> : null}
        {health.stale ? <Badge tone="warning">数据过期</Badge> : null}
      </div>
      <dl className="mt-1 grid gap-x-4 gap-y-0.5 text-[11px] text-text-muted sm:grid-cols-2">
        <div>
          <dt className="inline">延迟：</dt>
          <dd className="inline font-mono text-text">{candidateLatencyText(health)}</dd>
        </div>
        <div>
          <dt className="inline">成功率：</dt>
          <dd className="inline font-mono text-text">
            {candidateSuccessRateText(health)}
          </dd>
        </div>
        <div>
          <dt className="inline">测量时间：</dt>
          <dd className="inline">{candidateCheckedAtText(health)}</dd>
        </div>
      </dl>
    </li>
  );
}

function detailRow(label: string, children: ReactNode) {
  return (
    <div className="grid grid-cols-[7.5rem_1fr] gap-2 py-1">
      <dt className="text-text-muted">{label}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </div>
  );
}

function AccessView({ view }: { view: NodeAccessView }) {
  const reason = view.reason_code ?? '';
  const reasonText = reasonLabel(reason);
  const detail = (view.detail ?? '').trim();
  // The server detail is usually a more specific Chinese sentence (it names
  // the transit prefix); show it when it adds something over the mapped label.
  const showDetail = detail !== '' && detail !== reasonText;
  const current = view.current ?? null;
  const direct = view.direct ?? null;
  const candidates = view.candidates ?? [];
  const chainText =
    typeof view.chain_id === 'number'
      ? `#${view.chain_id}（${view.chain_enabled ? '已启用' : '已停用'}）`
      : view.managed
        ? '已创建（未启用）'
        : '未创建';

  return (
    <div className="space-y-3">
      <div>
        <div className="flex flex-wrap items-center gap-2">
          <Badge
            tone={stateTone(view.state)}
            data-access-state={view.state}
            data-testid="node-access-state"
          >
            {stateLabel(view.state)}
          </Badge>
          <span
            className="text-xs text-text"
            data-access-reason={reason}
            data-testid="node-access-reason"
          >
            {reasonText}
          </span>
        </div>
        {showDetail ? (
          <p className="mt-1 text-xs text-text-muted" data-testid="node-access-detail">
            {detail}
          </p>
        ) : null}
      </div>

      <dl className="divide-y divide-border text-xs">
        {detailRow(
          '当前新连接路径',
          <code className="break-all font-mono text-text" data-testid="node-access-current-path">
            {currentPathText(view)}
          </code>,
        )}
        {detailRow(
          '直连延迟',
          <>
            <span className="font-mono text-text" data-testid="node-access-direct-latency">
              {directLatencyText(view)}
            </span>
            <span className="ml-2 text-[11px] text-text-muted">
              测量时间：{checkedAtText(direct)}
            </span>
          </>,
        )}
        {detailRow(
          '当前路径延迟',
          <>
            <span className="font-mono text-text" data-testid="node-access-current-latency">
              {currentLatencyText(view)}
            </span>
            <span className="ml-2 text-[11px] text-text-muted">
              测量时间：{checkedAtText(current)}
            </span>
          </>,
        )}
        {detailRow(
          '收益（直连 vs 当前）',
          <span
            className={`font-mono ${gainToneClass(view)}`}
            data-testid="node-access-gain"
          >
            {gainText(view)}
          </span>,
        )}
        {detailRow('自动优化链', <span>{chainText}</span>)}
        {detailRow(
          '候选刷新',
          <span>
            {view.candidates_updated_at
              ? formatTimestamp(view.candidates_updated_at)
              : '尚未刷新'}
          </span>,
        )}
      </dl>

      <div>
        <h4 className="mb-1 text-xs font-medium">
          候选路径
          <span className="ml-2 font-normal text-text-muted">共 {candidates.length} 条</span>
        </h4>
        {candidates.length === 0 ? (
          <p className="rounded-md border border-dashed border-border p-2 text-xs text-text-muted">
            暂无候选路径。
          </p>
        ) : (
          <ul className="space-y-1.5">
            {candidates.map((candidate, index) => (
              <CandidateRow
                key={candidate.path_key || `slot-${candidate.slot}-${index}`}
                candidate={candidate}
              />
            ))}
          </ul>
        )}
        <p className="mt-1 text-[11px] text-text-muted">
          当前路径取自服务端选路状态（含驻留/容差），不按候选最小值推算；候选延迟为端到端探测结果。
        </p>
      </div>
    </div>
  );
}

/**
 * Automatic path optimization for ordinary ports: the program probes and
 * switches the transit prefix for the landing node this port selected, so no
 * explicit chain is required. The landing node itself never changes.
 */
export function NodeAccessSection({ node }: { node: NodeRow }) {
  const accessQuery = useQuery(nodeAccessQueryOptions(node.key));

  let body: ReactNode;
  if (accessQuery.isPending) {
    body = (
      <p role="status" className="text-sm text-text-muted">
        自动路径优化加载中…
      </p>
    );
  } else if (accessQuery.isError) {
    const notFound = isNotFoundError(accessQuery.error);
    body = (
      <div className="space-y-2 text-sm text-danger">
        <p role="alert">
          {notFound
            ? '节点不存在或已被移除，无法读取自动路径优化状态。'
            : `加载自动路径优化失败：${describeApiError(accessQuery.error)}`}
        </p>
        <button
          type="button"
          onClick={() => void accessQuery.refetch()}
          className="rounded-sm border border-border px-2 py-1 text-xs text-text hover:bg-surface-muted"
        >
          重试
        </button>
      </div>
    );
  } else {
    body = <AccessView view={accessQuery.data} />;
  }

  return (
    <section aria-label="自动路径优化" data-testid="node-access-section">
      <div className="mb-2">
        <h3 className="text-sm font-medium">自动路径优化</h3>
        <p className="mt-1 text-xs text-text-muted">
          普通端口按落地节点自动选择路径，程序负责探测与切换，无需创建链路；落地固定。
        </p>
      </div>
      {body}
    </section>
  );
}
