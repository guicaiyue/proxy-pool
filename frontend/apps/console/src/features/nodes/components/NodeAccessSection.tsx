import {
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { Badge, StatusBadge, type BadgeTone } from '@proxy-pool/ui';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { formatTimestamp } from '../../../shared/format/format';
import {
  isTerminalOperationState,
  operationQueryOptions,
} from '../../../shared/operations';
import {
  describeApiError,
  isNotFoundError,
  measureNodeAccess,
  type NodeAccessCandidate,
  type NodeAccessPath,
  type NodeAccessView,
} from '../api';
import type { NodeRow } from '../model';
import {
  nodeAccessQueryOptions,
  refreshAfterNodeAccessMeasure,
} from '../queries';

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
  direct_within_limit: '直连已满足所有匹配端口的延迟上限，无需探索中转',
  queued: '已进入后台探索队列，等待测量名额',
  backoff: '中转探索处于无收益退避期，暂时保持当前路径',
  no_source: '节点没有可用来源或配置无效，不参与自动路径探索',
};

/**
 * Why the landing is still waiting instead of settled (NodeAccessView
 * waiting_reason). A null/omitted value means the current result is settled;
 * unknown values fall back to the raw code.
 */
export const NODE_ACCESS_WAITING_LABELS: Record<string, string> = {
  capacity: '受管链容量不足',
  budget: '出站预算不足',
  backoff: '无收益退避中',
  measurement: '等待测量',
  dwell: '驻留期保持当前路径',
  pending_engine: '引擎构建中',
  no_source: '无可用来源',
  queued: '排队等待探索名额',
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

export function waitingReasonLabel(reason: string): string {
  return NODE_ACCESS_WAITING_LABELS[reason] ?? reason;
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
  // A stale result is no longer valid evidence: never present its old gain as
  // a current prediction. Re-measuring recomputes it.
  if (view.stale) return '上次结果已失效，重测后重新计算';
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
  if (view.stale) return 'text-warning';
  const gain = view.gain_ms;
  if (typeof gain !== 'number' || !Number.isFinite(gain)) return 'text-text-muted';
  if (gain > 0) return 'text-success';
  if (gain < 0) return 'text-warning';
  return 'text-text';
}

function waitingDetailText(view: NodeAccessView): string {
  const waiting = view.waiting_reason ?? null;
  if (!waiting) return '';
  const detail = (view.waiting_detail ?? '').trim();
  if (detail !== '') return detail;
  return waitingReasonLabel(waiting);
}

/**
 * Fastest fresh transit candidate sample is informational only. It never
 * grants admission or a gain while the current path is unmeasured/stale, so
 * the text says so explicitly and reports "未测" when nothing was measured.
 */
function transitBestText(view: NodeAccessView): string {
  const measured = view.transit_measured ?? 0;
  const best = view.transit_best_ms;
  if (
    measured > 0 &&
    typeof best === 'number' &&
    Number.isFinite(best) &&
    best > 0
  ) {
    return `${Math.round(best)} ms（已测 ${measured} 条中转候选）`;
  }
  return `未测（已测 ${measured} 条中转候选）`;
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
  const waitingReason = view.waiting_reason ?? null;
  const waitingDetail = waitingDetailText(view);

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
        {view.stale ? (
          <p
            role="status"
            data-testid="node-access-stale"
            className="mt-1 rounded-md border border-warning/40 bg-warning/10 px-2 py-1 text-xs text-warning"
          >
            上次测量结果已失效（超过有效期或已标记过期）：当前显示的延迟与收益不再作为有效证据，请重新测路径。
          </p>
        ) : null}
        {waitingReason ? (
          <p
            role="status"
            data-testid="node-access-waiting"
            className="mt-1 rounded-md border border-info/40 bg-info/10 px-2 py-1 text-xs text-text"
          >
            <span className="font-medium">
              等待：{waitingReasonLabel(waitingReason)}
            </span>
            <span className="ml-1 font-mono text-[11px] text-text-muted">
              {waitingReason}
            </span>
            {waitingDetail ? (
              <span className="ml-1 text-text-muted">{waitingDetail}</span>
            ) : null}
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
          '直连基线（实测）',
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
          '当前路径测量时间',
          <span data-testid="node-access-measured-at">
            {view.measured_at ? formatTimestamp(view.measured_at) : '未测'}
          </span>,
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
        {detailRow(
          '上次尝试测量',
          <span data-testid="node-access-last-attempt">
            {view.last_attempt_at
              ? formatTimestamp(view.last_attempt_at)
              : '尚未进入探索批次'}
          </span>,
        )}
        {detailRow(
          '排队 / 未测候选',
          <span>
            <span data-testid="node-access-queued-count">
              {view.queued_count ?? 0}
            </span>{' '}
            个落地节点在探索队列 ·{' '}
            <span data-testid="node-access-untested-count">
              {view.untested_count ?? 0}
            </span>{' '}
            条当前链候选尚未测
          </span>,
        )}
        {detailRow(
          '中转候选最佳（仅供参考）',
          <>
            <span
              className="font-mono text-text"
              data-testid="node-access-transit-best"
            >
              {transitBestText(view)}
            </span>
            <span className="ml-2 text-[11px] text-text-muted">
              仅信息展示，不构成收益或准入
            </span>
          </>,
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
type MeasureNotice = {
  tone: 'info' | 'success' | 'error';
  message: string;
};

function measureTerminalNotice(operation: {
  state: string;
  result: Record<string, unknown> | null;
  error: { code: string; detail: string } | null;
}): MeasureNotice {
  if (operation.state === 'succeeded') {
    const result =
      operation.result && typeof operation.result === 'object'
        ? operation.result
        : null;
    const waiting =
      typeof result?.waiting_reason === 'string' && result.waiting_reason !== ''
        ? result.waiting_reason
        : '';
    const probed = result?.probed === true;
    return {
      tone: waiting ? 'info' : 'success',
      message: waiting
        ? `测路径已完成，当前仍在等待：${waitingReasonLabel(waiting)}`
        : probed
          ? '测路径已完成，已刷新当前路径测量。'
          : '测路径已完成。',
    };
  }
  if (operation.state === 'failed') {
    return {
      tone: 'error',
      message: `测路径失败：${
        operation.error?.detail ?? operation.error?.code ?? '未知错误'
      }`,
    };
  }
  return { tone: 'info', message: '测路径任务已取消。' };
}

export function NodeAccessSection({ node }: { node: NodeRow }) {
  const queryClient = useQueryClient();
  const accessQuery = useQuery(nodeAccessQueryOptions(node.key));
  const [operationId, setOperationId] = useState<string | null>(null);
  const settledOperationRef = useRef<string | null>(null);
  const [mutationNotice, setMutationNotice] = useState<MeasureNotice | null>(
    null,
  );
  const measureMutation = useMutation({
    mutationFn: () => measureNodeAccess(node.key),
    onSuccess: (operation) => {
      setMutationNotice({
        tone: 'info',
        message: `已提交测路径任务（${operation.id}），等待后台执行…`,
      });
      setOperationId(operation.id);
    },
    onError: (error) => {
      setMutationNotice({
        tone: 'error',
        message: `发起测路径失败：${describeApiError(error)}`,
      });
    },
  });
  const operationQuery = useQuery(operationQueryOptions(operationId));

  useEffect(() => {
    if (!operationId) return;
    const operation = operationQuery.data;
    if (!operation || operation.id !== operationId) return;
    if (!isTerminalOperationState(operation.state)) return;
    if (settledOperationRef.current === operation.id) return;
    settledOperationRef.current = operation.id;
    if (operation.state === 'succeeded') {
      void refreshAfterNodeAccessMeasure(queryClient, node.key);
    }
  }, [operationId, operationQuery.data, node.key, queryClient]);

  const operation =
    operationId && operationQuery.data?.id === operationId
      ? operationQuery.data
      : undefined;
  const terminalNotice =
    operation && isTerminalOperationState(operation.state)
      ? measureTerminalNotice(operation)
      : null;
  const operationErrorNotice =
    operationId && operationQuery.isError
      ? {
          tone: 'error' as const,
          message: `读取测路径进度失败：${describeApiError(operationQuery.error)}`,
        }
      : null;
  const notice = terminalNotice ?? operationErrorNotice ?? mutationNotice;
  const operationRunning =
    operationId != null &&
    !operationQuery.isError &&
    !isTerminalOperationState(operationQuery.data?.state);
  const measuring = measureMutation.isPending || operationRunning;

  function handleMeasure(): void {
    setMutationNotice(null);
    setOperationId(null);
    settledOperationRef.current = null;
    measureMutation.mutate();
  }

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
      <div className="mb-2 flex items-start justify-between gap-2">
        <div>
          <h3 className="text-sm font-medium">自动路径优化</h3>
          <p className="mt-1 text-xs text-text-muted">
            普通端口按落地节点自动选择路径，程序负责探测与切换，无需创建链路；落地固定。
          </p>
        </div>
        <button
          type="button"
          onClick={handleMeasure}
          disabled={node.disabled || measuring}
          aria-label="立即测路径"
          data-testid="node-access-measure-button"
          title={
            node.disabled
              ? '节点已停用，不参与自动路径优化'
              : '提高该节点在后台探索队列中的优先级并立即测一次路径'
          }
          className="shrink-0 whitespace-nowrap rounded-md border border-border bg-surface px-2.5 py-1 text-xs font-medium text-text hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-50"
        >
          {measuring ? '测路径中…' : '立即测路径'}
        </button>
      </div>
      {notice ? (
        <p
          role={notice.tone === 'error' ? 'alert' : 'status'}
          data-testid="node-access-measure-notice"
          className={`mb-2 text-xs ${
            notice.tone === 'error'
              ? 'text-danger'
              : notice.tone === 'success'
                ? 'text-success'
                : 'text-text-muted'
          }`}
        >
          {notice.message}
        </p>
      ) : null}
      {body}
    </section>
  );
}
