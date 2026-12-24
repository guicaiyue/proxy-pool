import { useEffect, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Badge, type BadgeTone } from '@proxy-pool/ui';
import { formatTimestamp } from '../../../shared/format/format';
import {
  checkNodeReachability,
  describeApiError,
  isServiceUnavailableError,
  type Operation,
  type ReachabilityItem,
  type ReachabilityStatus,
} from '../api';
import { isTerminalOperationState, type NodeRow } from '../model';
import {
  nodeQueryKeys,
  nodeReachabilityQueryOptions,
  operationQueryOptions,
} from '../queries';

/** Server result cache TTL; older rows are marked stale and worth re-testing. */
const REACHABILITY_TTL_MS = 600_000;

const STATUS_LABELS: Record<ReachabilityStatus, string> = {
  pass: '符合预期',
  warn: '响应待确认',
  fail: '失败',
  challenge: '遇到挑战',
  unknown: '未知',
};

const STATUS_TONES: Record<ReachabilityStatus, BadgeTone> = {
  pass: 'success',
  warn: 'info',
  fail: 'danger',
  challenge: 'warning',
  unknown: 'neutral',
};

const STATUS_ORDER: ReachabilityStatus[] = [
  'pass',
  'warn',
  'fail',
  'challenge',
  'unknown',
];

const PRIMARY_BUTTON =
  'rounded-md border border-primary bg-primary px-3 py-1.5 text-xs font-medium text-primary-contrast hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50';
const SECONDARY_BUTTON =
  'rounded-md border border-border bg-surface px-3 py-1.5 text-xs font-medium text-text hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-50';

export function ReachabilityStatusBadge({ status }: { status: ReachabilityStatus }) {
  return (
    <Badge tone={STATUS_TONES[status]} data-reachability-status={status}>
      {STATUS_LABELS[status]}
    </Badge>
  );
}

function statusCounts(items: readonly ReachabilityItem[]): [string, number][] {
  const counts = new Map<ReachabilityStatus, number>();
  for (const item of items) {
    counts.set(item.status, (counts.get(item.status) ?? 0) + 1);
  }
  return STATUS_ORDER.filter((status) => (counts.get(status) ?? 0) > 0).map(
    (status) => [STATUS_LABELS[status], counts.get(status) ?? 0],
  );
}

function isExpired(checkedAt: string): boolean {
  const time = new Date(checkedAt).getTime();
  if (Number.isNaN(time)) return false;
  return Date.now() - time > REACHABILITY_TTL_MS;
}

function latencyText(latencyMs: number | null): string {
  return typeof latencyMs === 'number' && Number.isFinite(latencyMs)
    ? `${Math.round(latencyMs)} ms`
    : '—';
}

function httpText(status: number | null): string {
  return typeof status === 'number' && Number.isFinite(status) ? String(status) : '—';
}

function ReachabilityResult({ items }: { items: readonly ReachabilityItem[] }) {
  return (
    <div className="space-y-2">
      <p className="text-xs text-text-muted">
        共 {items.length} 项
        {statusCounts(items).map(([label, count]) => ` · ${label} ${count}`).join('')}
      </p>
      <div className="overflow-x-auto rounded-md border border-border">
        <table className="w-full border-collapse text-left text-xs">
          <thead className="bg-surface-muted text-text-muted">
            <tr>
              <th scope="col" className="px-2 py-1.5 font-medium">
                服务
              </th>
              <th scope="col" className="px-2 py-1.5 font-medium">
                结果
              </th>
              <th scope="col" className="px-2 py-1.5 text-right font-medium">
                HTTP
              </th>
              <th scope="col" className="px-2 py-1.5 text-right font-medium">
                延迟
              </th>
              <th scope="col" className="px-2 py-1.5 font-medium">
                说明
              </th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border">
            {items.map((item) => (
              <tr key={item.target} data-target={item.target} title={item.cf_ray ?? undefined}>
                <td className="px-2 py-1.5 align-top">
                  <div className="font-medium">{item.name || item.target}</div>
                  <div className="font-mono text-[11px] text-text-muted">{item.target}</div>
                </td>
                <td className="px-2 py-1.5 align-top">
                  <ReachabilityStatusBadge status={item.status} />
                </td>
                <td className="px-2 py-1.5 text-right align-top font-mono">
                  {httpText(item.http_status)}
                </td>
                <td className="px-2 py-1.5 text-right align-top font-mono">
                  {latencyText(item.latency_ms)}
                </td>
                <td className="px-2 py-1.5 align-top">
                  <div className="break-words">{item.message || '—'}</div>
                  <details className="mt-0.5 text-[11px] text-text-muted">
                    <summary className="cursor-pointer select-none">详情</summary>
                    <div className="mt-1 space-y-0.5">
                      <div>
                        cf-ray：
                        <span className="font-mono">{item.cf_ray ?? '—'}</span>
                      </div>
                      <div>
                        目标标识：<span className="font-mono">{item.target}</span>
                      </div>
                    </div>
                  </details>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/**
 * On-demand AI-entry reachability for one node. Only the egress→entry path is
 * probed anonymously: a passing row says nothing about accounts, API keys,
 * plans or model permissions, and the result never feeds health or routing.
 */
export function NodeReachabilitySection({ node }: { node: NodeRow }) {
  const queryClient = useQueryClient();
  const reachabilityQuery = useQuery(nodeReachabilityQueryOptions(node.key));
  const [active, setActive] = useState<{ id: string } | null>(null);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const handledRef = useRef<string | null>(null);

  const checkMutation = useMutation({
    mutationFn: (force: boolean) => checkNodeReachability(node.key, force),
    onMutate: () => {
      setSubmitError(null);
      setActive(null);
      handledRef.current = null;
    },
    onSuccess: (operation) => setActive({ id: operation.id }),
    onError: (error) => {
      setSubmitError(
        isServiceUnavailableError(error)
          ? '本机检测条件不足：引擎未就绪或该节点没有可用出站，无法发起检测。这不代表四家 AI 入口不可访问。'
          : `提交检测失败：${describeApiError(error)}`,
      );
    },
  });

  const operationQuery = useQuery({
    ...operationQueryOptions(active?.id ?? ''),
    enabled: active !== null,
  });

  useEffect(() => {
    if (!active || !operationQuery.data) return;
    const operation = operationQuery.data;
    if (!isTerminalOperationState(operation.state)) return;
    if (handledRef.current === active.id) return;
    handledRef.current = active.id;
    if (operation.state === 'succeeded') {
      void queryClient.invalidateQueries({
        queryKey: nodeQueryKeys.reachability(node.key),
      });
    }
    // A failed attempt is reported from the operation itself (below) so the
    // last valid result and its timestamp stay on screen untouched.
  }, [active, node.key, operationQuery.data, queryClient]);

  const operation: Operation | undefined = operationQuery.data;
  const result = reachabilityQuery.data ?? null;
  const queryUnavailable =
    reachabilityQuery.isError && isServiceUnavailableError(reachabilityQuery.error);
  const queryFailed = reachabilityQuery.isError && !queryUnavailable;
  const operationFailedToLoad = operationQuery.isError;
  const running =
    checkMutation.isPending ||
    (active !== null &&
      !operationFailedToLoad &&
      (operation === undefined || !isTerminalOperationState(operation.state)));

  let terminalMessage: string | null = null;
  if (active && operation && isTerminalOperationState(operation.state)) {
    if (operation.state === 'succeeded') {
      terminalMessage = '检测完成，已刷新结果。';
    } else if (operation.state === 'canceled') {
      terminalMessage = '检测已取消，保留上次结果。';
    }
  }

  const disabledReason = node.disabled
    ? '节点已停用，无法发起检测；下方保留上次检测结果，启用后可重新检测。'
    : null;
  const expired = result ? isExpired(result.checked_at) : false;
  // Exit IP / routed country changed after the check: the stored result is
  // still returned (200) but no longer describes the current egress.
  const stale = result?.stale === true;
  const operationError =
    active && operation && operation.state === 'failed'
      ? `本次检测失败：${operation.error?.detail || operation.error?.code || '未返回错误详情'}`
      : null;
  const operationLoadError = operationQuery.isError
    ? `读取检测进度失败：${describeApiError(operationQuery.error)}`
    : null;
  const notice =
    operationError ?? submitError ?? operationLoadError ?? terminalMessage;
  const noticeIsError = Boolean(operationError ?? submitError ?? operationLoadError);

  return (
    <section aria-label="AI 入口可达性">
      <div className="mb-2 flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0">
          <h3 className="text-sm font-medium">AI 入口可达性</h3>
          <p className="mt-1 text-xs text-text-muted">
            经该节点出口匿名请求 OpenAI、Anthropic、Gemini、Grok 的公开入口，只验证「出口 →
            入口」是否可达，不代表账号、API Key、套餐或模型权限可用；结果不写入健康、画像或选路。
          </p>
        </div>
        <div className="flex shrink-0 flex-wrap gap-1.5">
          <button
            type="button"
            onClick={() => checkMutation.mutate(false)}
            disabled={running || node.disabled}
            className={PRIMARY_BUTTON}
          >
            {running ? '检测中…' : '检测 AI 入口'}
          </button>
          {result ? (
            <button
              type="button"
              onClick={() => checkMutation.mutate(true)}
              disabled={running || node.disabled}
              title="忽略 600 秒结果缓存，重新发起一次真实检测"
              className={SECONDARY_BUTTON}
            >
              强制重测
            </button>
          ) : null}
        </div>
      </div>

      {disabledReason ? (
        <p
          role="status"
          className="mb-2 rounded-md border border-border bg-surface-muted px-3 py-2 text-xs text-text-muted"
        >
          {disabledReason}
        </p>
      ) : null}

      {notice ? (
        <p
          role={noticeIsError ? 'alert' : 'status'}
          className={
            noticeIsError
              ? 'mb-2 text-xs text-danger'
              : 'mb-2 text-xs text-info'
          }
        >
          {notice}
        </p>
      ) : null}

      {running ? (
        <p role="status" className="mb-2 text-xs text-text-muted">
          检测进行中…
        </p>
      ) : null}

      {queryUnavailable ? (
        <p
          role="alert"
          className="mb-2 rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning"
        >
          本机检测服务不可用：引擎未就绪或缺少该节点的可用出站，暂时无法获取检测结果。这属于本地条件不足，不代表四家 AI
          入口不可访问。
        </p>
      ) : queryFailed ? (
        <div className="mb-2 space-y-2 text-xs text-danger">
          <p role="alert">加载检测结果失败：{describeApiError(reachabilityQuery.error)}</p>
          <button
            type="button"
            onClick={() => void reachabilityQuery.refetch()}
            className={SECONDARY_BUTTON}
          >
            重试
          </button>
        </div>
      ) : null}

      {reachabilityQuery.isPending ? (
        <p role="status" className="text-sm text-text-muted">
          正在加载 AI 入口检测结果…
        </p>
      ) : result ? (
        <div className="space-y-2">
          {stale ? (
            <p
              role="alert"
              title={result.stale_reason ? `stale_reason=${result.stale_reason}` : undefined}
              className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning"
            >
              出口信息已变化（上次检测时的出口已不同），结果可能不再适用，建议重新检测。
            </p>
          ) : null}
          <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
            <span>检测时间：{formatTimestamp(result.checked_at)}</span>
            <span className="inline-flex items-center gap-1">
              整体：
              <ReachabilityStatusBadge status={result.status} />
            </span>
            {expired ? (
              <span
                role="status"
                className="rounded-sm border border-warning/40 bg-warning/10 px-1.5 py-0.5 text-warning"
              >
                已过期，建议重测
              </span>
            ) : null}
          </div>
          <ReachabilityResult items={result.items} />
          {!expired && result.status !== 'pass' ? (
            <p className="text-[11px] text-text-muted">
              整体状态取最严重的单项：遇到挑战 &gt; 失败 &gt; 响应待确认 &gt; 未知。
            </p>
          ) : null}
        </div>
      ) : reachabilityQuery.isError ? null : (
        <p role="status" className="text-sm text-text-muted">
          尚未检测。点击「检测 AI 入口」发起一次四项检测。
        </p>
      )}

      <p className="mt-2 text-[11px] text-text-muted">
        匿名检测无法验证登录、API Key、额度、套餐或模型权限；同一结果在 600 秒内复用，
        强制重测仍受每节点 10 秒启动间隔限制。
      </p>
    </section>
  );
}
