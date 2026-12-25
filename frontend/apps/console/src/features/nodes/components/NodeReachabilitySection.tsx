import { useEffect } from 'react';
import { skipToken, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Badge, type BadgeTone } from '@proxy-pool/ui';
import { formatTimestamp } from '../../../shared/format/format';
import {
  isTerminalOperationState,
  operationQueryKey,
  operationQueryOptions,
} from '../../../shared/operations';
import {
  checkNodeReachability,
  describeApiError,
  isServiceUnavailableError,
  type Operation,
  type ReachabilityItem,
  type ReachabilityStatus,
} from '../api';
import type { NodeRow } from '../model';
import {
  nodeQueryKeys,
  nodeReachabilityQueryOptions,
  refreshReachability,
  type NodeCheckRecord,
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
  // The check record is keyed by the node that started it, so a switch (the
  // drawer remounts per node key) only ever reads this node's record. POST
  // callbacks write through `variables.nodeKey`, so a late 202 still lands on
  // its initiator. skipToken keeps this as cache storage: nothing is fetched.
  const checkKey = nodeQueryKeys.check(node.key);
  const check = useQuery<NodeCheckRecord | null>({
    queryKey: checkKey,
    queryFn: skipToken,
  }).data;
  const activeOperationId = check?.status === 'running' ? check.id : '';
  const submitting = check?.status === 'submitting';
  const retainedNotice = check?.status === 'notice' ? check : null;

  const checkMutation = useMutation({
    mutationFn: (variables: { force: boolean; nodeKey: string }) =>
      checkNodeReachability(variables.nodeKey, variables.force),
    onMutate: (variables) => {
      queryClient.setQueryData<NodeCheckRecord | null>(
        nodeQueryKeys.check(variables.nodeKey),
        { status: 'submitting' },
      );
    },
    onSuccess: (operation, variables) => {
      queryClient.setQueryData<NodeCheckRecord | null>(
        nodeQueryKeys.check(variables.nodeKey),
        { status: 'running', id: operation.id },
      );
    },
    onError: (error, variables) => {
      queryClient.setQueryData<NodeCheckRecord | null>(
        nodeQueryKeys.check(variables.nodeKey),
        {
          status: 'notice',
          tone: 'error',
          message: isServiceUnavailableError(error)
            ? '本机检测条件不足：引擎未就绪或该节点没有可用出站，无法发起检测。这不代表四家 AI 入口不可访问。'
            : `提交检测失败：${describeApiError(error)}`,
        },
      );
    },
  });

  const operationQuery = useQuery(operationQueryOptions(activeOperationId));

  useEffect(() => {
    const operation = operationQuery.data;
    if (!operation || !isTerminalOperationState(operation.state)) return;
    // Settle only the association currently recorded for this node. The record
    // is read back from the cache (not from render state), so a repeated
    // terminal event sees the already-settled record and is ignored. The id
    // comparison is a defensive invariant: only the recorded id is observed, so
    // a terminal payload for a superseded operation should not reach this
    // effect, but it must never settle a newer association if it does.
    const key = nodeQueryKeys.check(node.key);
    const current = queryClient.getQueryData<NodeCheckRecord | null>(key);
    if (current?.status !== 'running' || current.id !== operation.id) return;
    if (operation.state === 'succeeded') {
      queryClient.setQueryData<NodeCheckRecord | null>(key, null);
      void refreshReachability(queryClient, node.key);
      return;
    }
    // Failed or canceled: keep the last result and leave a retained notice
    // instead of a finished task that would keep the association alive.
    queryClient.setQueryData<NodeCheckRecord | null>(key, {
      status: 'notice',
      tone: operation.state === 'canceled' ? 'info' : 'error',
      message:
        operation.state === 'canceled'
          ? '检测已取消。'
          : `本次检测失败：${operation.error?.detail || operation.error?.code || '未返回错误详情'}`,
    });
  }, [node.key, operationQuery.data, queryClient]);

  const operation: Operation | undefined = operationQuery.data;
  const result = reachabilityQuery.data ?? null;
  const queryFailed = reachabilityQuery.isError;
  const queryUnavailable = queryFailed && isServiceUnavailableError(reachabilityQuery.error);
  const operationFailedToLoad = operationQuery.isError;
  const running =
    submitting ||
    (activeOperationId !== '' &&
      !operationFailedToLoad &&
      (operation === undefined || !isTerminalOperationState(operation.state)));
  // Whether the result is readable is answered by the result query alone; a
  // finished task only means the probe stopped.
  const updating = reachabilityQuery.isFetching && !reachabilityQuery.isPending;

  const disabledReason = node.disabled
    ? '节点已停用，无法发起检测；下方保留上次检测结果，启用后可重新检测。'
    : null;
  const expired = result ? isExpired(result.checked_at) : false;
  // Exit IP / routed country changed after the check: the stored result is
  // still returned (200) but no longer describes the current egress.
  const stale = result?.stale === true;
  const operationLoadError = operationQuery.isError
    ? `读取检测进度失败：${describeApiError(operationQuery.error)}`
    : null;
  const notice = retainedNotice?.message ?? operationLoadError;
  const noticeIsError = retainedNotice
    ? retainedNotice.tone === 'error'
    : Boolean(operationLoadError);
  // Guard a second click in the same tick: the submitting record is written
  // synchronously in onMutate, before React can disable the button. A tracked
  // operation is only replaceable once its detail could not be read (the
  // render already enables the button in that case).
  function startCheck(force: boolean): void {
    if (node.disabled || running) return;
    const record = queryClient.getQueryData<NodeCheckRecord | null>(checkKey);
    if (record?.status === 'submitting') return;
    if (record?.status === 'running') {
      if (!queryClient.getQueryState(operationQueryKey(record.id))?.error) return;
    }
    checkMutation.mutate({ force, nodeKey: node.key });
  }
  // Reading the result back is its own step: retry only the GET, never the
  // check. The old rows stay visible while the read is failing.
  const retryResultRead = (
    <button
      type="button"
      onClick={() => void reachabilityQuery.refetch()}
      className={SECONDARY_BUTTON}
    >
      重试读取结果
    </button>
  );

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
            onClick={() => startCheck(false)}
            disabled={running || node.disabled}
            className={PRIMARY_BUTTON}
          >
            {running ? '检测中…' : '检测 AI 入口'}
          </button>
          {result ? (
            <button
              type="button"
              onClick={() => startCheck(true)}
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
        <div className="mb-2 space-y-2">
          <p
            role="alert"
            className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning"
          >
            本机检测服务不可用：引擎未就绪或缺少该节点的可用出站，暂时无法获取检测结果。这属于本地条件不足，不代表四家
            AI 入口不可访问。
          </p>
          {retryResultRead}
        </div>
      ) : queryFailed ? (
        <div className="mb-2 space-y-2 text-xs text-danger">
          <p role="alert">加载检测结果失败：{describeApiError(reachabilityQuery.error)}</p>
          {retryResultRead}
        </div>
      ) : null}

      {updating ? (
        <p role="status" className="mb-2 text-xs text-info">
          正在读取最新检测结果…
        </p>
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
      ) : queryFailed || updating ? null : (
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
