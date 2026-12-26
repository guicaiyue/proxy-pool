import { useEffect, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Badge, Button, StatusBadge } from '@proxy-pool/ui';
import { formatTimestamp } from '../../../shared/format/format';
import {
  isTerminalOperationState,
  operationQueryOptions,
} from '../../../shared/operations';
import {
  describeApiError,
  probeChain,
  refreshChainCandidates,
  type Chain,
  type ChainCandidate,
} from '../api';
import {
  landingChainsQueryOptions,
  nodeChainCandidatesQueryOptions,
  nodeQueryKeys,
} from '../queries';
import type { NodeRow } from '../model';

function currentPrefix(chain: Chain, nodeKey: string): string {
  if (chain.hops.length === 0) return '尚未选出候选';
  const landing = chain.landing_node_key || nodeKey;
  if (chain.hops[chain.hops.length - 1] !== landing) {
    return chain.hops.join(' → ');
  }
  const prefix = chain.hops.slice(0, -1);
  return prefix.length === 0 ? '直连落地' : prefix.join(' → ');
}

function candidateStats(candidates: ChainCandidate[]): {
  count: number;
  latencyMs: number | null;
  successRate: number | null;
} {
  let latencyMs: number | null = null;
  let success = 0;
  let failure = 0;
  for (const candidate of candidates) {
    if (candidate.health.sample_count <= 0) continue;
    const latency =
      candidate.health.ewma_ms > 0
        ? candidate.health.ewma_ms
        : candidate.health.latency_ms;
    if (typeof latency === 'number' && Number.isFinite(latency)) {
      latencyMs = latencyMs === null ? latency : Math.min(latencyMs, latency);
    }
    success += candidate.health.success_count;
    failure += candidate.health.failure_count;
  }
  return {
    count: candidates.length,
    latencyMs,
    successRate: success + failure > 0 ? Math.round((success / (success + failure)) * 100) : null,
  };
}

function LandingChainItem({ chain, nodeKey }: { chain: Chain; nodeKey: string }) {
  const queryClient = useQueryClient();
  const candidatesQuery = useQuery(nodeChainCandidatesQueryOptions(chain.id));
  const [active, setActive] = useState<{ id: string; kind: 'probe' | 'refresh' } | null>(
    null,
  );
  const [error, setError] = useState<string | null>(null);
  const handledRef = useRef<string | null>(null);

  const refreshMutation = useMutation({
    mutationFn: () => refreshChainCandidates(chain.id),
    onMutate: () => {
      setError(null);
      setActive(null);
      handledRef.current = null;
    },
    onSuccess: (operation) => setActive({ id: operation.id, kind: 'refresh' }),
    onError: (mutationError) => setError(`刷新候选失败：${describeApiError(mutationError)}`),
  });
  const probeMutation = useMutation({
    mutationFn: () => probeChain(chain.id),
    onMutate: () => {
      setError(null);
      setActive(null);
      handledRef.current = null;
    },
    onSuccess: (operation) => setActive({ id: operation.id, kind: 'probe' }),
    onError: (mutationError) => setError(`提交探测失败：${describeApiError(mutationError)}`),
  });
  const operationQuery = useQuery(operationQueryOptions(active?.id ?? null));

  useEffect(() => {
    if (!active || !operationQuery.data) return;
    const operation = operationQuery.data;
    if (!isTerminalOperationState(operation.state) || handledRef.current === active.id) return;
    handledRef.current = active.id;
    void queryClient.invalidateQueries({
      queryKey: nodeQueryKeys.chainCandidates(chain.id),
    });
    void queryClient.invalidateQueries({
      queryKey: nodeQueryKeys.landingChains(nodeKey),
    });
    void queryClient.invalidateQueries({ queryKey: ['chains', 'list'] });
  }, [active, chain.id, nodeKey, operationQuery.data, queryClient]);

  const operation = operationQuery.data;
  let terminalMessage: string | null = null;
  if (active && operation && isTerminalOperationState(operation.state)) {
    const failure = operation.error?.detail ?? operation.error?.code ?? '操作失败';
    if (active.kind === 'refresh') {
      terminalMessage =
        operation.state === 'succeeded'
          ? '候选已刷新，候选刷新时间已更新。'
          : operation.state === 'failed'
            ? `刷新候选失败：${failure}`
            : '刷新候选已取消。';
    } else {
      terminalMessage =
        operation.state === 'succeeded'
          ? '候选探测完成，候选健康与当前路径已刷新。'
          : operation.state === 'failed'
            ? `探测失败：${failure}`
            : '探测已取消。';
    }
  }
  const notice = error ?? terminalMessage;
  const noticeIsError = Boolean(error) || (terminalMessage?.includes('失败') ?? false);

  const running =
    refreshMutation.isPending ||
    probeMutation.isPending ||
    (active !== null && operation !== undefined && !isTerminalOperationState(operation.state));
  const stats = candidatesQuery.data ? candidateStats(candidatesQuery.data) : null;

  return (
    <li className="space-y-2 rounded-md border border-border bg-surface-muted/40 p-3">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="font-medium">{chain.name}</span>
            <span className="font-mono text-xs text-text-muted">#{chain.id}</span>
            <Badge tone={chain.enabled ? 'success' : 'neutral'}>
              {chain.enabled ? '已启用' : '已停用'}
            </Badge>
            <StatusBadge status={chain.health.state} />
          </div>
          <dl className="mt-2 grid gap-x-4 gap-y-1 text-xs text-text-muted sm:grid-cols-2">
            <div>
              <dt className="inline">当前前缀：</dt>
              <dd className="inline">
                <code className="break-all font-mono text-text">
                  {currentPrefix(chain, nodeKey)}
                </code>
              </dd>
            </div>
            <div>
              <dt className="inline">候选数：</dt>
              <dd className="inline font-mono text-text">
                {candidatesQuery.isPending
                  ? '…'
                  : candidatesQuery.isError
                    ? '—'
                    : (stats?.count ?? 0)}
              </dd>
            </div>
            <div>
              <dt className="inline">实测：</dt>
              <dd className="inline font-mono text-text">
                {stats && stats.latencyMs !== null
                  ? `${Math.round(stats.latencyMs)} ms · 成功率 ${stats.successRate ?? '—'}%`
                  : '未测'}
              </dd>
            </div>
            <div>
              <dt className="inline">上次探测：</dt>
              <dd className="inline">
                {chain.health.checked_at
                  ? formatTimestamp(chain.health.checked_at)
                  : '未探测'}
              </dd>
            </div>
            <div>
              <dt className="inline">候选刷新：</dt>
              <dd className="inline">
                {chain.candidates_updated_at
                  ? formatTimestamp(chain.candidates_updated_at)
                  : '尚未刷新'}
              </dd>
            </div>
          </dl>
        </div>
        <div className="flex flex-wrap gap-1.5">
          <Button
            size="sm"
            onClick={() => refreshMutation.mutate()}
            disabled={running}
            aria-label={`刷新 ${chain.name} 的候选`}
          >
            刷新候选
          </Button>
          <Button
            size="sm"
            variant="primary"
            onClick={() => probeMutation.mutate()}
            disabled={running}
            aria-label={`立即探测 ${chain.name}`}
          >
            立即探测
          </Button>
        </div>
      </div>
      {candidatesQuery.isError ? (
        <p role="alert" className="text-xs text-danger">
          加载候选失败：{describeApiError(candidatesQuery.error)}
        </p>
      ) : null}
      {notice ? (
        <p
          role={noticeIsError ? 'alert' : 'status'}
          className={noticeIsError ? 'text-xs text-danger' : 'text-xs text-info'}
        >
          {notice}
        </p>
      ) : null}
      {running ? (
        <p role="status" className="text-xs text-text-muted">
          操作进行中…
        </p>
      ) : null}
    </li>
  );
}

export function NodeChainsSection({ node }: { node: NodeRow }) {
  const chainsQuery = useQuery(landingChainsQueryOptions(node.key));
  const chains = chainsQuery.data ?? [];
  const unavailable = node.disabled || node.health.state === 'down';
  const tier = node.quality_tier;

  return (
    <section>
      <h3 className="mb-2 text-sm font-medium">显式链路优化</h3>
      <p className="mb-2 text-xs text-text-muted">
        该节点作为落地节点的显式 node 链；落地固定，优化只更换中转前缀，不改变出口节点。
        普通端口已由上方「自动路径优化」自动选路，只有需要指定固定路径或高级用法时才创建显式链路。
        {tier === 1
          ? '调度层级：T1 高频。'
          : tier === 2
            ? '调度层级：T2 中频。'
            : tier === 3
              ? '调度层级：T3 暂停优化（仅做恢复探测）。'
              : '调度层级：未评估。'}
      </p>
      {unavailable ? (
        <p
          role="alert"
          className="mb-2 rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning"
        >
          节点不可用，优化不会切换到其他出口。
        </p>
      ) : null}
      {chainsQuery.isPending ? (
        <p role="status" className="text-sm text-text-muted">
          显式链路优化加载中…
        </p>
      ) : chainsQuery.isError ? (
        <div className="space-y-2 text-sm text-danger">
          <p role="alert">加载显式链路优化失败：{describeApiError(chainsQuery.error)}</p>
          <button
            type="button"
            onClick={() => void chainsQuery.refetch()}
            className="rounded-sm border border-border px-2 py-1 text-xs text-text hover:bg-surface-muted"
          >
            重试
          </button>
        </div>
      ) : chains.length === 0 ? (
        <div className="space-y-2 rounded-md border border-dashed border-border p-3 text-sm text-text-muted">
          <p>普通端口已自动优化，无需创建链路；显式链路仅用于指定固定路径或高级用法。</p>
          <a
            href={`/chains?mode=node&landing_node_key=${encodeURIComponent(node.key)}`}
            className="inline-flex rounded-sm border border-primary bg-primary px-2.5 py-1 text-xs font-medium text-primary-contrast hover:opacity-90"
          >
            创建链路优化
          </a>
        </div>
      ) : (
        <>
          {chains.length > 1 ? (
            <p className="mb-2 text-xs text-text-muted">
              该节点有 {chains.length} 条显式链路优化：落地相同、候选与健康独立。
            </p>
          ) : null}
          <ul className="space-y-2">
            {chains.map((chain) => (
              <LandingChainItem key={chain.id} chain={chain} nodeKey={node.key} />
            ))}
          </ul>
        </>
      )}
    </section>
  );
}
