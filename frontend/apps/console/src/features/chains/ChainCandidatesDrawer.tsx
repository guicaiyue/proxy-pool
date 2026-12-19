import { useEffect, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Badge,
  Button,
  Drawer,
  StatusBadge,
} from '@proxy-pool/ui';
import { formatTimestamp } from '../../shared/format/format';
import {
  CHAIN_QUERY_KEYS,
  candidateRecentSamples,
  chainCandidatesQueryOptions,
  chainNodeQueryOptions,
  describeError,
  operationQueryOptions,
  probeChain,
  refreshChainCandidates,
  type Chain,
  type ChainCandidate,
  type ChainCandidateHealth,
  type ChainCandidateSample,
  type Operation,
  type OperationState,
} from './api';

const OPERATION_LABELS: Record<OperationState, string> = {
  queued: '排队中',
  running: '探测中',
  succeeded: '探测完成',
  failed: '探测失败',
  canceled: '已取消',
};

function isTerminal(state: OperationState): boolean {
  return state === 'succeeded' || state === 'failed' || state === 'canceled';
}

function formatMs(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return '—';
  return `${Math.round(value)} ms`;
}

function successRate(candidate: ChainCandidate): string {
  const total = candidate.health.success_count + candidate.health.failure_count;
  if (total <= 0) return '—';
  return `${Math.round((candidate.health.success_count / total) * 100)}%`;
}

function isSelected(chain: Chain, candidate: ChainCandidate): boolean {
  const mode = chain.mode ?? 'fixed';
  if (mode !== 'auto' && mode !== 'node') return false;
  if (chain.hops.length === 0 || chain.hops.length !== candidate.hops.length) return false;
  return chain.hops.every((hop, index) => hop === candidate.hops[index]);
}

function progressText(operation: Operation): string {
  if (isTerminal(operation.state)) return '';
  const { done, total } = operation.progress;
  return total > 0 ? `（${done}/${total}）` : '';
}

const SKIP_ERROR_MARKERS = [
  'engine rebuilding',
  'rebuilding',
  'engine not ready',
  'policy not loaded',
  'runtime closed',
  'runtime: closed',
  'outbound not available',
  'outbound not built',
  'dialer unavailable',
  'context canceled',
  'engine_build_failed',
];

/**
 * Infrastructure errors are recorded as a skipped probe, never as a path
 * failure. The backend does not persist them as samples; tolerate payloads
 * that still carry a marker in `last_error` so the UI never calls them failed.
 */
function isProbeSkipped(health: ChainCandidateHealth): boolean {
  const message = (health.last_error ?? '').toLowerCase();
  if (!message) return false;
  return SKIP_ERROR_MARKERS.some((marker) => message.includes(marker));
}

const TREND_WIDTH = 96;
const TREND_HEIGHT = 24;

function trendLatency(sample: ChainCandidateSample): number {
  return Number.isFinite(sample.latency_ms) ? Math.max(0, sample.latency_ms) : 0;
}

function trendSummary(samples: ChainCandidateSample[]): string {
  const okCount = samples.filter((sample) => sample.ok).length;
  const failCount = samples.length - okCount;
  const maxLatency = Math.max(0, ...samples.map(trendLatency));
  return `最近 ${samples.length} 次探测：成功 ${okCount}，失败 ${failCount}，最高 ${Math.round(maxLatency)} ms`;
}

/**
 * Lightweight inline SVG sparkline for a candidate's recent probe samples.
 * Empty data renders "—" with a text alternative instead of inventing a line.
 */
function CandidateTrend({ samples }: { samples: ChainCandidateSample[] }) {
  if (samples.length === 0) {
    return (
      <span className="inline-flex items-center text-xs text-text-muted" title="暂无趋势">
        <span aria-hidden="true">—</span>
        <span className="sr-only">暂无趋势</span>
      </span>
    );
  }

  const maxLatency = Math.max(1, ...samples.map(trendLatency));
  const pad = 3;
  const innerWidth = TREND_WIDTH - pad * 2;
  const innerHeight = TREND_HEIGHT - pad * 2;
  const points = samples.map((sample, index) => {
    const x =
      samples.length === 1
        ? TREND_WIDTH / 2
        : pad + (index / (samples.length - 1)) * innerWidth;
    const latency = Math.min(trendLatency(sample), maxLatency);
    const y = TREND_HEIGHT - pad - (latency / maxLatency) * innerHeight;
    return { x, y, ok: sample.ok };
  });
  const summary = trendSummary(samples);

  return (
    <span className="inline-flex max-w-full flex-col items-start">
      <svg
        width={TREND_WIDTH}
        height={TREND_HEIGHT}
        viewBox={`0 0 ${TREND_WIDTH} ${TREND_HEIGHT}`}
        role="img"
        aria-label={summary}
        className="block h-6 w-24 max-w-full overflow-visible text-primary"
        preserveAspectRatio="none"
      >
        <title>{summary}</title>
        {points.length > 1 ? (
          <polyline
            points={points
              .map((point) => `${point.x.toFixed(1)},${point.y.toFixed(1)}`)
              .join(' ')}
            fill="none"
            stroke="currentColor"
            strokeWidth="1.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        ) : null}
        {points.map((point, index) => (
          <circle
            key={`${index}-${point.ok ? 'ok' : 'fail'}`}
            cx={point.x}
            cy={point.y}
            r={point.ok ? 1.8 : 2.4}
            fill="currentColor"
            className={point.ok ? 'text-primary' : 'text-danger'}
          />
        ))}
      </svg>
    </span>
  );
}

function CandidatePath({
  chain,
  candidate,
}: {
  chain: Chain;
  candidate: ChainCandidate;
}) {
  if ((chain.mode ?? 'fixed') !== 'node') {
    return <code className="font-mono text-xs">{candidate.hops.join(' → ')}</code>;
  }
  const landing =
    chain.landing_node_key ||
    candidate.hops[candidate.hops.length - 1] ||
    '';
  const prefix = candidate.hops.slice(0, -1);
  return (
    <code className="font-mono text-xs">
      {prefix.map((hop, index) => (
        <span key={`${hop}-${index}`}>
          {hop}
          {' → '}
        </span>
      ))}
      <strong
        className="rounded-sm bg-primary/15 px-1 py-0.5 font-semibold text-primary"
        data-landing-hop={landing}
      >
        {landing}
      </strong>
    </code>
  );
}

function operationMessage(operation: Operation, kind: 'probe' | 'refresh'): string | null {
  if (!isTerminal(operation.state)) return null;
  if (kind === 'probe') {
    if (operation.state === 'succeeded') {
      return '全部候选探测完成，候选健康与当前路径已刷新。';
    }
    if (operation.state === 'failed') {
      return `探测失败：${operation.error?.detail ?? operation.error?.code ?? '操作失败'}`;
    }
    return '探测已取消。';
  }
  if (operation.state === 'succeeded') {
    const result =
      typeof operation.result === 'object' && operation.result !== null
        ? (operation.result as Record<string, unknown>)
        : null;
    const changed = result?.changed === true;
    return `候选已刷新（${changed ? '候选集合已变化，引擎将重建' : '候选集合未变化'}）。`;
  }
  if (operation.state === 'failed') {
    return `刷新候选失败：${operation.error?.detail ?? operation.error?.code ?? '操作失败'}`;
  }
  return '刷新候选已取消。';
}

export function ChainCandidatesDrawer({
  chain,
  onClose,
}: {
  chain: Chain;
  onClose: () => void;
}) {
  const queryClient = useQueryClient();
  const [active, setActive] = useState<{ id: string; kind: 'probe' | 'refresh' } | null>(null);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const handledOperation = useRef<string | null>(null);

  const mode = chain.mode ?? 'fixed';
  const isNode = mode === 'node';
  const landingKey = chain.landing_node_key ?? '';
  const nodeQuery = useQuery({
    ...chainNodeQueryOptions(landingKey),
    enabled: isNode && landingKey !== '',
  });

  const candidatesQuery = useQuery(chainCandidatesQueryOptions(chain.id));

  const probeMutation = useMutation({
    mutationFn: () => probeChain(chain.id),
    onMutate: () => {
      setSubmitError(null);
      setActive(null);
      handledOperation.current = null;
    },
    onSuccess: (result) => {
      setActive({ id: result.operation.id, kind: 'probe' });
    },
    onError: (error) => {
      setSubmitError(`提交探测失败：${describeError(error)}`);
    },
  });
  const refreshMutation = useMutation({
    mutationFn: () => refreshChainCandidates(chain.id),
    onMutate: () => {
      setSubmitError(null);
      setActive(null);
      handledOperation.current = null;
    },
    onSuccess: (result) => {
      setActive({ id: result.operation.id, kind: 'refresh' });
    },
    onError: (error) => {
      setSubmitError(`刷新候选失败：${describeError(error)}`);
    },
  });
  const operationQuery = useQuery({
    ...operationQueryOptions(active?.id ?? ''),
    enabled: active !== null,
  });

  useEffect(() => {
    if (!active || !operationQuery.data) return;
    const operation = operationQuery.data;
    if (!isTerminal(operation.state) || handledOperation.current === active.id) return;
    handledOperation.current = active.id;
    void queryClient.invalidateQueries({
      queryKey: CHAIN_QUERY_KEYS.candidates(chain.id),
    });
    void queryClient.invalidateQueries({ queryKey: CHAIN_QUERY_KEYS.list });
    if (isNode && landingKey) {
      void queryClient.invalidateQueries({ queryKey: CHAIN_QUERY_KEYS.node(landingKey) });
    }
  }, [active, chain.id, isNode, landingKey, operationQuery.data, queryClient]);

  const operation = operationQuery.data;
  const terminalMessage =
    active && operation ? operationMessage(operation, active.kind) : null;
  let probeNotice = submitError;
  if (!probeNotice && terminalMessage) probeNotice = terminalMessage;
  const failureNotice = Boolean(
    probeNotice &&
      (probeNotice.startsWith('探测失败') ||
        probeNotice.startsWith('提交探测失败') ||
        probeNotice.startsWith('刷新候选失败')),
  );
  const probeRunning =
    probeMutation.isPending ||
    (active?.kind === 'probe' && operation !== undefined && !isTerminal(operation.state));
  const refreshRunning =
    refreshMutation.isPending ||
    (active?.kind === 'refresh' && operation !== undefined && !isTerminal(operation.state));
  const candidates = candidatesQuery.data ?? [];
  const modeLabel =
    mode === 'node'
      ? '节点链路优化（落地固定）'
      : mode === 'auto'
        ? '整路径自动（末跳可变）'
        : '固定路径';
  const selectedHops = chain.hops.length > 0 ? chain.hops.join(' → ') : '尚未选出候选';
  const node = nodeQuery.data;
  const nodeProfile = node?.profile ?? null;

  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
      title={`候选路径 · ${chain.name}`}
      description={`${modeLabel} · 当前路径：${selectedHops}`}
      size="xl"
    >
      <div className="space-y-4">
        {isNode ? (
          <div
            className="space-y-1 rounded-md border border-border bg-surface-muted px-3 py-2 text-sm"
            data-testid="chain-landing-header"
          >
            <p>
              落地节点：
              <strong className="font-mono" data-testid="landing-node-key">
                {landingKey || '—'}
              </strong>
              （固定）
            </p>
            {nodeQuery.isPending ? (
              <p className="text-xs text-text-muted">节点信息加载中…</p>
            ) : nodeQuery.isError ? (
              <p className="text-xs text-danger">
                节点信息加载失败：{describeError(nodeQuery.error)}
              </p>
            ) : node ? (
              <p className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
                <span>节点健康：</span>
                <StatusBadge status={node.health.state} />
                <span>
                  健康探测：
                  {node.health.checked_at ? formatTimestamp(node.health.checked_at) : '未测速'}
                </span>
                <span>
                  画像时间：
                  {nodeProfile?.updated_at
                    ? formatTimestamp(nodeProfile.updated_at)
                    : '未获取画像'}
                </span>
                {node.disabled ? <Badge tone="danger">已停用</Badge> : null}
              </p>
            ) : null}
            <p className="text-xs text-text-muted">
              优化只更换中转前缀；每一行候选的末跳恒为落地节点，落地不可用时不切换其他出口。
            </p>
          </div>
        ) : null}

        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="space-y-1 text-xs text-text-muted">
            <p>
              最多 {chain.max_hops ?? 2} 跳 · 最少 {chain.min_hops ?? 1} 跳 · 候选上限{' '}
              {chain.candidate_limit ?? 8}
              {isNode ? '（2–16）' : ''}
            </p>
            {isNode ? (
              <p>总跳数含落地；最少 1 跳为直连（仅落地）。</p>
            ) : null}
            <p>
              候选刷新时间：
              {chain.candidates_updated_at
                ? formatTimestamp(chain.candidates_updated_at)
                : '尚未刷新'}
            </p>
            {chain.probe_url ? (
              <p className="break-all">
                探测 URL：<code className="font-mono">{chain.probe_url}</code>
              </p>
            ) : null}
            <p>
              仅显示已记录的健康与实测值；没有样本的候选标为「未测（按先验排序）」，不以 0 ms
              冒充结果，也不称最快。
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button
              onClick={() => refreshMutation.mutate()}
              disabled={refreshRunning || probeRunning}
              loading={refreshRunning}
              loadingText={refreshRunning ? '刷新候选中…' : undefined}
            >
              刷新候选
            </Button>
            <Button
              variant="primary"
              onClick={() => probeMutation.mutate()}
              disabled={probeRunning || refreshRunning}
              loading={probeRunning}
              loadingText={probeRunning ? '探测全部候选中…' : undefined}
            >
              探测全部候选
            </Button>
          </div>
        </div>

        {probeNotice ? (
          <p
            role={failureNotice ? 'alert' : 'status'}
            className={
              failureNotice
                ? 'rounded-md border border-danger/40 bg-danger/10 px-3 py-2 text-sm text-danger'
                : 'rounded-md border border-info/40 bg-info/10 px-3 py-2 text-sm text-info'
            }
          >
            {probeNotice}
          </p>
        ) : null}

        {active && operation ? (
          <p
            role="status"
            className="text-xs text-text-muted"
            data-testid={
              active.kind === 'refresh'
                ? `chain-refresh-status-${chain.id}`
                : `chain-probe-status-${chain.id}`
            }
          >
            {active.kind === 'refresh' ? '候选刷新' : '候选探测'} ·{' '}
            {OPERATION_LABELS[operation.state]}
            {progressText(operation)}
            {operation.state === 'failed' && operation.error
              ? `：${operation.error.code} — ${operation.error.detail}`
              : ''}
            {operationQuery.isError
              ? `（进度刷新失败：${describeError(operationQuery.error)}）`
              : ''}
          </p>
        ) : null}

        {candidatesQuery.isPending ? (
          <p role="status" className="p-5 text-sm text-text-muted">
            候选加载中…
          </p>
        ) : candidatesQuery.isError ? (
          <div className="space-y-3 rounded-md border border-danger/40 bg-danger/10 p-4 text-sm text-danger">
            <p>加载候选失败：{describeError(candidatesQuery.error)}</p>
            <Button onClick={() => void candidatesQuery.refetch()}>重试</Button>
          </div>
        ) : candidates.length === 0 ? (
          <div className="rounded-md border border-border bg-surface-muted p-5 text-sm text-text-muted">
            <p>暂无候选路径。</p>
            <p className="mt-1 text-xs">
              {isNode
                ? '节点链会按中转过滤条件生成到达落地节点的候选；若无可用的中转节点或过滤过窄，请放宽过滤、调整跳数上限，或点击「刷新候选」重新生成。'
                : '自动链会按过滤条件生成候选；如果刚刚创建或节点列表为空，请稍后刷新或检查节点过滤条件。'}
            </p>
          </div>
        ) : (
          <div className="overflow-x-auto rounded-md border border-border">
            <table className="w-full min-w-[940px] border-collapse text-left text-sm" aria-label="候选路径列表">
              <thead className="bg-surface-muted text-xs text-text-muted">
                <tr>
                  <th scope="col" className="px-3 py-2 font-medium">槽位</th>
                  <th scope="col" className="px-3 py-2 font-medium">路径</th>
                  <th scope="col" className="px-3 py-2 font-medium">状态</th>
                  <th scope="col" className="px-3 py-2 font-medium">p95</th>
                  <th scope="col" className="px-3 py-2 font-medium">EWMA</th>
                  <th scope="col" className="px-3 py-2 font-medium">成功率</th>
                  <th scope="col" className="px-3 py-2 font-medium">样本</th>
                  <th scope="col" className="px-3 py-2 font-medium">趋势</th>
                  <th scope="col" className="px-3 py-2 font-medium">当前</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {candidates.map((candidate) => {
                  const measured = candidate.health.sample_count > 0;
                  const skipped = isProbeSkipped(candidate.health);
                  const selected = isSelected(chain, candidate);
                  return (
                    <tr
                      key={candidate.id}
                      className={candidate.active ? undefined : 'text-text-muted'}
                    >
                      <td className="px-3 py-3 font-mono text-xs">
                        #{candidate.slot}
                        {!candidate.active ? (
                          <Badge tone="neutral" className="ml-2">
                            未启用
                          </Badge>
                        ) : null}
                      </td>
                      <td className="px-3 py-3">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <CandidatePath chain={chain} candidate={candidate} />
                          {selected ? <Badge tone="success">当前路径</Badge> : null}
                          {candidate.health.stale ? (
                            <Badge tone="warning">数据过期</Badge>
                          ) : null}
                        </div>
                        <div className="mt-1 text-[11px] text-text-muted">
                          {candidate.path_key}
                        </div>
                        {candidate.health.stale ? (
                          <div className="mt-1 text-[11px] text-text-muted">
                            上次探测：
                            {candidate.health.checked_at
                              ? formatTimestamp(candidate.health.checked_at)
                              : '未探测'}
                          </div>
                        ) : null}
                        {candidate.health.last_error && !skipped ? (
                          <p
                            className="mt-1 max-w-[24rem] break-words text-xs text-danger"
                            title={candidate.health.last_error}
                          >
                            {candidate.health.last_error}
                          </p>
                        ) : null}
                      </td>
                      <td className="px-3 py-3">
                        {skipped ? (
                          <Badge tone="info">探测跳过（引擎重建中）</Badge>
                        ) : measured ? (
                          <StatusBadge status={candidate.health.state} />
                        ) : (
                          <StatusBadge status="unknown" label="未测（按先验排序）" />
                        )}
                      </td>
                      <td className="px-3 py-3 font-mono text-xs">
                        {measured ? formatMs(candidate.health.p95_ms) : '—'}
                      </td>
                      <td className="px-3 py-3 font-mono text-xs">
                        {measured ? formatMs(candidate.health.ewma_ms) : '—'}
                      </td>
                      <td className="px-3 py-3 font-mono text-xs">
                        {measured ? successRate(candidate) : '—'}
                      </td>
                      <td className="px-3 py-3 font-mono text-xs">
                        {candidate.health.sample_count}
                      </td>
                      <td className="px-3 py-3">
                        <CandidateTrend
                          samples={candidateRecentSamples(candidate.health)}
                        />
                      </td>
                      <td className="px-3 py-3 text-xs">
                        {selected ? (
                          <span className="text-success">当前</span>
                        ) : (
                          <span className="text-text-muted">—</span>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}

        <p className="text-xs text-text-muted">
          最近探测时间按候选分别记录；「刷新候选」只重新生成候选集合、不发起探测；「探测全部候选」通过当前链路的完整路径发起端到端探测。趋势仅来自最近探测样本，无样本时显示「—」。
        </p>
      </div>
    </Drawer>
  );
}
