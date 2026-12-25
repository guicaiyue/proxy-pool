import {
  useMutation,
  useQuery,
  useQueryClient,
  type UseMutationResult,
  type UseQueryResult,
} from '@tanstack/react-query';
import { Button, cn } from '@proxy-pool/ui';
import { useEffect, useMemo, useState } from 'react';
import {
  formatDurationMs,
  formatRelativeTime,
  formatTime,
  formatTimestamp,
} from '../../shared/format/format';
import {
  isTerminalOperationState,
  operationQueryKey,
  operationQueryOptions,
} from '../../shared/operations';
import {
  buildGlobeNodes,
  buildOverviewWarnings,
  ENGINE_STATE_LABELS,
  engineStateTone,
  LISTENER_STATE_LABELS,
  listenerStateTone,
  mergeListenerRows,
  OPERATION_STATE_LABELS,
  operationStateTone,
  type CatalogSnapshot,
  type Diagnostics,
  type EngineStatus,
  type Operation,
  type OverviewWarning,
  type ReadinessView,
  type StatusResponse,
} from './model';
import { NodeGlobe } from './NodeGlobe';
import {
  diagnosticsQueryOptions,
  nodeStatusQueryOptions,
  overviewKeys,
  readinessQueryOptions,
  requestReconcile,
  snapshotQueryOptions,
  statusQueryOptions,
} from './queries';
import { useOverviewLiveUpdates } from './realtime';
import { Badge, Card, EmptyLine, KeyValue, LoadingLine, ProblemAlert } from './ui';

function ServiceHealthCard({
  statusQuery,
  readinessQuery,
}: {
  statusQuery: UseQueryResult<StatusResponse>;
  readinessQuery: UseQueryResult<ReadinessView>;
}) {
  const status = statusQuery.data;
  return (
    <Card title="服务与健康">
      {statusQuery.isPending ? (
        <LoadingLine />
      ) : statusQuery.isError ? (
        <ProblemAlert error={statusQuery.error} onRetry={() => void statusQuery.refetch()} />
      ) : status ? (
        <dl className="space-y-2">
          <KeyValue label="状态">
            <Badge tone={status.ok ? 'success' : 'danger'}>{status.ok ? '正常' : '异常'}</Badge>
          </KeyValue>
          <KeyValue label="版本">
            <span className="font-mono text-xs">{status.version}</span>
            {status.commit ? (
              <span className="ml-2 font-mono text-xs text-text-muted">
                {status.commit}
              </span>
            ) : null}
            {status.go_version ? (
              <span className="ml-2 text-xs text-text-muted">{status.go_version}</span>
            ) : null}
          </KeyValue>
          <KeyValue label="运行时长">
            {formatDurationMs(status.uptime_s * 1000)}
            <span className="ml-2 text-xs text-text-muted">（{status.uptime_s}s）</span>
          </KeyValue>
          <KeyValue label="就绪">
            {readinessQuery.isPending ? (
              <span className="text-text-muted">检测中…</span>
            ) : readinessQuery.isError ? (
              <span className="text-danger">
                就绪探测失败：
                {readinessQuery.error instanceof Error
                  ? readinessQuery.error.message
                  : '未知错误'}
              </span>
            ) : readinessQuery.data ? (
              <span className="flex flex-wrap items-center gap-2">
                <Badge tone={readinessQuery.data.ready ? 'success' : 'danger'}>
                  {readinessQuery.data.ready ? '已就绪' : '未就绪'}
                </Badge>
                {readinessQuery.data.version ? (
                  <span className="text-xs text-text-muted">
                    readyz {readinessQuery.data.version}
                  </span>
                ) : null}
                {readinessQuery.data.detail ? (
                  <span className="text-xs text-danger">{readinessQuery.data.detail}</span>
                ) : null}
              </span>
            ) : null}
          </KeyValue>
          <KeyValue label="健康">
            <span className="text-xs">
              总 {status.health.total} · healthy {status.health.healthy} · degraded{' '}
              {status.health.degraded} · down {status.health.down} · unknown{' '}
              {status.health.unknown} · stale {status.health.stale}
            </span>
          </KeyValue>
        </dl>
      ) : (
        <EmptyLine>暂无状态数据</EmptyLine>
      )}
    </Card>
  );
}

function CountsCard({ statusQuery }: { statusQuery: UseQueryResult<StatusResponse> }) {
  const counts = statusQuery.data?.counts;
  const items: Array<{ key: keyof NonNullable<typeof counts>; label: string }> = [
    { key: 'nodes', label: '节点' },
    { key: 'entries', label: '条目' },
    { key: 'chains', label: '链' },
    { key: 'sources', label: '来源' },
    { key: 'zones', label: '区域' },
  ];
  return (
    <Card title="目录计数">
      {statusQuery.isPending ? (
        <LoadingLine />
      ) : statusQuery.isError ? (
        <EmptyLine>状态接口不可用，无法读取计数。</EmptyLine>
      ) : counts ? (
        <dl className="grid grid-cols-2 gap-3">
          {items.map((item) => (
            <div
              key={item.key}
              data-testid={`count-${item.key}`}
              className="rounded-md bg-surface-muted px-3 py-2"
            >
              <dt className="text-xs text-text-muted">{item.label}</dt>
              <dd className="mt-0.5 text-lg font-semibold tabular-nums">
                {counts[item.key]}
              </dd>
            </div>
          ))}
        </dl>
      ) : (
        <EmptyLine>暂无计数</EmptyLine>
      )}
    </Card>
  );
}

function OperationPanel({
  operationId,
  operationQuery,
}: {
  operationId: string;
  operationQuery: UseQueryResult<Operation>;
}) {
  const operation = operationQuery.data;
  if (operationQuery.isPending) {
    return (
      <div className="mt-4 border-t border-border pt-3">
        <LoadingLine label="读取操作进度…" />
      </div>
    );
  }
  if (operationQuery.isError) {
    return (
      <div className="mt-4 border-t border-border pt-3">
        <ProblemAlert error={operationQuery.error} onRetry={() => void operationQuery.refetch()} />
      </div>
    );
  }
  if (!operation) return null;
  const { done, total } = operation.progress;
  const pct = total > 0 ? Math.min(100, Math.max(0, Math.round((done / total) * 100))) : 0;
  return (
    <div
      className="mt-4 space-y-2 border-t border-border pt-3"
      aria-label="操作进度"
      data-testid="operation-panel"
    >
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <span className="font-medium">操作</span>
        <Badge tone={operationStateTone(operation.state)}>
          {OPERATION_STATE_LABELS[operation.state]}
        </Badge>
        <span className="font-mono text-xs text-text-muted">{operation.id}</span>
        <span className="text-xs text-text-muted">{operation.kind}</span>
      </div>
      <div
        role="progressbar"
        aria-label={`操作 ${operationId} 进度`}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={pct}
        className="h-2 w-full overflow-hidden rounded-sm bg-surface-muted"
      >
        <div className="h-full bg-primary transition-all" style={{ width: `${pct}%` }} />
      </div>
      <p className="text-xs text-text-muted">
        进度 {done} / {total}（{pct}%）
      </p>
      <p className="text-xs text-text-muted">
        创建 {formatTimestamp(operation.created_at)} · 开始{' '}
        {formatTimestamp(operation.started_at)} · 完成{' '}
        {formatTimestamp(operation.finished_at)}
      </p>
      {operation.error ? (
        <p className="break-all text-sm text-danger">
          {operation.error.code}：{operation.error.detail}
        </p>
      ) : null}
      {operation.result ? (
        <pre className="max-h-48 overflow-auto rounded-md bg-surface-muted p-2 font-mono text-xs">
          {JSON.stringify(operation.result, null, 2)}
        </pre>
      ) : null}
    </div>
  );
}

function EngineCard({
  statusQuery,
  operationId,
  operationQuery,
  reconcileMutation,
  onReconcile,
}: {
  statusQuery: UseQueryResult<StatusResponse>;
  operationId: string | null;
  operationQuery: UseQueryResult<Operation>;
  reconcileMutation: UseMutationResult<Operation, Error, void, unknown>;
  onReconcile: () => void;
}) {
  const engine: EngineStatus | undefined = statusQuery.data?.engine;
  const runningOperation = operationQuery.data?.state;
  const waitingForOperation =
    operationId !== null &&
    (operationQuery.isPending || runningOperation === 'queued' || runningOperation === 'running');
  const disabled = reconcileMutation.isPending || waitingForOperation;

  return (
    <Card
      title="引擎"
      actions={
        <Button
          size="sm"
          onClick={onReconcile}
          disabled={disabled}
          loading={reconcileMutation.isPending}
          loadingText="提交中…"
        >
          手动 reconcile
        </Button>
      }
    >
      {statusQuery.isPending ? (
        <LoadingLine />
      ) : statusQuery.isError ? (
        <ProblemAlert error={statusQuery.error} onRetry={() => void statusQuery.refetch()} />
      ) : engine ? (
        <div className="space-y-3">
          {engine.state === 'draining' ? (
            <div className="rounded-md border border-warning/30 bg-warning/10 p-2.5 text-sm text-warning">
              引擎处于 draining（排空中）：旧引擎正在等待连接排空。
            </div>
          ) : null}
          {engine.state === 'failed' ? (
            <div className="rounded-md border border-danger/30 bg-danger/10 p-2.5 text-sm text-danger">
              引擎构建失败（failed）：构建失败或运行异常。
            </div>
          ) : null}
          <dl className="space-y-2">
            <KeyValue label="状态">
              <Badge tone={engineStateTone(engine.state)}>
                {ENGINE_STATE_LABELS[engine.state]}
              </Badge>
            </KeyValue>
            <KeyValue label="hash" mono>
              {engine.hash || '—'}
            </KeyValue>
            <KeyValue label="generation">
              <span className="tabular-nums">{engine.generation}</span>
            </KeyValue>
            <KeyValue label="outbounds">
              <span className="tabular-nums">{engine.outbounds}</span>
            </KeyValue>
            <KeyValue label="状态自">
              <span title={formatTimestamp(engine.since)}>
                {formatTimestamp(engine.since)}
              </span>
            </KeyValue>
            <KeyValue label="最近失败">
              {engine.last_error ? (
                <span className="break-all text-danger">{engine.last_error}</span>
              ) : (
                <span className="text-text-muted">无</span>
              )}
            </KeyValue>
          </dl>
        </div>
      ) : (
        <EmptyLine>暂无引擎信息</EmptyLine>
      )}
      {reconcileMutation.isError ? (
        <div className="mt-3">
          <ProblemAlert error={reconcileMutation.error} onRetry={onReconcile} />
        </div>
      ) : null}
      {operationId ? (
        <OperationPanel operationId={operationId} operationQuery={operationQuery} />
      ) : null}
    </Card>
  );
}

function ListenersCard({
  snapshotQuery,
  diagnosticsQuery,
}: {
  snapshotQuery: UseQueryResult<CatalogSnapshot>;
  diagnosticsQuery: UseQueryResult<Diagnostics>;
}) {
  const snapshot = snapshotQuery.data;
  const diagnostics = diagnosticsQuery.data;
  const rows = mergeListenerRows(snapshot, diagnostics);
  const pending = snapshotQuery.isPending && diagnosticsQuery.isPending;

  return (
    <Card title="监听器">
      <div className="space-y-3">
        {snapshotQuery.isError ? (
          <ProblemAlert
            error={snapshotQuery.error}
            onRetry={() => void snapshotQuery.refetch()}
          />
        ) : null}
        {diagnosticsQuery.isError ? (
          <ProblemAlert
            error={diagnosticsQuery.error}
            onRetry={() => void diagnosticsQuery.refetch()}
          />
        ) : null}
        {pending ? (
          <LoadingLine />
        ) : rows.length > 0 ? (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="text-xs text-text-muted">
                  <th className="pb-1 pr-3 font-medium">条目</th>
                  <th className="pb-1 pr-3 font-medium">监听地址</th>
                  <th className="pb-1 pr-3 font-medium">状态</th>
                  <th className="pb-1 pr-3 font-medium">错误</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row) => (
                  <tr key={row.id} className="border-t border-border align-top">
                    <td className="py-2 pr-3">
                      <div className="font-medium">{row.name ?? `#${row.id}`}</div>
                      <div className="text-xs text-text-muted">
                        #{row.id}
                        {row.enabled === false ? ' · 已禁用' : ''}
                      </div>
                    </td>
                    <td className="py-2 pr-3 font-mono text-xs">{row.addr}</td>
                    <td className="py-2 pr-3">
                      <Badge tone={listenerStateTone(row.state)}>
                        {LISTENER_STATE_LABELS[row.state]}
                      </Badge>
                      {row.since ? (
                        <div className="mt-1 text-xs text-text-muted">
                          {formatRelativeTime(row.since)}
                        </div>
                      ) : null}
                    </td>
                    <td className="py-2 pr-3">
                      {row.error ? (
                        <span className="flex flex-wrap items-center gap-2">
                          <span className="break-all text-xs text-danger">{row.error}</span>
                          {row.code ? (
                            <span className="font-mono text-[11px] text-text-muted">
                              {row.code}
                            </span>
                          ) : null}
                        </span>
                      ) : (
                        <span className="text-xs text-text-muted">—</span>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <EmptyLine>
            {snapshotQuery.isError || diagnosticsQuery.isError
              ? '监听器数据暂不可用。'
              : '暂无端口条目。在「端口」页创建条目后，这里会显示 listener 状态。'}
          </EmptyLine>
        )}
        <p className="text-xs text-text-muted">
          {snapshot ? `catalog revision ${snapshot.revision}` : null}
          {snapshot && diagnostics ? ' · ' : null}
          {diagnostics
            ? `诊断生成于 ${formatTimestamp(diagnostics.generated_at)} · 诊断版本 ${diagnostics.version}`
            : null}
          {snapshot ? ` · 快照生成于 ${formatTimestamp(snapshot.generated_at)}` : null}
        </p>
      </div>
    </Card>
  );
}

function WarningsCard({
  warnings,
  loading,
}: {
  warnings: OverviewWarning[];
  loading: boolean;
}) {
  return (
    <Card title="告警">
      {loading ? (
        <LoadingLine label="检查中…" />
      ) : warnings.length === 0 ? (
        <EmptyLine>当前没有告警。</EmptyLine>
      ) : (
        <ul className="space-y-2">
          {warnings.map((warning) => (
            <li
              key={warning.key}
              className={cn(
                'rounded-md border p-2 text-sm',
                warning.tone === 'danger'
                  ? 'border-danger/30 bg-danger/5'
                  : 'border-warning/30 bg-warning/5',
              )}
            >
              <p
                className={cn(
                  'font-medium',
                  warning.tone === 'danger' ? 'text-danger' : 'text-warning',
                )}
              >
                {warning.title}
              </p>
              {warning.detail ? (
                <p className="mt-0.5 break-all text-xs text-text-muted">{warning.detail}</p>
              ) : null}
            </li>
          ))}
        </ul>
      )}
    </Card>
  );
}

/**
 * Overview page (merged with the former /status page): node globe, service /
 * readyz health, engine state + reconcile, catalog counts, warnings and
 * listener diagnostics. Polls every 4s while visible and invalidates on SSE
 * events (shared stream manager); manual refresh forces a refetch.
 */
export function OverviewPage() {
  const queryClient = useQueryClient();
  useOverviewLiveUpdates();

  const statusQuery = useQuery(statusQueryOptions);
  const readinessQuery = useQuery(readinessQueryOptions);
  const snapshotQuery = useQuery(snapshotQueryOptions);
  const diagnosticsQuery = useQuery(diagnosticsQueryOptions);
  const nodeStatusQuery = useQuery(nodeStatusQueryOptions);

  const [operationId, setOperationId] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);

  const reconcileMutation = useMutation({
    mutationFn: requestReconcile,
    onSuccess: (operation) => {
      // The 202 response is the full operation: seed the shared detail key.
      queryClient.setQueryData(operationQueryKey(operation.id), operation);
      setOperationId(operation.id);
      void queryClient.invalidateQueries({ queryKey: overviewKeys.status });
      void queryClient.invalidateQueries({ queryKey: overviewKeys.snapshot });
    },
  });

  const operationQuery = useQuery(operationQueryOptions(operationId));
  const operation = operationId ? operationQuery.data : undefined;
  const operationState = operation?.state;
  const operationCurrentId = operation?.id;

  useEffect(() => {
    if (!operationCurrentId || !operationState) return;
    if (isTerminalOperationState(operationState)) {
      // Reconcile finished: refresh status/snapshot/readiness from the backend.
      void queryClient.invalidateQueries({ queryKey: overviewKeys.all });
    }
  }, [operationCurrentId, operationState, queryClient]);

  const warnings = useMemo(
    () =>
      buildOverviewWarnings(statusQuery.data, readinessQuery.data, snapshotQuery.data),
    [statusQuery.data, readinessQuery.data, snapshotQuery.data],
  );

  const globeNodes = useMemo(
    () => buildGlobeNodes(snapshotQuery.data, nodeStatusQuery.data),
    [snapshotQuery.data, nodeStatusQuery.data],
  );

  const updatedAt = Math.max(
    statusQuery.dataUpdatedAt,
    readinessQuery.dataUpdatedAt,
    snapshotQuery.dataUpdatedAt,
    diagnosticsQuery.dataUpdatedAt,
    nodeStatusQuery.dataUpdatedAt,
  );
  const loading =
    statusQuery.isPending && readinessQuery.isPending && snapshotQuery.isPending;

  async function handleRefresh(): Promise<void> {
    setRefreshing(true);
    try {
      await Promise.all([
        statusQuery.refetch(),
        readinessQuery.refetch(),
        snapshotQuery.refetch(),
        diagnosticsQuery.refetch(),
        nodeStatusQuery.refetch(),
      ]);
    } finally {
      setRefreshing(false);
    }
  }

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold text-text">概览</h1>
          <p className="mt-1 text-sm text-text-muted">
            proxy-pool 控制面运行状况、节点地球仪与目录概况。
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <span
            className="text-xs text-text-muted"
            title={updatedAt > 0 ? formatTimestamp(new Date(updatedAt).toISOString()) : undefined}
            data-testid="overview-freshness"
          >
            数据更新于{' '}
            {updatedAt > 0
              ? `${formatRelativeTime(new Date(updatedAt).toISOString())}（${formatTime(
                  new Date(updatedAt).toISOString(),
                )}）`
              : '—'}
          </span>
          <button
            type="button"
            onClick={() => void handleRefresh()}
            disabled={refreshing}
            className="rounded-md border border-border bg-surface px-3 py-1.5 text-sm text-text hover:bg-surface-muted disabled:opacity-60"
          >
            {refreshing ? '刷新中…' : '刷新'}
          </button>
        </div>
      </div>

      <NodeGlobe
        nodes={globeNodes}
        entries={snapshotQuery.data?.entries}
        chains={snapshotQuery.data?.chains}
        loading={snapshotQuery.isPending || nodeStatusQuery.isPending}
        unavailable={snapshotQuery.isError}
      />

      <div className="grid gap-4 lg:grid-cols-3">
        <div className="space-y-4 lg:col-span-2">
          <ServiceHealthCard statusQuery={statusQuery} readinessQuery={readinessQuery} />
          <EngineCard
            statusQuery={statusQuery}
            operationId={operationId}
            operationQuery={operationQuery}
            reconcileMutation={reconcileMutation}
            onReconcile={() => reconcileMutation.mutate()}
          />
        </div>
        <div className="space-y-4">
          <CountsCard statusQuery={statusQuery} />
          <WarningsCard warnings={warnings} loading={loading} />
        </div>
      </div>

      <ListenersCard
        snapshotQuery={snapshotQuery}
        diagnosticsQuery={diagnosticsQuery}
      />
    </div>
  );
}
