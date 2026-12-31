import {
  useMutation,
  useQuery,
  useQueryClient,
  type UseMutationResult,
  type UseQueryResult,
} from '@tanstack/react-query';
import { Badge, Button, JsonView, LoadingState, PageHeader } from '@proxy-pool/ui';
import { useEffect, useRef, useState } from 'react';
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
  diagnosticsKeys,
  diagnosticsQueryOptions,
  engineQueryOptions,
  requestReconcile,
  statusQueryOptions,
} from './api';
import {
  ENGINE_STATE_LABELS,
  engineStateTone,
  errorListeners,
  LISTENER_STATE_LABELS,
  listenerStateTone,
  OPERATION_STATE_LABELS,
  operationStateTone,
  type Diagnostics,
  type EngineStatus,
  type Operation,
  type StatusResponse,
} from './model';
import { useDiagnosticsRealtime } from './realtime';
import { Card, ErrorAlert, KeyValue } from './ui';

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
        <LoadingState label="读取操作进度…" className="p-2" />
      </div>
    );
  }
  if (operationQuery.isError) {
    return (
      <div className="mt-4 border-t border-border pt-3">
        <ErrorAlert
          error={operationQuery.error}
          onRetry={() => void operationQuery.refetch()}
        />
      </div>
    );
  }
  if (!operation) return null;
  const { done, total } = operation.progress;
  const pct = total > 0 ? Math.min(100, Math.max(0, Math.round((done / total) * 100))) : 0;
  return (
    <div
      className="mt-4 space-y-2 border-t border-border pt-3"
      aria-label="reconcile 操作进度"
      data-testid="diagnostics-operation-panel"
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
        <div data-testid="diagnostics-operation-result">
          <h3 className="mb-1 text-xs font-semibold uppercase tracking-wide text-text-muted">
            结果
          </h3>
          <JsonView
            value={operation.result}
            copyable
            maxHeight={220}
            aria-label="reconcile 结果 JSON"
          />
        </div>
      ) : null}
    </div>
  );
}

function VersionCard({
  diagnosticsQuery,
  statusQuery,
}: {
  diagnosticsQuery: UseQueryResult<Diagnostics>;
  statusQuery: UseQueryResult<StatusResponse>;
}) {
  const diagnostics = diagnosticsQuery.data;
  const status = statusQuery.data;
  return (
    <Card title="版本与运行">
      <div className="space-y-4">
        <div>
          <h3 className="mb-1.5 text-xs font-semibold uppercase tracking-wide text-text-muted">
            诊断 /api/v1/diagnostics
          </h3>
          {diagnosticsQuery.isPending ? (
            <LoadingState label="加载诊断…" className="p-2" />
          ) : diagnosticsQuery.isError ? (
            <ErrorAlert
              error={diagnosticsQuery.error}
              onRetry={() => void diagnosticsQuery.refetch()}
            />
          ) : diagnostics ? (
            <dl className="space-y-2">
              <KeyValue label="版本">
                <span className="font-mono text-xs">{diagnostics.version}</span>
              </KeyValue>
              <KeyValue label="生成时间">
                <span title={formatTimestamp(diagnostics.generated_at)}>
                  {formatTimestamp(diagnostics.generated_at)}
                  <span className="ml-2 text-xs text-text-muted">
                    （{formatRelativeTime(diagnostics.generated_at)}）
                  </span>
                </span>
              </KeyValue>
            </dl>
          ) : null}
        </div>
        <div>
          <h3 className="mb-1.5 text-xs font-semibold uppercase tracking-wide text-text-muted">
            服务 /api/v1/status
          </h3>
          {statusQuery.isPending ? (
            <LoadingState label="加载状态…" className="p-2" />
          ) : statusQuery.isError ? (
            <ErrorAlert
              error={statusQuery.error}
              onRetry={() => void statusQuery.refetch()}
            />
          ) : status ? (
            <dl className="space-y-2">
              <KeyValue label="进程">
                <Badge tone={status.ok ? 'success' : 'danger'}>
                  {status.ok ? '正常' : '异常'}
                </Badge>
              </KeyValue>
              <KeyValue label="版本">
                <span className="font-mono text-xs">{status.version}</span>
                {status.commit ? (
                  <span className="ml-2 font-mono text-xs text-text-muted">
                    {status.commit}
                  </span>
                ) : null}
              </KeyValue>
              <KeyValue label="运行时">{status.go_version ?? '—'}</KeyValue>
              <KeyValue label="运行时长">
                {formatDurationMs(status.uptime_s * 1000)}
                <span className="ml-2 text-xs text-text-muted">（{status.uptime_s}s）</span>
              </KeyValue>
            </dl>
          ) : null}
        </div>
      </div>
    </Card>
  );
}

function EngineCard({
  engineQuery,
  reconcileMutation,
  operationId,
  operationQuery,
  onReconcile,
}: {
  engineQuery: UseQueryResult<EngineStatus>;
  reconcileMutation: UseMutationResult<Operation, Error, void, unknown>;
  operationId: string | null;
  operationQuery: UseQueryResult<Operation>;
  onReconcile: () => void;
}) {
  const engine = engineQuery.data;
  const operationState = operationQuery.data?.state;
  const waitingForOperation =
    operationId !== null &&
    (operationQuery.isPending ||
      operationState === 'queued' ||
      operationState === 'running');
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
          重建引擎（reconcile）
        </Button>
      }
    >
      {engineQuery.isPending ? (
        <LoadingState label="加载引擎…" className="p-2" />
      ) : engineQuery.isError ? (
        <ErrorAlert error={engineQuery.error} onRetry={() => void engineQuery.refetch()} />
      ) : engine ? (
        <div className="space-y-3">
          {engine.state === 'draining' ? (
            <div className="rounded-md border border-warning/30 bg-warning/10 p-2.5 text-sm text-warning">
              引擎处于 draining（排空中）：旧引擎正在等待连接排空。
            </div>
          ) : null}
          {engine.state === 'failed' ? (
            <div className="rounded-md border border-danger/30 bg-danger/10 p-2.5 text-sm text-danger">
              引擎处于 failed：构建失败或运行异常。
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
      ) : null}
      {reconcileMutation.isError ? (
        <div className="mt-3">
          <ErrorAlert error={reconcileMutation.error} onRetry={onReconcile} />
        </div>
      ) : null}
      {operationId ? (
        <OperationPanel operationId={operationId} operationQuery={operationQuery} />
      ) : null}
    </Card>
  );
}

function ListenersCard({
  diagnosticsQuery,
}: {
  diagnosticsQuery: UseQueryResult<Diagnostics>;
}) {
  const diagnostics = diagnosticsQuery.data;
  const listeners = diagnostics?.listeners ?? [];
  const errors = errorListeners(listeners);
  return (
    <Card
      title="监听器错误"
      actions={
        diagnostics ? (
          <span className="text-xs text-text-muted">
            诊断生成于 {formatTimestamp(diagnostics.generated_at)}
          </span>
        ) : undefined
      }
    >
      {diagnosticsQuery.isPending ? (
        <LoadingState label="加载监听器…" className="p-2" />
      ) : diagnosticsQuery.isError ? (
        <ErrorAlert
          error={diagnosticsQuery.error}
          onRetry={() => void diagnosticsQuery.refetch()}
        />
      ) : (
        <div className="space-y-4">
          {errors.length > 0 ? (
            <ul aria-label="监听器错误列表" className="space-y-2">
              {errors.map((listener) => (
                <li
                  key={listener.entry_id}
                  className="rounded-md border border-danger/30 bg-danger/5 p-2.5 text-sm"
                >
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-mono text-xs">entry #{listener.entry_id}</span>
                    <Badge tone={listenerStateTone(listener.state)}>
                      {LISTENER_STATE_LABELS[listener.state]}
                    </Badge>
                  </div>
                  <p className="mt-1 break-all text-xs text-danger">
                    {listener.error || '后端报告该监听器状态为 error'}
                  </p>
                </li>
              ))}
            </ul>
          ) : (
            <p className="text-sm text-text-muted">当前没有监听器错误。</p>
          )}
          {listeners.length > 0 ? (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-sm">
                <thead>
                  <tr className="text-xs text-text-muted">
                    <th className="pb-1 pr-3 font-medium">entry_id</th>
                    <th className="pb-1 pr-3 font-medium">状态</th>
                    <th className="pb-1 pr-3 font-medium">错误</th>
                  </tr>
                </thead>
                <tbody>
                  {listeners.map((listener) => (
                    <tr key={listener.entry_id} className="border-t border-border align-top">
                      <td className="py-2 pr-3 font-mono text-xs">#{listener.entry_id}</td>
                      <td className="py-2 pr-3">
                        <Badge tone={listenerStateTone(listener.state)}>
                          {LISTENER_STATE_LABELS[listener.state]}
                        </Badge>
                      </td>
                      <td className="py-2 pr-3">
                        {listener.error ? (
                          <span className="break-all text-xs text-danger">
                            {listener.error}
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
            <p className="text-sm text-text-muted">
              诊断未返回任何监听器（可能尚未创建端口条目）。
            </p>
          )}
        </div>
      )}
    </Card>
  );
}

function CountsCard({
  diagnosticsQuery,
}: {
  diagnosticsQuery: UseQueryResult<Diagnostics>;
}) {
  const diagnostics = diagnosticsQuery.data;
  return (
    <Card title="目录与健康计数">
      {diagnostics ? (
        <div className="space-y-4">
          <dl className="grid grid-cols-2 gap-3">
            {(
              [
                ['nodes', '节点', diagnostics.counts.nodes],
                ['entries', '条目', diagnostics.counts.entries],
                ['node_access_landings', '优化落地', diagnostics.counts.node_access_landings],
                ['sources', '来源', diagnostics.counts.sources],
                ['zones', '区域', diagnostics.counts.zones],
              ] as const
            ).map(([key, label, value]) => (
              <div
                key={key}
                data-testid={`diagnostics-count-${key}`}
                className="rounded-md bg-surface-muted px-3 py-2"
              >
                <dt className="text-xs text-text-muted">{label}</dt>
                <dd className="mt-0.5 text-lg font-semibold tabular-nums">{value}</dd>
              </div>
            ))}
          </dl>
          {diagnostics.health ? (
            <div>
              <h3 className="mb-1 text-xs font-semibold uppercase tracking-wide text-text-muted">
                健康计数
              </h3>
              <p className="text-xs text-text">
                总 {diagnostics.health.total} · healthy {diagnostics.health.healthy} · degraded{' '}
                {diagnostics.health.degraded} · down {diagnostics.health.down} · unknown{' '}
                {diagnostics.health.unknown} · stale {diagnostics.health.stale}
              </p>
            </div>
          ) : null}
        </div>
      ) : (
        <p className="text-sm text-text-muted">
          {diagnosticsQuery.isPending ? '加载中…' : '暂无诊断计数'}
        </p>
      )}
    </Card>
  );
}

function RawJsonSection({
  diagnostics,
  status,
  engine,
}: {
  diagnostics?: Diagnostics;
  status?: StatusResponse;
  engine?: EngineStatus;
}) {
  const [open, setOpen] = useState(false);
  const entries = [
    { key: 'diagnostics', title: 'GET /api/v1/diagnostics', value: diagnostics },
    { key: 'status', title: 'GET /api/v1/status', value: status },
    { key: 'engine', title: 'GET /api/v1/engine', value: engine },
  ] as const;
  return (
    <Card
      title="原始 JSON"
      actions={
        <Button
          size="sm"
          variant="outline"
          aria-expanded={open}
          onClick={() => setOpen((value) => !value)}
        >
          {open ? '收起 JSON' : '展开 JSON'}
        </Button>
      }
    >
      {open ? (
        <div className="space-y-4">
          {entries.map((entry) => (
            <div key={entry.key} data-testid={`raw-json-${entry.key}`}>
              <h3 className="mb-1 break-all text-xs font-semibold uppercase tracking-wide text-text-muted">
                {entry.title}
              </h3>
              <JsonView
                value={entry.value}
                copyable
                maxHeight={280}
                emptyText="暂无数据"
                aria-label={`${entry.key} JSON`}
              />
            </div>
          ))}
        </div>
      ) : (
        <p className="text-sm text-text-muted">
          展开查看并复制 /diagnostics、/status、/engine 的原始响应（不含凭据）。
        </p>
      )}
    </Card>
  );
}

/**
 * Diagnostics page: `GET /api/v1/diagnostics`, `/status` and `/engine`, plus
 * `POST /api/v1/engine/reconcile` (202 Operation polled every second and
 * tracked through SSE `operation.updated`). Only backend-provided fields are
 * rendered; nothing here recomputes or displays credentials.
 */
export function DiagnosticsPage() {
  const queryClient = useQueryClient();
  const diagnosticsQuery = useQuery(diagnosticsQueryOptions);
  const statusQuery = useQuery(statusQueryOptions);
  const engineQuery = useQuery(engineQueryOptions);
  const [operationId, setOperationId] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const handledOperationRef = useRef<string | null>(null);

  const reconcileMutation = useMutation({
    mutationFn: requestReconcile,
    onSuccess: (operation) => {
      setOperationId(operation.id);
      queryClient.setQueryData(operationQueryKey(operation.id), operation);
      void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.diagnostics });
      void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.status });
      void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.engine });
    },
  });

  const operationQuery = useQuery(operationQueryOptions(operationId));
  useDiagnosticsRealtime(operationId);

  const operation = operationQuery.data;
  useEffect(() => {
    if (!operation || !isTerminalOperationState(operation.state)) return;
    if (handledOperationRef.current === operation.id) return;
    handledOperationRef.current = operation.id;
    void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.diagnostics });
    void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.status });
    void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.engine });
  }, [operation, queryClient]);

  async function handleRefresh(): Promise<void> {
    setRefreshing(true);
    try {
      await Promise.all([
        diagnosticsQuery.refetch(),
        statusQuery.refetch(),
        engineQuery.refetch(),
      ]);
    } finally {
      setRefreshing(false);
    }
  }

  const updatedAt = Math.max(
    diagnosticsQuery.dataUpdatedAt,
    statusQuery.dataUpdatedAt,
    engineQuery.dataUpdatedAt,
  );

  return (
    <div className="space-y-5">
      <PageHeader
        title="诊断"
        description="运行时诊断（/diagnostics）、服务状态（/status）与引擎（/engine）；包含监听器错误、最近失败与 reconcile 进度。"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <span
              className="text-xs text-text-muted"
              title={updatedAt > 0 ? formatTimestamp(new Date(updatedAt).toISOString()) : undefined}
              data-testid="diagnostics-freshness"
            >
              数据更新于{' '}
              {updatedAt > 0
                ? `${formatRelativeTime(new Date(updatedAt).toISOString())}（${formatTime(
                    new Date(updatedAt).toISOString(),
                  )}）`
                : '—'}
            </span>
            <Button
              variant="outline"
              size="sm"
              onClick={() => void handleRefresh()}
              loading={refreshing}
              loadingText="刷新中…"
            >
              刷新
            </Button>
          </div>
        }
      />

      <div className="grid gap-4 lg:grid-cols-2">
        <VersionCard diagnosticsQuery={diagnosticsQuery} statusQuery={statusQuery} />
        <EngineCard
          engineQuery={engineQuery}
          reconcileMutation={reconcileMutation}
          operationId={operationId}
          operationQuery={operationQuery}
          onReconcile={() => reconcileMutation.mutate()}
        />
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <ListenersCard diagnosticsQuery={diagnosticsQuery} />
        <CountsCard diagnosticsQuery={diagnosticsQuery} />
      </div>

      <RawJsonSection
        diagnostics={diagnosticsQuery.data}
        status={statusQuery.data}
        engine={engineQuery.data}
      />
    </div>
  );
}
