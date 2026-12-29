import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from '@tanstack/react-router';
import { useState, type ReactNode } from 'react';
import { formatBytes, formatTimestamp } from '../../shared/format/format';
import { operationQueryKey } from '../../shared/operations';
import {
  approveSourceRun,
  describeError,
  refreshSource,
  sourceKeys,
  sourceQueryOptions,
  sourceRunQueryOptions,
  sourceRunsQueryOptions,
  type Operation,
} from './api';
import { RUN_STATE_LABEL, RUN_STATE_TONE, SOURCE_KIND_LABEL, shortSha } from './labels';
import { OperationProgress } from './OperationProgress';
import { RunDetail } from './RunDetail';
import { CARD_CLASS, TABLE_CLASS, TD_CLASS, TH_CLASS } from './styles';
import { Badge, Banner, Button } from './ui';
import { useSourceRealtime } from './use-source-realtime';

const RUNS_LIMIT = 50;

interface Notice {
  tone: 'info' | 'success' | 'warning' | 'danger';
  text: string;
}

function Info({
  label,
  children,
  title,
}: {
  label: string;
  children: ReactNode;
  title?: string;
}) {
  return (
    <div className="min-w-0">
      <dt className="text-xs text-text-muted">{label}</dt>
      <dd className="break-all text-sm" title={title}>
        {children}
      </dd>
    </div>
  );
}

function SelectedRunPanel({
  sourceId,
  runId,
  approving,
  onApprove,
}: {
  sourceId: number;
  runId: number;
  approving: boolean;
  onApprove: (runId: number) => void;
}) {
  const runQuery = useQuery(sourceRunQueryOptions(sourceId, runId));
  if (runQuery.isPending) {
    return (
      <p role="status" className="text-sm text-text-muted">
        加载运行 #{runId} 详情…
      </p>
    );
  }
  if (runQuery.isError) {
    return (
      <Banner tone="danger" actions={<Button onClick={() => void runQuery.refetch()}>重试</Button>}>
        加载运行 #{runId} 失败：{describeError(runQuery.error)}
      </Banner>
    );
  }
  return (
    <RunDetail
      run={runQuery.data}
      approving={approving}
      onApprove={() => onApprove(runId)}
    />
  );
}

export function SourceDetailPage() {
  useSourceRealtime();
  const params = useParams({ from: '/_auth/sources/$id' });
  const sourceId = Number(params.id);
  const validId = Number.isInteger(sourceId) && sourceId > 0;
  const queryClient = useQueryClient();
  const [selectedRunId, setSelectedRunId] = useState<number | null>(null);
  const [notice, setNotice] = useState<Notice | null>(null);
  const [activeOp, setActiveOp] = useState<{ id: string; label: string } | null>(null);

  const sourceQuery = useQuery({
    ...sourceQueryOptions(sourceId),
    enabled: validId,
  });
  const source = sourceQuery.data;
  const runsQuery = useQuery({
    ...sourceRunsQueryOptions(sourceId, { limit: RUNS_LIMIT }),
    enabled: validId,
  });
  const runs = runsQuery.data;

  function reloadAll(): void {
    void queryClient.invalidateQueries({ queryKey: sourceKeys.all });
  }

  const refreshMutation = useMutation({
    mutationFn: () => refreshSource(sourceId),
    onSuccess: (operation) => {
      queryClient.setQueryData(operationQueryKey(operation.id), operation);
      setActiveOp({ id: operation.id, label: '手动刷新来源' });
      setNotice(null);
    },
    onError: (error) => {
      setNotice({ tone: 'danger', text: `刷新失败：${describeError(error)}` });
    },
  });

  const approveMutation = useMutation({
    mutationFn: (runId: number) => approveSourceRun(sourceId, runId),
    onSuccess: (operation, runId) => {
      queryClient.setQueryData(operationQueryKey(operation.id), operation);
      setActiveOp({ id: operation.id, label: `应用运行 #${runId}` });
      setNotice(null);
    },
    onError: (error) => {
      setNotice({ tone: 'danger', text: `应用运行失败：${describeError(error)}` });
    },
  });

  function handleOperationTerminal(operation: Operation): void {
    const label = activeOp?.label ?? '操作';
    if (operation.state === 'succeeded') {
      setNotice({ tone: 'success', text: `${label} 已完成。` });
    } else if (operation.state === 'failed') {
      setNotice({
        tone: 'danger',
        text: `${label} 失败：${operation.error?.detail ?? '操作失败'}`,
      });
    } else {
      setNotice({ tone: 'warning', text: `${label} 已取消。` });
    }
    reloadAll();
  }

  if (!validId) {
    return (
      <section className="space-y-4">
        <Link to="/sources" className="text-sm text-text-muted hover:text-text">
          ← 返回来源列表
        </Link>
        <Banner tone="danger">无效的来源 ID：{params.id}</Banner>
      </section>
    );
  }

  return (
    <section className="space-y-4">
      <Link to="/sources" className="inline-block text-sm text-text-muted hover:text-text">
        ← 返回来源列表
      </Link>

      {sourceQuery.isPending ? (
        <p role="status" className="text-sm text-text-muted">
          加载来源…
        </p>
      ) : sourceQuery.isError ? (
        <Banner
          tone="danger"
          actions={<Button onClick={() => void sourceQuery.refetch()}>重试</Button>}
        >
          加载来源失败：{describeError(sourceQuery.error)}
        </Banner>
      ) : !source ? null : (
        <>
          <header className="flex flex-wrap items-start justify-between gap-3">
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <h1 className="text-2xl font-semibold">{source.name}</h1>
                <Badge tone={source.enabled ? 'success' : 'neutral'}>
                  {source.enabled ? '已启用' : '已停用'}
                </Badge>
              </div>
              <p className="mt-1 break-all text-sm text-text-muted">
                来源 #{source.id}
                {source.kind === 'manual' ? (
                  ' · 手动节点'
                ) : (
                  <>
                    {' · '}
                    <span className="font-mono text-xs">{source.url}</span>
                  </>
                )}
              </p>
            </div>
            <div className="flex items-center gap-2">
              <Button
                variant="primary"
                disabled={refreshMutation.isPending}
                onClick={() => refreshMutation.mutate()}
              >
                {refreshMutation.isPending ? '提交中…' : '手动刷新'}
              </Button>
            </div>
          </header>

          {notice ? <Banner tone={notice.tone}>{notice.text}</Banner> : null}

          {activeOp ? (
            <OperationProgress
              operationId={activeOp.id}
              label={activeOp.label}
              onTerminal={handleOperationTerminal}
            />
          ) : null}

          <div className={`${CARD_CLASS} p-4`}>
            <h2 className="mb-3 text-base font-semibold">来源信息</h2>
            <dl className="grid gap-x-4 gap-y-2 sm:grid-cols-2 lg:grid-cols-3">
              <Info label="类型">{SOURCE_KIND_LABEL[source.kind]}</Info>
              {source.kind !== 'manual' ? (
                <Info label="URL / 路径">
                  <span className="font-mono text-xs">{source.url}</span>
                </Info>
              ) : null}
              <Info label="定时间隔">
                {source.kind === 'manual'
                  ? '保存时应用（不定时抓取）'
                  : source.schedule.interval_seconds > 0
                    ? `每 ${source.schedule.interval_seconds} 秒`
                    : '默认间隔'}
              </Info>
              <Info label="优先级">{source.priority}</Info>
              <Info label="最近成功" title={source.state.last_ok_at ?? undefined}>
                {formatTimestamp(source.state.last_ok_at)}
              </Info>
              <Info
                label="下次尝试"
                title={source.state.next_attempt_at ?? undefined}
              >
                {source.kind === 'manual' && source.state.next_attempt_at === null
                  ? '—'
                  : formatTimestamp(source.state.next_attempt_at)}
              </Info>
              <Info label="节点数">{source.state.node_count}</Info>
              <Info label="最近运行">
                {source.state.last_run_id !== null ? `#${source.state.last_run_id}` : '—'}
              </Info>
              <Info label="最近 SHA-256" title={source.state.last_sha256}>
                <span className="font-mono text-xs">
                  {shortSha(source.state.last_sha256)}
                </span>
              </Info>
              <Info label="ETag">{source.state.etag || '—'}</Info>
              <Info label="Last-Modified">{source.state.last_modified || '—'}</Info>
              <Info label="revision">
                <code className="text-xs">{source.revision}</code>
              </Info>
              <Info label="请求头名称">
                {source.options.header_names.length > 0
                  ? source.options.header_names.join('、')
                  : '无'}
              </Info>
              <Info label="User-Agent">{source.options.user_agent || '默认'}</Info>
              <Info label="超时">
                {source.options.timeout_ms > 0 ? `${source.options.timeout_ms} ms` : '默认'}
              </Info>
              <Info label="大小上限">
                {source.options.max_bytes > 0
                  ? formatBytes(source.options.max_bytes)
                  : '默认'}
              </Info>
              <Info label="可疑比例阈值">{source.options.suspect_min_ratio}</Info>
            </dl>
            {source.kind === 'manual' ? (
              <div className="mt-4">
                <h3 className="mb-1 text-xs font-medium text-text-muted">节点内容</h3>
                <pre className="max-h-96 overflow-auto whitespace-pre rounded-md border border-border bg-surface-muted p-3 font-mono text-xs">
                  {source.content}
                </pre>
              </div>
            ) : null}
          </div>
        </>
      )}

      <section className="space-y-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-lg font-semibold">刷新历史</h2>
          <Button onClick={reloadAll}>刷新历史</Button>
        </div>

        {runsQuery.isPending ? (
          <p role="status" className="text-sm text-text-muted">
            加载刷新历史…
          </p>
        ) : runsQuery.isError ? (
          <Banner
            tone="danger"
            actions={<Button onClick={() => void runsQuery.refetch()}>重试</Button>}
          >
            加载刷新历史失败：{describeError(runsQuery.error)}
          </Banner>
        ) : !runs ? null : runs.items.length === 0 ? (
          <p className="text-sm text-text-muted">
            还没有运行记录。点击“手动刷新”或等待定时任务触发。
          </p>
        ) : (
          <div className={`${CARD_CLASS} overflow-x-auto`}>
            <table className={TABLE_CLASS}>
              <thead>
                <tr>
                  <th className={TH_CLASS}>运行</th>
                  <th className={TH_CLASS}>状态</th>
                  <th className={TH_CLASS}>触发</th>
                  <th className={TH_CLASS}>开始</th>
                  <th className={TH_CLASS}>结束</th>
                  <th className={TH_CLASS}>节点数</th>
                  <th className={TH_CLASS}>+ / − / ~</th>
                  <th className={TH_CLASS}>SHA-256</th>
                  <th className={TH_CLASS}>错误</th>
                  <th className={TH_CLASS}>操作</th>
                </tr>
              </thead>
              <tbody>
                {runs.items.map((run) => (
                  <tr key={run.id}>
                    <td className={TD_CLASS}>#{run.id}</td>
                    <td className={TD_CLASS}>
                      <Badge tone={RUN_STATE_TONE[run.state]}>
                        {RUN_STATE_LABEL[run.state]}
                      </Badge>
                    </td>
                    <td className={TD_CLASS}>{run.trigger || '—'}</td>
                    <td className={TD_CLASS} title={run.started_at}>
                      {formatTimestamp(run.started_at)}
                    </td>
                    <td className={TD_CLASS} title={run.finished_at ?? undefined}>
                      {formatTimestamp(run.finished_at)}
                    </td>
                    <td className={TD_CLASS}>{run.node_count}</td>
                    <td className={TD_CLASS}>
                      {run.diff.added.length} / {run.diff.removed.length} /{' '}
                      {run.diff.changed.length}
                    </td>
                    <td className={TD_CLASS} title={run.sha256}>
                      <span className="font-mono text-xs">{shortSha(run.sha256)}</span>
                    </td>
                    <td className={`${TD_CLASS} max-w-xs`}>
                      {run.error ? (
                        <span className="text-danger" title={run.error}>
                          {run.error}
                        </span>
                      ) : (
                        '—'
                      )}
                    </td>
                    <td className={TD_CLASS}>
                      <Button
                        className="px-2 py-1 text-xs"
                        aria-pressed={selectedRunId === run.id}
                        onClick={() => setSelectedRunId(run.id)}
                      >
                        {run.state === 'suspect' ? '查看并处理' : '查看差值'}
                      </Button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {selectedRunId !== null ? (
        <SelectedRunPanel
          sourceId={sourceId}
          runId={selectedRunId}
          approving={approveMutation.isPending}
          onApprove={(runId) => approveMutation.mutate(runId)}
        />
      ) : (
        <p className="text-sm text-text-muted">选择一条运行记录查看差值；疑似变更在此应用。</p>
      )}
    </section>
  );
}
