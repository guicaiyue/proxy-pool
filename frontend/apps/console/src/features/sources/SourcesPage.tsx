import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { useState } from 'react';
import { formatTimestamp } from '../../shared/format/format';
import { operationQueryKey } from '../../shared/operations';
import {
  deleteSource,
  describeError,
  isPreconditionFailed,
  patchSource,
  refreshSource,
  sourceKeys,
  sourceRunQueryOptions,
  sourcesQueryOptions,
  type Operation,
  type Source,
} from './api';
import { RUN_STATE_LABEL, RUN_STATE_TONE, SOURCE_KIND_LABEL } from './labels';
import { OperationProgress } from './OperationProgress';
import { SourceForm } from './SourceForm';
import { CARD_CLASS, INPUT_CLASS, TABLE_CLASS, TD_CLASS, TH_CLASS } from './styles';
import { Badge, Banner, Button } from './ui';
import { useSourceRealtime } from './use-source-realtime';

const PAGE_LIMIT = 50;

interface Notice {
  tone: 'info' | 'success' | 'warning' | 'danger';
  text: string;
  reload?: boolean;
}

function LatestRunCell({ source }: { source: Source }) {
  const runId = source.state.last_run_id;
  const query = useQuery({
    ...sourceRunQueryOptions(source.id, runId ?? 0),
    enabled: runId !== null,
  });
  if (runId === null) {
    return <span className="text-text-muted">—</span>;
  }
  if (!query.data) {
    return (
      <span className="text-xs text-text-muted" title={query.isError ? '读取最近运行失败' : undefined}>
        #{runId}
      </span>
    );
  }
  const run = query.data;
  const isSuspect = run.state === 'suspect';
  return (
    <div className="flex flex-wrap items-center gap-2">
      <Badge tone={RUN_STATE_TONE[run.state]}>{RUN_STATE_LABEL[run.state]}</Badge>
      {isSuspect ? (
        <Link
          to="/sources/$id"
          params={{ id: String(source.id) }}
          className="text-xs font-medium text-warning underline"
        >
          处理疑似变更
        </Link>
      ) : null}
    </div>
  );
}

export function SourcesPage() {
  useSourceRealtime();
  const queryClient = useQueryClient();
  const [cursorStack, setCursorStack] = useState<Array<string | undefined>>([undefined]);
  const [filter, setFilter] = useState('');
  const [creating, setCreating] = useState(false);
  const [editing, setEditing] = useState<Source | null>(null);
  const [confirmDeleteId, setConfirmDeleteId] = useState<number | null>(null);
  const [notice, setNotice] = useState<Notice | null>(null);
  const [activeOp, setActiveOp] = useState<{ id: string; sourceName: string } | null>(null);

  const cursor = cursorStack[cursorStack.length - 1];
  const listQuery = useQuery(sourcesQueryOptions({ limit: PAGE_LIMIT, cursor }));

  function reloadAll(): void {
    void queryClient.invalidateQueries({ queryKey: sourceKeys.all });
  }

  function handleMutationError(error: unknown, action: string): void {
    if (isPreconditionFailed(error)) {
      setNotice({
        tone: 'warning',
        text: `${action}失败：来源已被修改（412），请重新加载后再试。`,
        reload: true,
      });
      return;
    }
    setNotice({ tone: 'danger', text: `${action}失败：${describeError(error)}` });
  }

  const refreshMutation = useMutation({
    mutationFn: (source: Source) => refreshSource(source.id),
    onSuccess: (operation, source) => {
      queryClient.setQueryData(operationQueryKey(operation.id), operation);
      setActiveOp({ id: operation.id, sourceName: source.name });
      setNotice(null);
    },
    onError: (error) => handleMutationError(error, '刷新'),
  });

  const toggleMutation = useMutation({
    mutationFn: (source: Source) =>
      patchSource({
        id: source.id,
        revision: source.revision,
        patch: { enabled: !source.enabled },
      }),
    onSuccess: (updated) => {
      setNotice({
        tone: 'success',
        text: `已${updated.enabled ? '启用' : '停用'}来源「${updated.name}」。`,
      });
      reloadAll();
    },
    onError: (error) => handleMutationError(error, '切换启停'),
  });

  const deleteMutation = useMutation({
    mutationFn: (source: Source) => deleteSource({ id: source.id, revision: source.revision }),
    onSuccess: (_data, source) => {
      setConfirmDeleteId(null);
      setNotice({ tone: 'success', text: `已删除来源「${source.name}」。` });
      reloadAll();
    },
    onError: (error) => {
      setConfirmDeleteId(null);
      handleMutationError(error, '删除');
    },
  });

  function handleRefreshTerminal(operation: Operation, sourceName: string): void {
    if (operation.state === 'succeeded') {
      setNotice({ tone: 'success', text: `刷新「${sourceName}」完成。` });
    } else if (operation.state === 'failed') {
      setNotice({
        tone: 'danger',
        text: `刷新「${sourceName}」失败：${operation.error?.detail ?? '操作失败'}`,
      });
    } else {
      setNotice({ tone: 'warning', text: `刷新「${sourceName}」已取消。` });
    }
    reloadAll();
  }

  function handleSaved(saved: Source): void {
    setCreating(false);
    setEditing(null);
    setNotice({ tone: 'success', text: `已保存来源「${saved.name}」。` });
    reloadAll();
  }

  const items = listQuery.data?.items ?? [];
  const keyword = filter.trim().toLowerCase();
  const visible = keyword
    ? items.filter(
        (source) =>
          source.name.toLowerCase().includes(keyword) ||
          source.url.toLowerCase().includes(keyword) ||
          source.content.toLowerCase().includes(keyword),
      )
    : items;

  return (
    <section className="space-y-4">
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold">来源</h1>
          <p className="mt-1 text-sm text-text-muted">
            订阅（URL / 本地文件）或手动节点来源；手动节点保存即应用，订阅疑似变更在来源详情页处理。
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button onClick={reloadAll}>刷新列表</Button>
          <Button
            variant="primary"
            onClick={() => {
              setEditing(null);
              setCreating(true);
            }}
          >
            新建来源
          </Button>
        </div>
      </header>

      {notice ? (
        <Banner
          tone={notice.tone}
          actions={
            notice.reload ? (
              <Button onClick={reloadAll} className="px-2 py-1 text-xs">
                重新加载
              </Button>
            ) : undefined
          }
        >
          {notice.text}
        </Banner>
      ) : null}

      {activeOp ? (
        <OperationProgress
          operationId={activeOp.id}
          label={`刷新来源「${activeOp.sourceName}」`}
          onTerminal={(operation) =>
            handleRefreshTerminal(operation, activeOp.sourceName)
          }
        />
      ) : null}

      {creating ? (
        <SourceForm
          key="create"
          onSaved={handleSaved}
          onCancel={() => {
            setCreating(false);
          }}
        />
      ) : null}

      {editing ? (
        <SourceForm
          key={`edit-${editing.id}`}
          source={editing}
          onSaved={handleSaved}
          onCancel={() => {
            setEditing(null);
          }}
        />
      ) : null}

      <div className="flex flex-wrap items-center gap-2">
        <label htmlFor="source-filter" className="text-xs font-medium text-text-muted">
          筛选当前页
        </label>
        <input
          id="source-filter"
          className={`${INPUT_CLASS} max-w-xs`}
          value={filter}
          onChange={(event) => setFilter(event.target.value)}
          placeholder="按名称、URL 或内容过滤"
        />
      </div>

      {listQuery.isPending ? (
        <p role="status" className="text-sm text-text-muted">
          加载中…
        </p>
      ) : listQuery.isError ? (
        <Banner
          tone="danger"
          actions={<Button onClick={reloadAll}>重试</Button>}
        >
          加载来源失败：{describeError(listQuery.error)}
        </Banner>
      ) : (
        <>
          <div className={`${CARD_CLASS} overflow-x-auto`}>
            {visible.length === 0 ? (
              <p className="p-4 text-sm text-text-muted">
                {items.length === 0
                  ? '暂无来源。点击“新建来源”添加订阅、本地文件或手动节点来源。'
                  : '当前页没有匹配的来源。'}
              </p>
            ) : (
              <table className={TABLE_CLASS}>
                <thead>
                  <tr>
                    <th className={TH_CLASS}>名称</th>
                    <th className={TH_CLASS}>URL / 内容</th>
                    <th className={TH_CLASS}>类型</th>
                    <th className={TH_CLASS}>启用</th>
                    <th className={TH_CLASS}>计划</th>
                    <th className={TH_CLASS}>最近成功</th>
                    <th className={TH_CLASS}>节点数</th>
                    <th className={TH_CLASS}>最近运行</th>
                    <th className={TH_CLASS}>revision</th>
                    <th className={TH_CLASS}>操作</th>
                  </tr>
                </thead>
                <tbody>
                  {visible.map((source) => (
                    <tr key={source.id}>
                      <td className={TD_CLASS}>
                        <Link
                          to="/sources/$id"
                          params={{ id: String(source.id) }}
                          className="font-medium text-primary hover:underline"
                        >
                          {source.name}
                        </Link>
                        <div className="text-xs text-text-muted">#{source.id}</div>
                      </td>
                      <td className={`${TD_CLASS} max-w-xs`}>
                        {source.kind === 'manual' ? (
                          <span className="text-xs text-text-muted">
                            内联节点内容（{source.content.length} 字符）
                          </span>
                        ) : (
                          <span
                            className="block truncate font-mono text-xs"
                            title={source.url}
                          >
                            {source.url}
                          </span>
                        )}
                      </td>
                      <td className={TD_CLASS}>{SOURCE_KIND_LABEL[source.kind]}</td>
                      <td className={TD_CLASS}>
                        <Badge tone={source.enabled ? 'success' : 'neutral'}>
                          {source.enabled ? '已启用' : '已停用'}
                        </Badge>
                      </td>
                      <td className={TD_CLASS}>
                        {source.kind === 'manual'
                          ? '保存时应用'
                          : source.schedule.interval_seconds > 0
                            ? `每 ${source.schedule.interval_seconds} 秒`
                            : '默认间隔'}
                      </td>
                      <td className={TD_CLASS} title={source.state.last_ok_at ?? undefined}>
                        {formatTimestamp(source.state.last_ok_at)}
                      </td>
                      <td className={TD_CLASS}>{source.state.node_count}</td>
                      <td className={TD_CLASS}>
                        <LatestRunCell source={source} />
                      </td>
                      <td className={TD_CLASS}>
                        <code className="text-xs">{source.revision}</code>
                      </td>
                      <td className={TD_CLASS}>
                        <div className="flex flex-wrap items-center gap-1">
                          <Link
                            to="/sources/$id"
                            params={{ id: String(source.id) }}
                            className="rounded-md border border-border px-2 py-1 text-xs hover:bg-surface-muted"
                          >
                            查看
                          </Link>
                          <Button
                            className="px-2 py-1 text-xs"
                            disabled={refreshMutation.isPending}
                            onClick={() => refreshMutation.mutate(source)}
                          >
                            刷新
                          </Button>
                          <Button
                            className="px-2 py-1 text-xs"
                            onClick={() => {
                              setCreating(false);
                              setEditing(source);
                            }}
                          >
                            编辑
                          </Button>
                          <Button
                            className="px-2 py-1 text-xs"
                            disabled={toggleMutation.isPending}
                            onClick={() => toggleMutation.mutate(source)}
                          >
                            {source.enabled ? '停用' : '启用'}
                          </Button>
                          {confirmDeleteId === source.id ? (
                            <>
                              <Button
                                variant="danger"
                                className="px-2 py-1 text-xs"
                                disabled={deleteMutation.isPending}
                                onClick={() => deleteMutation.mutate(source)}
                              >
                                确认删除
                              </Button>
                              <Button
                                variant="ghost"
                                className="px-2 py-1 text-xs"
                                onClick={() => setConfirmDeleteId(null)}
                              >
                                取消
                              </Button>
                            </>
                          ) : (
                            <Button
                              variant="danger"
                              className="px-2 py-1 text-xs"
                              onClick={() => setConfirmDeleteId(source.id)}
                            >
                              删除
                            </Button>
                          )}
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-text-muted">
            <span>
              显示 {visible.length} 条
              {keyword ? `（当前页共 ${items.length} 条，仅在前端过滤当前页）` : ''}
            </span>
            <div className="flex items-center gap-2">
              <Button
                className="px-2 py-1 text-xs"
                disabled={cursorStack.length <= 1}
                onClick={() => setCursorStack((stack) => (stack.length > 1 ? stack.slice(0, -1) : stack))}
              >
                上一页
              </Button>
              <Button
                className="px-2 py-1 text-xs"
                disabled={!listQuery.data?.next_cursor}
                onClick={() => {
                  const next = listQuery.data?.next_cursor;
                  if (next) setCursorStack((stack) => [...stack, next]);
                }}
              >
                下一页
              </Button>
            </div>
          </div>
        </>
      )}
    </section>
  );
}
