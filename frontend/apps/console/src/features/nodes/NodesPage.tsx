import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useMemo, useState } from 'react';
import { formatTimestamp } from '../../shared/format/format';
import {
  bulkUpdateNodes,
  describeApiError,
  isPreconditionFailedError,
  isUnauthorizedError,
  probeNode,
  probeNodes,
  updateNode,
  type CatalogSnapshot,
  type HealthState,
  type NodeStatusView,
  type Operation,
} from './api';
import { NodeDetailDrawer } from './components/NodeDetailDrawer';
import { NodeFilters } from './components/NodeFilters';
import { NodesTable } from './components/NodesTable';
import { ProbeOperationsPanel } from './components/ProbeOperationsPanel';
import {
  DEFAULT_NODE_SORT,
  filterNodes,
  filterOptions,
  hasActiveFilters,
  healthStateAt,
  healthLabel,
  INITIAL_NODE_FILTERS,
  mergeNodes,
  normalizeProbeLadder,
  patchSnapshotNodes,
  patchStatusNodes,
  sortNodes,
  type NodeFilterState,
  type NodeRow,
  type NodeSortState,
  type SortField,
} from './model';
import { settingsQueryOptions } from '../../shared/api/settings';
import {
  nodesListQueryOptions,
  nodeQueryKeys,
  nodeStatusQueryOptions,
  snapshotQueryOptions,
} from './queries';
import { useNodeRealtime } from './realtime';

interface Notice {
  tone: 'success' | 'error' | 'info';
  message: string;
}

const SORT_LABELS: Record<SortField, string> = {
  name: '名称',
  protocol: '协议',
  country: '国家 / 城市',
  health: '健康',
  latency: '生效延迟',
  purity: '纯度',
  tier: '质量层级',
  last_seen: '最后发现',
};

const PRIMARY_BUTTON =
  'rounded-sm border border-primary bg-primary px-3 py-1.5 text-sm font-medium text-primary-contrast hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50';
const SECONDARY_BUTTON =
  'rounded-sm border border-border bg-surface px-3 py-1.5 text-sm font-medium hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-50';

function PageHeading({
  onRefresh,
  refreshing,
  generatedAt,
  snapshotRevision,
  statusRevision,
}: {
  onRefresh: () => void;
  refreshing: boolean;
  generatedAt?: string;
  snapshotRevision?: string;
  statusRevision?: string;
}) {
  return (
    <div className="flex flex-wrap items-start justify-between gap-3">
      <div>
        <h1 className="text-2xl font-semibold">节点</h1>
        <p className="mt-1 text-sm text-text-muted">
          目录快照与健康/画像状态独立加载；未测速与异常禁用分别标记。
        </p>
        <p className="mt-1 text-xs text-text-muted">
          目录 {snapshotRevision ?? '—'} · 状态 {statusRevision ?? '—'} · 生成于{' '}
          {formatTimestamp(generatedAt)}
        </p>
      </div>
      <button
        type="button"
        onClick={onRefresh}
        disabled={refreshing}
        aria-label="刷新节点数据"
        className={SECONDARY_BUTTON}
      >
        {refreshing ? '刷新中…' : '刷新'}
      </button>
    </div>
  );
}

function NoticeBanner({ notice, onClose }: { notice: Notice; onClose: () => void }) {
  const toneClass =
    notice.tone === 'error'
      ? 'border-danger text-danger'
      : notice.tone === 'success'
        ? 'border-success text-success'
        : 'border-info text-info';
  return (
    <div
      role={notice.tone === 'error' ? 'alert' : 'status'}
      className={`flex items-start justify-between gap-3 rounded-md border bg-surface px-3 py-2 text-sm ${toneClass}`}
    >
      <span>{notice.message}</span>
      <button
        type="button"
        onClick={onClose}
        className="shrink-0 rounded-sm border border-border px-1.5 py-0.5 text-xs text-text hover:bg-surface-muted"
      >
        关闭
      </button>
    </div>
  );
}

export function NodesPage() {
  const queryClient = useQueryClient();
  const snapshotQuery = useQuery(snapshotQueryOptions);
  const statusQuery = useQuery(nodeStatusQueryOptions);
  const qualityQuery = useQuery(nodesListQueryOptions);
  // The disable ladder only decorates the abnormal-disable notice; when the
  // settings read fails (or is not loaded yet) the default ladder is used.
  const settingsLadderQuery = useQuery({
    ...settingsQueryOptions(),
    retry: false,
    select: (settings) => settings.node_probe_ladder_s,
  });
  const probeLadderS = normalizeProbeLadder(settingsLadderQuery.data);
  useNodeRealtime();

  const [filters, setFilters] = useState<NodeFilterState>(INITIAL_NODE_FILTERS);
  const [sort, setSort] = useState<NodeSortState>({ ...DEFAULT_NODE_SORT });
  const [pageSize, setPageSize] = useState(50);
  const [page, setPage] = useState(1);
  const [selectedKeys, setSelectedKeys] = useState<Set<string>>(() => new Set());
  const [detailKey, setDetailKey] = useState<string | null>(null);
  const [operations, setOperations] = useState<Operation[]>([]);
  const [notice, setNotice] = useState<Notice | null>(null);

  const allRows = useMemo(
    () => mergeNodes(snapshotQuery.data, statusQuery.data, qualityQuery.data),
    [snapshotQuery.data, statusQuery.data, qualityQuery.data],
  );
  const options = useMemo(() => filterOptions(allRows), [allRows]);
  const filteredRows = useMemo(() => filterNodes(allRows, filters), [allRows, filters]);
  const sortedRows = useMemo(() => sortNodes(filteredRows, sort), [filteredRows, sort]);
  const pageCount = Math.max(1, Math.ceil(sortedRows.length / pageSize));
  const currentPage = Math.min(page, pageCount);
  const pageRows = sortedRows.slice((currentPage - 1) * pageSize, currentPage * pageSize);

  const allKeys = useMemo(() => new Set(allRows.map((node) => node.key)), [allRows]);
  const selectedKeyList = useMemo(
    () => [...selectedKeys].filter((key) => allKeys.has(key)),
    [selectedKeys, allKeys],
  );
  const detailNode = useMemo(
    () => (detailKey ? (allRows.find((node) => node.key === detailKey) ?? null) : null),
    [allRows, detailKey],
  );
  const healthCounts = useMemo(() => {
    const counts: Record<HealthState, number> & { disabled: number } = {
      unknown: 0,
      healthy: 0,
      degraded: 0,
      down: 0,
      disabled: 0,
    };
    for (const node of allRows) {
      counts[healthStateAt(node.health)] += 1;
      if (node.disabled) counts.disabled += 1;
    }
    return counts;
  }, [allRows]);

  const trackOperation = useCallback((operation: Operation) => {
    setOperations((prev) => {
      if (prev.some((item) => item.id === operation.id)) {
        return prev.map((item) => (item.id === operation.id ? operation : item));
      }
      return [operation, ...prev];
    });
  }, []);

  const dismissOperation = useCallback((id: string) => {
    setOperations((prev) => prev.filter((item) => item.id !== id));
  }, []);

  const handleOperationTerminal = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
    void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
  }, [queryClient]);

  const closeDetail = useCallback(() => setDetailKey(null), []);

  const reportMutationError = useCallback(
    (prefix: string, error: unknown) => {
      if (isPreconditionFailedError(error)) {
        void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.snapshot });
        setNotice({
          tone: 'error',
          message: '节点已被其他操作修改，已刷新列表，请重试。',
        });
        return;
      }
      if (isUnauthorizedError(error)) {
        setNotice({ tone: 'error', message: '登录已失效，请重新登录。' });
        return;
      }
      setNotice({ tone: 'error', message: `${prefix}：${describeApiError(error)}` });
    },
    [queryClient],
  );

  const toggleMutation = useMutation({
    mutationFn: (variables: { node: NodeRow }) =>
      updateNode(
        variables.node.key,
        { disabled: !variables.node.disabled },
        variables.node.revision,
      ),
    onSuccess: (updated) => {
      queryClient.setQueryData<CatalogSnapshot>(nodeQueryKeys.snapshot, (prev) =>
        patchSnapshotNodes(prev, [updated]),
      );
      queryClient.setQueryData<NodeStatusView>(nodeQueryKeys.status, (prev) =>
        patchStatusNodes(prev, [updated]),
      );
      setNotice({
        tone: 'success',
        message: `${updated.disabled ? '已停用' : '已启用'} ${updated.name}`,
      });
      void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
    },
    onError: (error) => reportMutationError('更新节点失败', error),
  });

  const bulkMutation = useMutation({
    mutationFn: (variables: { keys: string[]; disabled: boolean }) =>
      bulkUpdateNodes(variables.keys, { disabled: variables.disabled }),
    onSuccess: (result, variables) => {
      queryClient.setQueryData<CatalogSnapshot>(nodeQueryKeys.snapshot, (prev) =>
        patchSnapshotNodes(prev, result.items),
      );
      queryClient.setQueryData<NodeStatusView>(nodeQueryKeys.status, (prev) =>
        patchStatusNodes(prev, result.items),
      );
      setSelectedKeys(new Set());
      setNotice({
        tone: 'success',
        message: `已${variables.disabled ? '停用' : '启用'} ${result.updated} 个节点`,
      });
      void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
    },
    onError: (error) => reportMutationError('批量更新失败', error),
  });

  const probeSingleMutation = useMutation({
    mutationFn: (node: NodeRow) => probeNode(node.key),
    onSuccess: (operation, node) => {
      trackOperation(operation);
      setNotice({
        tone: 'info',
        message: `已提交 ${node.name} 的测速操作`,
      });
    },
    onError: (error) => reportMutationError('提交测速失败', error),
  });

  const probeBulkMutation = useMutation({
    mutationFn: (keys: string[] | undefined) => probeNodes(keys),
    onSuccess: (operation, keys) => {
      trackOperation(operation);
      setNotice({
        tone: 'info',
        message:
          keys && keys.length > 0
            ? `已提交 ${keys.length} 个节点的批量测速`
            : '已提交全量测速',
      });
    },
    onError: (error) => reportMutationError('提交批量测速失败', error),
  });

  const isInitialLoading = snapshotQuery.isPending || statusQuery.isPending;
  const hasFatalError =
    (snapshotQuery.isError && !snapshotQuery.data) ||
    (statusQuery.isError && !statusQuery.data);
  const fatalError = snapshotQuery.error ?? statusQuery.error;
  const backgroundError = snapshotQuery.error ?? statusQuery.error;

  const refreshing = snapshotQuery.isFetching || statusQuery.isFetching;
  const handleRefresh = useCallback(() => {
    setNotice(null);
    void snapshotQuery.refetch();
    void statusQuery.refetch();
    void qualityQuery.refetch();
  }, [snapshotQuery, statusQuery, qualityQuery]);

  if (isInitialLoading && !hasFatalError) {
    return (
      <section className="space-y-4">
        <PageHeading
          onRefresh={handleRefresh}
          refreshing={refreshing}
          generatedAt={snapshotQuery.data?.generated_at}
          snapshotRevision={snapshotQuery.data?.revision}
          statusRevision={statusQuery.data?.revision}
        />
        <div
          role="status"
          className="rounded-md border border-border bg-surface p-6 text-sm text-text-muted"
        >
          正在加载节点目录与健康状态…
        </div>
      </section>
    );
  }

  if (hasFatalError) {
    const unauthorized = isUnauthorizedError(fatalError);
    return (
      <section className="space-y-4">
        <PageHeading
          onRefresh={handleRefresh}
          refreshing={refreshing}
          generatedAt={snapshotQuery.data?.generated_at}
          snapshotRevision={snapshotQuery.data?.revision}
          statusRevision={statusQuery.data?.revision}
        />
        <div
          role="alert"
          className="rounded-md border border-danger bg-surface p-4 text-sm"
        >
          <p className="font-medium text-danger">
            {unauthorized ? '登录已失效' : '加载节点失败'}
          </p>
          <p className="mt-1 text-text-muted">
            {unauthorized
              ? '登录已失效，请重新登录。'
              : describeApiError(fatalError)}
          </p>
          <div className="mt-3">
            {unauthorized ? (
              <a href="/login" className={PRIMARY_BUTTON}>
                重新登录
              </a>
            ) : (
              <button type="button" onClick={handleRefresh} className={SECONDARY_BUTTON}>
                重试
              </button>
            )}
          </div>
        </div>
      </section>
    );
  }

  function updateFilter(patch: Partial<NodeFilterState>) {
    setFilters((prev) => ({ ...prev, ...patch }));
    setPage(1);
    setSelectedKeys(new Set());
  }

  function resetFilters() {
    setFilters(INITIAL_NODE_FILTERS);
    setPage(1);
    setSelectedKeys(new Set());
  }

  function handleSort(field: SortField) {
    setSort((prev) =>
      prev.field === field
        ? { field, dir: prev.dir === 'asc' ? 'desc' : 'asc' }
        : { field, dir: 'asc' },
    );
    setPage(1);
  }

  function handleToggleRow(key: string) {
    setSelectedKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  }

  function handleTogglePage(keys: string[], selected: boolean) {
    setSelectedKeys((prev) => {
      const next = new Set(prev);
      for (const key of keys) {
        if (selected) next.add(key);
        else next.delete(key);
      }
      return next;
    });
  }

  function handleToggleDisabled(node: NodeRow) {
    setNotice(null);
    toggleMutation.mutate({ node });
  }

  function handleProbe(node: NodeRow) {
    setNotice(null);
    probeSingleMutation.mutate(node);
  }

  function handleBulkDisabled(disabled: boolean) {
    if (selectedKeyList.length === 0) return;
    setNotice(null);
    bulkMutation.mutate({ keys: selectedKeyList, disabled });
  }

  function handleBulkProbe() {
    if (selectedKeyList.length === 0) return;
    setNotice(null);
    probeBulkMutation.mutate(selectedKeyList);
  }

  function handleSweep() {
    setNotice(null);
    probeBulkMutation.mutate(undefined);
  }

  const busyToggleKey = toggleMutation.isPending
    ? (toggleMutation.variables?.node.key ?? null)
    : null;
  const busyProbeKey = probeSingleMutation.isPending
    ? (probeSingleMutation.variables?.key ?? null)
    : null;
  const bulkBusy = bulkMutation.isPending || probeBulkMutation.isPending;
  const selectionEmpty = selectedKeyList.length === 0;
  const backgroundErrorUnauthorized = isUnauthorizedError(backgroundError);

  return (
    <section className="space-y-4">
      <PageHeading
        onRefresh={handleRefresh}
        refreshing={refreshing}
        generatedAt={snapshotQuery.data?.generated_at}
        snapshotRevision={snapshotQuery.data?.revision}
        statusRevision={statusQuery.data?.revision}
      />

      {notice ? <NoticeBanner notice={notice} onClose={() => setNotice(null)} /> : null}

      {backgroundError ? (
        <div
          role="alert"
          className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-danger bg-surface px-3 py-2 text-sm text-danger"
        >
          <span>
            {backgroundErrorUnauthorized
              ? '登录已失效，请重新登录。'
              : `刷新失败：${describeApiError(backgroundError)}`}
          </span>
          <button type="button" onClick={handleRefresh} className={SECONDARY_BUTTON}>
            重试
          </button>
        </div>
      ) : null}

      <div className="flex flex-wrap gap-2 text-xs text-text-muted">
        <span>共 {allRows.length} 个节点</span>
        {(['healthy', 'degraded', 'unknown', 'down'] as HealthState[]).map((state) => (
          <span key={state}>
            {healthLabel(state)} {healthCounts[state]}
          </span>
        ))}
        <span>已停用 {healthCounts.disabled}</span>
      </div>

      <NodeFilters
        filters={filters}
        options={options}
        onChange={updateFilter}
        onReset={resetFilters}
      />

      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-sm text-text-muted">
          已选 {selectedKeyList.length} 个节点
        </span>
        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            onClick={handleBulkProbe}
            disabled={selectionEmpty || bulkBusy}
            className={SECONDARY_BUTTON}
          >
            测速所选
          </button>
          <button
            type="button"
            onClick={() => handleBulkDisabled(false)}
            disabled={selectionEmpty || bulkBusy}
            className={SECONDARY_BUTTON}
          >
            批量启用
          </button>
          <button
            type="button"
            onClick={() => handleBulkDisabled(true)}
            disabled={selectionEmpty || bulkBusy}
            className={SECONDARY_BUTTON}
          >
            批量停用
          </button>
          <button
            type="button"
            onClick={handleSweep}
            disabled={probeBulkMutation.isPending}
            title="对全部启用且有来源的节点发起测速"
            className={SECONDARY_BUTTON}
          >
            全量测速
          </button>
          <button
            type="button"
            onClick={() => setSelectedKeys(new Set())}
            disabled={selectedKeys.size === 0}
            className={SECONDARY_BUTTON}
          >
            清除选择
          </button>
        </div>
      </div>

      {allRows.length === 0 ? (
        <div className="rounded-md border border-border bg-surface p-8 text-center text-sm text-text-muted">
          暂无节点。添加来源并刷新后，节点会显示在这里。{' '}
          <a href="/sources" className="text-primary hover:underline">
            前往来源
          </a>
        </div>
      ) : sortedRows.length === 0 ? (
        <div className="rounded-md border border-border bg-surface p-8 text-center text-sm text-text-muted">
          {hasActiveFilters(filters) ? '没有符合筛选条件的节点。' : '暂无节点。'}
          <div className="mt-3">
            <button type="button" onClick={resetFilters} className={SECONDARY_BUTTON}>
              清除筛选
            </button>
          </div>
        </div>
      ) : (
        <>
          <NodesTable
            nodes={pageRows}
            selectedKeys={selectedKeys}
            sort={sort}
            probeLadderS={probeLadderS}
            busyToggleKey={busyToggleKey}
            busyProbeKey={busyProbeKey}
            onSort={handleSort}
            onToggleRow={handleToggleRow}
            onTogglePage={handleTogglePage}
            onToggleDisabled={handleToggleDisabled}
            onProbe={handleProbe}
            onDetail={(node) => setDetailKey(node.key)}
          />
          <div className="flex flex-wrap items-center justify-between gap-2 text-sm text-text-muted">
            <span>
              第 {currentPage} / {pageCount} 页 · 共 {sortedRows.length} 个节点
            </span>
            <span className="text-xs">
              当前排序：{SORT_LABELS[sort.field]}
              {sort.dir === 'asc' ? '升序' : '降序'}
              {sort.field === 'latency' ? '（生效延迟最快在前，未测 / 不可用置后）' : ''}
            </span>
            <div className="flex flex-wrap items-center gap-2">
              <label className="flex items-center gap-1 text-xs">
                <span>每页</span>
                <select
                  value={pageSize}
                  onChange={(event) => {
                    setPageSize(Number(event.target.value));
                    setPage(1);
                  }}
                  aria-label="每页条数"
                  className="rounded-sm border border-border bg-surface px-2 py-1 text-xs text-text"
                >
                  {[25, 50, 100, 200].map((size) => (
                    <option key={size} value={size}>
                      {size}
                    </option>
                  ))}
                </select>
                <span>条</span>
              </label>
              <button
                type="button"
                onClick={() => setPage((prev) => Math.max(1, Math.min(prev, pageCount) - 1))}
                disabled={currentPage <= 1}
                className={SECONDARY_BUTTON}
              >
                上一页
              </button>
              <button
                type="button"
                onClick={() => setPage((prev) => Math.min(pageCount, Math.max(1, prev) + 1))}
                disabled={currentPage >= pageCount}
                className={SECONDARY_BUTTON}
              >
                下一页
              </button>
            </div>
          </div>
        </>
      )}

      <ProbeOperationsPanel
        operations={operations}
        onTerminal={handleOperationTerminal}
        onDismiss={dismissOperation}
      />

      <NodeDetailDrawer node={detailNode} onClose={closeDetail} />
    </section>
  );
}
