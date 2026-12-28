import { useEffect, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button, Badge, ErrorBanner, type BadgeTone } from './ui';
import {
  PORT_QUERY_KEYS,
  apiErrorMessage,
  categoriesQueryOptions,
  chainsQueryOptions,
  createEntryCategory,
  deleteEntryCategory,
  deleteEntry,
  entriesQueryOptions,
  isPreconditionFailure,
  patchEntry,
  patchEntryCategory,
  preconditionMessage,
  type Entry,
  type EntryCategory,
  type EntryFilter,
  type ListenerState,
} from './api';
import {
  ENTRY_MODE_LABELS,
  STRATEGY_LABELS,
  chainModeLabel,
  chainModeOf,
  failoverRankLabel,
  requiredServiceLabel,
} from './labels';
import { EntryFormDialog, type EntryFormPreset } from './EntryFormDialog';
import { AccountsDrawer } from './AccountsDrawer';
import { CategoryDialog } from './CategoryDialog';
import { EntryCandidatesDrawer } from './EntryCandidatesDrawer';
import { ConfirmDialog } from './ConfirmDialog';
import { EntryProbeControl } from './EntryProbeControl';
import { groupEntriesByCategory } from './grouping';
import { TIER_LABELS } from './nodeLabels';
import { streamManager } from '../../shared/realtime';

const LISTENER_LABELS: Record<ListenerState, string> = {
  starting: '启动中',
  running: '运行中',
  stopped: '已停止',
  error: '错误',
};

const LISTENER_TONES: Record<ListenerState, BadgeTone> = {
  starting: 'warning',
  running: 'success',
  stopped: 'neutral',
  error: 'danger',
};

function formatFilterSummary(filter: EntryFilter): string {
  const parts: string[] = [];
  if (filter.countries.length > 0) {
    parts.push(`国家 ${filter.countries.join(', ')}`);
  }
  if ((filter.exclude_countries ?? []).length > 0) {
    parts.push(`排除 ${(filter.exclude_countries ?? []).join(', ')}`);
  }
  if (filter.protocols.length > 0) {
    parts.push(`协议 ${filter.protocols.join(', ')}`);
  }
  if (filter.source_ids.length > 0) {
    parts.push(`来源 ${filter.source_ids.map((id) => `#${id}`).join(', ')}`);
  }
  if (filter.tags.length > 0) {
    parts.push(`标签 ${filter.tags.join(', ')}`);
  }
  if (filter.max_latency_ms != null) {
    parts.push(`延迟 ≤ ${filter.max_latency_ms}ms`);
  }
  const families = filter.ip_families ?? [];
  if (families.length === 1) {
    parts.push(families[0] === 'v4' ? '仅 IPv4 出口' : '仅 IPv6 出口');
  } else if (families.length > 1) {
    parts.push('IPv4/IPv6 出口');
  }
  const tiers = filter.quality_tiers ?? [];
  if (tiers.length > 0) {
    parts.push(
      `质量 ${tiers.map((tier) => TIER_LABELS[tier] ?? `T${tier}`).join('/')}`,
    );
  }
  const services = filter.required_services ?? [];
  if (services.length > 0) {
    parts.push(`服务 ${services.map(requiredServiceLabel).join('/')}`);
  }
  return parts.length > 0 ? parts.join(' · ') : '未过滤（全部候选）';
}

function readPortsPreset(): EntryFormPreset | null {
  if (typeof window === 'undefined') return null;
  const params = new URLSearchParams(window.location.search);
  if (params.get('mode') !== 'chain') return null;
  const chainId = params.get('chain_id')?.trim();
  if (!chainId || !/^\d+$/.test(chainId)) return null;
  const intent = params.get('intent')?.trim();
  return { mode: 'chain', chainId, ...(intent ? { intent } : {}) };
}

export function PortsPage() {
  const queryClient = useQueryClient();
  const [initialPreset] = useState<EntryFormPreset | null>(() => readPortsPreset());
  const [pageError, setPageError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [formState, setFormState] = useState<{
    entry: Entry | null;
    preset?: EntryFormPreset;
  } | null>(() =>
    initialPreset ? { entry: null, preset: initialPreset } : null,
  );
  const [accountsEntryId, setAccountsEntryId] = useState<number | null>(null);
  const [candidatesEntryId, setCandidatesEntryId] = useState<number | null>(
    null,
  );
  const [deleteTarget, setDeleteTarget] = useState<Entry | null>(null);
  const [categoryDialog, setCategoryDialog] = useState<
    { mode: 'create' } | { mode: 'rename'; category: EntryCategory } | null
  >(null);
  const [categoryError, setCategoryError] = useState<string | null>(null);
  const [categoryDeleteTarget, setCategoryDeleteTarget] =
    useState<EntryCategory | null>(null);

  const entriesQuery = useQuery(entriesQueryOptions);
  const chainsQuery = useQuery(chainsQueryOptions);
  const categoriesQuery = useQuery(categoriesQueryOptions);

  const entries = entriesQuery.data ?? [];
  const categories = categoriesQuery.data ?? [];
  const groups = groupEntriesByCategory(entries, categories);
  const chains = chainsQuery.data ?? [];
  const chainNames = new Map(chains.map((chain) => [chain.id, chain.name]));
  const chainById = new Map(chains.map((chain) => [chain.id, chain]));

  useEffect(() => {
    if (!initialPreset) return;
    const params = new URLSearchParams(window.location.search);
    params.delete('mode');
    params.delete('chain_id');
    params.delete('intent');
    const query = params.toString();
    window.history.replaceState(
      null,
      '',
      `${window.location.pathname}${query ? `?${query}` : ''}`,
    );
  }, [initialPreset]);

  const accountsEntry =
    accountsEntryId == null
      ? null
      : entries.find((entry) => entry.id === accountsEntryId) ?? null;
  const candidatesEntry =
    candidatesEntryId == null
      ? null
      : entries.find((entry) => entry.id === candidatesEntryId) ?? null;

  const accountsEntryIdRef = useRef<number | null>(null);
  useEffect(() => {
    accountsEntryIdRef.current = accountsEntryId;
  }, [accountsEntryId]);
  const candidatesEntryIdRef = useRef<number | null>(null);
  useEffect(() => {
    candidatesEntryIdRef.current = candidatesEntryId;
  }, [candidatesEntryId]);

  useEffect(() => {
    let disposed = false;
    let flushScheduled = false;
    const pendingEventEntries = new Set<number>();
    const running = new Set<string>();
    const dirty = new Set<string>();

    const queryKeyId = (queryKey: readonly unknown[]): string =>
      JSON.stringify(queryKey);

    // Mark one exact query stale without fetching it. An inactive cache is
    // never fetched from here: only a mounted view may refresh itself.
    const markStale = (queryKey: readonly unknown[]): void => {
      void queryClient.invalidateQueries({
        queryKey,
        exact: true,
        refetchType: 'none',
      });
    };

    // Cancel an old read before marking an inactive cache stale. Its response
    // predates the live event, so letting it settle would clear the stale
    // marker (and could overwrite newer data when the view reopens).
    const markInactiveStale = (queryKey: readonly unknown[]): void => {
      void queryClient.cancelQueries({ queryKey, exact: true });
      markStale(queryKey);
    };

    // The single active refresh path: one coalesced loop per exact query key.
    // Events arriving while a read is in flight only mark the key dirty, so
    // the loop performs at most one follow-up read after the current one
    // settles. A first read with no cached data cannot be cancelled by
    // invalidateQueries: wait for its response, then ask once more so the
    // pre-event answer cannot win.
    const refreshTarget = (key: string, queryKey: readonly unknown[]): void => {
      if (running.has(key)) {
        dirty.add(key);
        return;
      }
      running.add(key);
      void (async () => {
        try {
          let coldHandled = false;
          for (;;) {
            if (disposed) return;
            dirty.delete(key);
            const query = queryClient
              .getQueryCache()
              .find({ queryKey, exact: true });
            if (!query?.isActive()) {
              // The view that asked for the refresh is gone; only mark stale.
              markInactiveStale(queryKey);
              break;
            }
            const cold = coldHandled
              ? undefined
              : query.state.fetchStatus === 'fetching' &&
                  query.state.data === undefined &&
                  query.promise
                ? query
                : undefined;
            if (cold?.promise) {
              coldHandled = true;
              await cold.promise.catch(() => undefined);
              continue;
            }
            await queryClient.invalidateQueries({ queryKey, exact: true });
            if (!dirty.has(key)) break;
          }
        } finally {
          running.delete(key);
        }
      })();
    };

    const refreshIfActive = (queryKey: readonly unknown[]): void => {
      const query = queryClient
        .getQueryCache()
        .find({ queryKey, exact: true });
      if (query?.isActive()) {
        refreshTarget(queryKeyId(queryKey), queryKey);
      } else {
        markInactiveStale(queryKey);
      }
    };

    const cachedEntryIDs = (root: readonly unknown[]): Set<number> => {
      const out = new Set<number>();
      for (const query of queryClient.getQueryCache().findAll({ queryKey: root })) {
        const id = query.queryKey[2];
        if (typeof id === 'number') out.add(id);
      }
      return out;
    };

    const flushLiveViews = (eventEntryIDs: readonly number[]): void => {
      if (disposed) return;
      // Refresh each open cached view by its exact per-entry key. An inactive
      // cache is only marked stale: reopening it then reads the fresh answer.
      // This prevents an unrelated old in-flight port from delaying the open
      // one and prevents an inactive account list from keeping stale failover
      // evidence until gc.
      const activeAccounts = accountsEntryIdRef.current;
      const activeCandidates = candidatesEntryIdRef.current;
      const candidateIDs = cachedEntryIDs(PORT_QUERY_KEYS.candidatesRoot);
      const accountIDs = cachedEntryIDs(PORT_QUERY_KEYS.accountsRoot);
      if (activeAccounts != null) {
        accountIDs.add(activeAccounts);
        // The accounts drawer also mounts this entry's candidate list.
        candidateIDs.add(activeAccounts);
      }
      if (activeCandidates != null) candidateIDs.add(activeCandidates);
      for (const entryID of eventEntryIDs) {
        accountIDs.add(entryID);
        candidateIDs.add(entryID);
      }
      for (const entryID of candidateIDs) {
        refreshIfActive(PORT_QUERY_KEYS.candidates(entryID));
      }
      for (const entryID of accountIDs) {
        refreshIfActive(PORT_QUERY_KEYS.accounts(entryID));
      }
    };

    const scheduleLiveRefresh = (eventEntryID?: number): void => {
      if (disposed) return;
      if (eventEntryID != null) pendingEventEntries.add(eventEntryID);
      if (flushScheduled) return;
      flushScheduled = true;
      // Coalesce a synchronous burst (for example one event per managed chain
      // in a sweep) into one read per visible query.
      void Promise.resolve().then(() => {
        flushScheduled = false;
        const entryIDs = [...pendingEventEntries];
        pendingEventEntries.clear();
        flushLiveViews(entryIDs);
      });
    };

    const unsubscribe = streamManager.addEventListener((event) => {
      if (
        event.event === 'entry.listener_changed' ||
        event.event === 'engine.rebuilt'
      ) {
        void queryClient.invalidateQueries({
          queryKey: PORT_QUERY_KEYS.entries,
        });
      }
      // A candidate list and the failover evidence of an open account drawer
      // are live snapshots: a finished probe sweep, a new engine generation
      // or a measured path changes them, so mounted views re-ask while
      // inactive caches are only marked stale. The account list endpoint
      // already returns every account's server-computed failover view in one
      // request; never fetch each account separately.
      if (
        event.event === 'probe.sweep_finished' ||
        event.event === 'engine.rebuilt' ||
        event.event === 'node.access_measured' ||
        event.event === 'entry.listener_changed' ||
        event.event === 'account.failover_switched'
      ) {
        let entryID: number | undefined;
        if (typeof event.data === 'string') {
          try {
            const payload = JSON.parse(event.data) as {
              data?: { entry_id?: unknown };
              entry_id?: unknown;
            };
            const data = payload.data ?? payload;
            if (typeof data.entry_id === 'number') {
              entryID = data.entry_id;
            }
          } catch {
            entryID = undefined;
          }
        }
        scheduleLiveRefresh(entryID);
      }
    });
    return () => {
      disposed = true;
      unsubscribe();
      // Any refresh loop still waiting on a cold/in-flight read belongs to
      // the page that is unmounting. Cancel that old read and mark the exact
      // cache stale before the next page mounts, otherwise the pre-event
      // response can settle after navigation and clear the stale marker (or
      // be reused for the five-second cache window).
      for (const key of running) {
        markInactiveStale(JSON.parse(key) as readonly unknown[]);
      }
    };
  }, [queryClient]);

  function refreshEntries(): void {
    void queryClient.invalidateQueries({ queryKey: PORT_QUERY_KEYS.entries });
  }

  function reportMutationError(subject: string, error: unknown): void {
    if (isPreconditionFailure(error)) {
      setPageError(preconditionMessage(subject, error));
      refreshEntries();
    } else {
      setPageError(apiErrorMessage(error));
    }
  }

  const toggleMutation = useMutation({
    mutationFn: (entry: Entry) =>
      patchEntry(entry.id, entry.revision, { enabled: !entry.enabled }),
    onMutate: () => {
      setPageError(null);
      setNotice(null);
    },
    onSuccess: (updated) => {
      setNotice(`条目「${updated.name}」已${updated.enabled ? '启用' : '停用'}`);
      refreshEntries();
    },
    onError: (error) => reportMutationError('条目', error),
  });

  const deleteMutation = useMutation({
    mutationFn: (entry: Entry) => deleteEntry(entry.id, entry.revision),
    onSuccess: (_, entry) => {
      setDeleteTarget(null);
      setPageError(null);
      setNotice(`条目「${entry.name}」已删除`);
      setAccountsEntryId((current) =>
        current === entry.id ? null : current,
      );
      refreshEntries();
    },
    onError: (error) => {
      setDeleteTarget(null);
      reportMutationError('条目', error);
    },
  });

  const enabledCount = entries.filter((entry) => entry.enabled).length;
  const runningCount = entries.filter(
    (entry) => entry.listener.state === 'running',
  ).length;
  const errorCount = entries.filter(
    (entry) => entry.listener.state === 'error',
  ).length;

  function openCreate(): void {
    setPageError(null);
    setNotice(null);
    setFormState({ entry: null });
  }

  const createCategoryMutation = useMutation({
    mutationFn: (name: string) => createEntryCategory({ name }),
    onSuccess: (created) => {
      setCategoryDialog(null);
      setCategoryError(null);
      setNotice(`分类「${created.name}」已创建`);
      void queryClient.invalidateQueries({
        queryKey: PORT_QUERY_KEYS.categories,
      });
    },
    onError: (error) => setCategoryError(apiErrorMessage(error)),
  });

  const renameCategoryMutation = useMutation({
    mutationFn: (input: { category: EntryCategory; name: string }) =>
      patchEntryCategory(input.category.id, input.category.revision, {
        name: input.name,
      }),
    onSuccess: (updated) => {
      setCategoryDialog(null);
      setCategoryError(null);
      setNotice(`分类已重命名为「${updated.name}」`);
      void queryClient.invalidateQueries({
        queryKey: PORT_QUERY_KEYS.categories,
      });
    },
    onError: (error) => setCategoryError(apiErrorMessage(error)),
  });

  const deleteCategoryMutation = useMutation({
    mutationFn: (category: EntryCategory) =>
      deleteEntryCategory(category.id, category.revision),
    onSuccess: (_, category) => {
      setCategoryDeleteTarget(null);
      setPageError(null);
      setNotice(`分类「${category.name}」已删除，其中的端口变为未分类`);
      void queryClient.invalidateQueries({
        queryKey: PORT_QUERY_KEYS.categories,
      });
      refreshEntries();
    },
    onError: (error) => {
      setCategoryDeleteTarget(null);
      reportMutationError('分类', error);
    },
  });

  function openEdit(entry: Entry): void {
    setPageError(null);
    setNotice(null);
    setFormState({ entry });
  }

  function chainNameFor(entry: Entry): string {
    if (entry.chain_id == null) return '—';
    const name = chainNames.get(entry.chain_id);
    return name ? `${name}（#${entry.chain_id}）` : `#${entry.chain_id}`;
  }

  return (
    <div className="space-y-5">
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold">端口条目</h1>
          <p className="mt-1 text-sm text-text-muted">
            每个条目是一个带用户名密码认证的本地混合代理监听（SOCKS5 / HTTP）。
          </p>
          {entriesQuery.data ? (
            <p
              role="status"
              className="mt-2 text-sm text-text-muted"
              data-testid="ports-summary"
            >
              共 {entries.length} 个条目 · 启用 {enabledCount} · 监听运行中{' '}
              {runningCount}
              {errorCount > 0 ? ` · 异常 ${errorCount}` : ''}
            </p>
          ) : null}
        </div>
        <div className="flex flex-wrap gap-2">
          <Button
            onClick={() => {
              setCategoryError(null);
              setCategoryDialog({ mode: 'create' });
            }}
          >
            新建分类
          </Button>
          <Button variant="primary" onClick={openCreate}>
            新建条目
          </Button>
        </div>
      </header>

      {pageError ? (
        <ErrorBanner message={pageError} onDismiss={() => setPageError(null)} />
      ) : null}
      {notice ? (
        <p
          role="status"
          className="rounded-md border border-success/40 bg-success/10 px-3 py-2 text-sm text-success"
        >
          {notice}
        </p>
      ) : null}

      <section className="overflow-hidden rounded-lg border border-border bg-surface">
        {entriesQuery.isPending ? (
          <p role="status" className="p-5 text-sm text-text-muted">
            条目加载中…
          </p>
        ) : null}

        {entriesQuery.isError ? (
          <div className="space-y-3 p-5">
            <ErrorBanner
              message={`加载条目失败：${apiErrorMessage(entriesQuery.error)}`}
            />
            <Button onClick={() => void entriesQuery.refetch()}>重试</Button>
          </div>
        ) : null}

        {entriesQuery.isSuccess ? (
          <div className="overflow-x-auto">
            <table
              className="w-full min-w-[1080px] border-collapse text-left text-sm"
              aria-label="端口条目列表"
            >
              <thead className="bg-surface-muted text-xs uppercase text-text-muted">
                <tr>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    名称
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    监听地址
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    模式
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    过滤
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    链
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    监听状态
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    启用
                  </th>
                  <th scope="col" className="px-4 py-2.5 font-medium">
                    操作
                  </th>
                </tr>
              </thead>
              {groups.map((group) => (
                <tbody key={group.key} className="divide-y divide-border">
                  <tr className="bg-surface-muted/70">
                    <th
                      scope="colgroup"
                      colSpan={8}
                      className="px-4 py-2 text-left"
                    >
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-sm font-semibold">
                          {group.category ? group.category.name : '未分类'}
                        </span>
                        {group.category?.system ? (
                          <Badge tone="info">系统</Badge>
                        ) : null}
                        <span className="text-xs font-normal text-text-muted">
                          {group.entries.length} 个端口
                        </span>
                        {group.category ? (
                          <span className="ml-auto flex flex-wrap items-center gap-1.5">
                            <Button
                              onClick={() => {
                                const category = group.category;
                                if (!category) return;
                                setCategoryError(null);
                                setCategoryDialog({
                                  mode: 'rename',
                                  category,
                                });
                              }}
                              aria-label={`重命名分类 ${group.category.name}`}
                            >
                              重命名
                            </Button>
                            {group.category.system ? (
                              <span className="text-xs text-text-muted">
                                系统分类不可删除
                              </span>
                            ) : (
                              <Button
                                variant="danger"
                                onClick={() => {
                                  const category = group.category;
                                  if (!category) return;
                                  setPageError(null);
                                  setNotice(null);
                                  setCategoryDeleteTarget(category);
                                }}
                                aria-label={`删除分类 ${group.category.name}`}
                              >
                                删除分类
                              </Button>
                            )}
                          </span>
                        ) : null}
                      </div>
                    </th>
                  </tr>
                  {group.entries.map((entry) => (
                    <tr key={entry.id} className="align-top">
                      <td className="px-4 py-3">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className="font-medium">{entry.name}</span>
                          {entry.system_slot ? (
                            <Badge tone="neutral">系统</Badge>
                          ) : null}
                        </div>
                        <div className="mt-0.5 flex flex-wrap items-center gap-1.5 font-mono text-xs text-text-muted">
                          <span>#{entry.id}</span>
                          <span
                            className="max-w-[10rem] truncate"
                            title={`revision: ${entry.revision}`}
                          >
                            rev {entry.revision}
                          </span>
                        </div>
                      </td>
                      <td className="px-4 py-3">
                        <code className="whitespace-nowrap rounded bg-surface-muted px-1.5 py-0.5 font-mono text-xs">
                          {entry.listen_host}:{entry.port}
                        </code>
                      </td>
                      <td className="px-4 py-3">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <Badge tone="info">{entry.mode}</Badge>
                          <span className="text-xs text-text-muted">
                            {ENTRY_MODE_LABELS[entry.mode]}
                          </span>
                        </div>
                        {entry.mode === 'random' ? (
                          <div className="mt-1 text-xs text-text-muted">
                            {STRATEGY_LABELS[entry.strategy]}
                          </div>
                        ) : null}
                        {entry.mode === 'specify' ? (
                          <div className="mt-1 text-xs text-text-muted">
                            {entry.failover
                              ? `自动换绑：${failoverRankLabel(entry.failover.rank_by)}${
                                  entry.failover.minimize_reuse
                                    ? ' · 分散出口'
                                    : ''
                                }${
                                  (entry.failover.country_order ?? []).length > 0
                                    ? ` · 国家顺序 ${(entry.failover.country_order ?? []).join('>')}`
                                    : ''
                                }`
                              : '自动换绑：未启用（严格固定）'}
                          </div>
                        ) : null}
                      </td>
                      <td className="max-w-[16rem] px-4 py-3 text-xs text-text-muted">
                        {entry.mode === 'random' ||
                        entry.mode === 'sticky' ||
                        entry.mode === 'specify'
                          ? formatFilterSummary(entry.filter)
                          : '—'}
                      </td>
                      <td className="px-4 py-3 text-xs">
                        {(() => {
                          const chain =
                            entry.chain_id != null
                              ? chainById.get(entry.chain_id)
                              : undefined;
                          if (!chain) return chainNameFor(entry);
                          const mode = chainModeOf(chain);
                          return (
                            <div className="space-y-1">
                              <div className="flex flex-wrap items-center gap-1.5">
                                <span>{`${chain.name}（#${chain.id}）`}</span>
                                <Badge
                                  tone={
                                    mode === 'node'
                                      ? 'success'
                                      : mode === 'auto'
                                        ? 'info'
                                        : 'neutral'
                                  }
                                >
                                  {chainModeLabel(chain)}
                                </Badge>
                              </div>
                              {mode === 'node' ? (
                                <div className="text-text-muted">
                                  落地固定：
                                  <code className="font-mono">
                                    {chain.landing_node_key || '—'}
                                  </code>
                                </div>
                              ) : null}
                            </div>
                          );
                        })()}
                      </td>
                      <td className="px-4 py-3">
                        <Badge tone={LISTENER_TONES[entry.listener.state]}>
                          {LISTENER_LABELS[entry.listener.state]}
                        </Badge>
                        {entry.listener.error ? (
                          <p className="mt-1 max-w-[16rem] break-words text-xs text-danger">
                            {entry.listener.error}
                          </p>
                        ) : null}
                      </td>
                      <td className="px-4 py-3">
                        <input
                          type="checkbox"
                          checked={entry.enabled}
                          onChange={() => toggleMutation.mutate(entry)}
                          disabled={
                            toggleMutation.isPending &&
                            toggleMutation.variables?.id === entry.id
                          }
                          aria-label={`启用 ${entry.name}`}
                          title={entry.enabled ? '点击停用' : '点击启用'}
                          className="h-4 w-4 accent-primary"
                        />
                      </td>
                      <td className="px-4 py-3">
                        <div className="flex flex-wrap items-start gap-1.5">
                          <Button
                            onClick={() => {
                              setPageError(null);
                              setNotice(null);
                              setCandidatesEntryId(entry.id);
                            }}
                            aria-label={`查看 ${entry.name} 的候选节点`}
                          >
                            节点
                          </Button>
                          <Button
                            onClick={() => {
                              setPageError(null);
                              setNotice(null);
                              setAccountsEntryId(entry.id);
                            }}
                            aria-label={`管理 ${entry.name} 的账号`}
                          >
                            账号
                          </Button>
                          <EntryProbeControl
                            entryId={entry.id}
                            entryName={entry.name}
                          />
                          <Button
                            onClick={() => openEdit(entry)}
                            aria-label={`编辑 ${entry.name}`}
                          >
                            编辑
                          </Button>
                          <Button
                            variant="danger"
                            disabled={group.category?.system === true}
                            title={
                              group.category?.system
                                ? '系统类别下的端口不可删除，可停用该条目'
                                : undefined
                            }
                            onClick={() => {
                              setPageError(null);
                              setNotice(null);
                              setDeleteTarget(entry);
                            }}
                            aria-label={`删除 ${entry.name}`}
                          >
                            删除
                          </Button>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              ))}
              {entries.length === 0 ? (
                <tbody>
                  <tr>
                    <td
                      colSpan={8}
                      className="px-4 py-8 text-center text-sm text-text-muted"
                    >
                      <div className="flex flex-col items-center gap-3">
                        <p>还没有端口条目。</p>
                        <Button variant="primary" onClick={openCreate}>
                          新建第一个条目
                        </Button>
                      </div>
                    </td>
                  </tr>
                </tbody>
              ) : null}
            </table>
          </div>
        ) : null}
      </section>

      {chainsQuery.isError ? (
        <p className="text-xs text-text-muted">
          链路列表加载失败，条目仍可管理；链名称暂以 #id 显示。
        </p>
      ) : null}

      {formState ? (
        <EntryFormDialog
          entry={formState.entry}
          preset={formState.preset}
          onClose={() => setFormState(null)}
          onSaved={(message) => {
            setPageError(null);
            setNotice(message);
          }}
          onConflict={refreshEntries}
        />
      ) : null}

      {accountsEntry ? (
        <AccountsDrawer
          entry={accountsEntry}
          onClose={() => setAccountsEntryId(null)}
        />
      ) : null}

      {candidatesEntry ? (
        <EntryCandidatesDrawer
          entry={candidatesEntry}
          onClose={() => setCandidatesEntryId(null)}
        />
      ) : null}

      {deleteTarget ? (
        <ConfirmDialog
          title="删除条目"
          description={
            <>
              确认删除条目 <strong>{deleteTarget.name}</strong>（
              <code className="font-mono">
                {deleteTarget.listen_host}:{deleteTarget.port}
              </code>
              ）？该操作不可撤销，其监听将停止。
            </>
          }
          confirmLabel="确认删除"
          pending={deleteMutation.isPending}
          onCancel={() => setDeleteTarget(null)}
          onConfirm={() => deleteMutation.mutate(deleteTarget)}
        />
      ) : null}

      {categoryDialog ? (
        <CategoryDialog
          mode={categoryDialog.mode}
          initialName={
            categoryDialog.mode === 'rename'
              ? categoryDialog.category.name
              : undefined
          }
          pending={
            createCategoryMutation.isPending || renameCategoryMutation.isPending
          }
          error={categoryError}
          onSubmit={(name) => {
            setCategoryError(null);
            if (categoryDialog.mode === 'create') {
              createCategoryMutation.mutate(name);
            } else {
              renameCategoryMutation.mutate({
                category: categoryDialog.category,
                name,
              });
            }
          }}
          onCancel={() => {
            setCategoryDialog(null);
            setCategoryError(null);
          }}
        />
      ) : null}

      {categoryDeleteTarget ? (
        <ConfirmDialog
          title="删除分类"
          description={
            <>
              确认删除分类 <strong>{categoryDeleteTarget.name}</strong>
              ？该分类下的端口不会被删除，会变为「未分类」。
            </>
          }
          confirmLabel="确认删除"
          pending={deleteCategoryMutation.isPending}
          onCancel={() => setCategoryDeleteTarget(null)}
          onConfirm={() => deleteCategoryMutation.mutate(categoryDeleteTarget)}
        />
      ) : null}
    </div>
  );
}
