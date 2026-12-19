import { useEffect, useMemo, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Badge,
  Button,
  ConfirmDialog,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
  type BadgeTone,
} from '@proxy-pool/ui';
import {
  CHAIN_QUERY_KEYS,
  chainCandidatesQueryOptions,
  chainsQueryOptions,
  deleteChain,
  describeError,
  type Chain,
  type ChainMode,
} from './api';
import { ChainFormDialog } from './ChainFormDialog';
import { ChainCandidatesDrawer } from './ChainCandidatesDrawer';

const MODE_TABS: ReadonlyArray<{ value: ChainMode; label: string }> = [
  { value: 'fixed', label: '固定路径' },
  { value: 'auto', label: '整路径自动（末跳可变）' },
  { value: 'node', label: '节点链路优化（落地固定）' },
];

const MODE_LABELS: Record<ChainMode, string> = {
  fixed: '固定',
  auto: '自动',
  node: '节点优化',
};

const MODE_TONES: Record<ChainMode, BadgeTone> = {
  fixed: 'neutral',
  auto: 'info',
  node: 'success',
};

function chainMode(chain: Pick<Chain, 'mode'>): ChainMode {
  return chain.mode ?? 'fixed';
}

function readChainSearch(): { mode: ChainMode; landingNodeKey?: string } {
  if (typeof window === 'undefined') return { mode: 'fixed' };
  const params = new URLSearchParams(window.location.search);
  const raw = params.get('mode');
  const mode: ChainMode =
    raw === 'fixed' || raw === 'auto' || raw === 'node' ? raw : 'fixed';
  const landing = params.get('landing_node_key')?.trim();
  return { mode, ...(landing ? { landingNodeKey: landing } : {}) };
}

function writeChainSearch(mode: ChainMode): void {
  if (typeof window === 'undefined') return;
  const params = new URLSearchParams(window.location.search);
  params.set('mode', mode);
  params.delete('landing_node_key');
  const query = params.toString();
  window.history.replaceState(
    null,
    '',
    `${window.location.pathname}${query ? `?${query}` : ''}`,
  );
}

function formatFilter(filter: Chain['filter']): string {
  if (!filter) return '未过滤（全部候选）';
  const parts: string[] = [];
  if (filter.countries.length > 0) parts.push(`国家 ${filter.countries.join(', ')}`);
  if (filter.protocols.length > 0) parts.push(`协议 ${filter.protocols.join(', ')}`);
  if (filter.source_ids.length > 0) {
    parts.push(`来源 ${filter.source_ids.map((id) => `#${id}`).join(', ')}`);
  }
  if (filter.tags.length > 0) parts.push(`标签 ${filter.tags.join(', ')}`);
  return parts.length > 0 ? parts.join(' · ') : '未过滤（全部候选）';
}

function formatHops(chain: Chain): string {
  if (chain.hops.length === 0) {
    return chainMode(chain) === 'fixed' ? '—' : '尚未选出候选';
  }
  return chain.hops.join(' → ');
}

function CandidateCount({ chainId }: { chainId: number }) {
  const query = useQuery({
    ...chainCandidatesQueryOptions(chainId),
    staleTime: 30_000,
  });
  if (query.isPending) return <span className="text-xs text-text-muted">…</span>;
  if (query.isError) {
    return (
      <span className="text-xs text-text-muted" title={describeError(query.error)}>
        —
      </span>
    );
  }
  return <span className="font-mono text-xs">{query.data?.length ?? 0}</span>;
}

const LINK_BUTTON =
  'inline-flex h-8 items-center justify-center whitespace-nowrap rounded-md border border-border-strong bg-transparent px-3.5 text-[13px] font-medium text-text hover:bg-hover';

export function ChainsPage() {
  const queryClient = useQueryClient();
  const chainsQuery = useQuery(chainsQueryOptions);
  const [initialSearch] = useState(() => readChainSearch());
  const [mode, setMode] = useState<ChainMode>(initialSearch.mode);
  const [pageError, setPageError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [formState, setFormState] = useState<{
    chain: Chain | null;
    initialMode?: ChainMode;
    initialLandingNodeKey?: string;
  } | null>(() =>
    initialSearch.mode === 'node' && initialSearch.landingNodeKey
      ? {
          chain: null,
          initialMode: 'node',
          initialLandingNodeKey: initialSearch.landingNodeKey,
        }
      : null,
  );
  const [candidateChainId, setCandidateChainId] = useState<number | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<Chain | null>(null);

  useEffect(() => {
    if (!initialSearch.landingNodeKey) return;
    // Consume the one-shot landing prefill so a reload does not reopen the dialog.
    const params = new URLSearchParams(window.location.search);
    params.set('mode', 'node');
    params.delete('landing_node_key');
    const query = params.toString();
    window.history.replaceState(
      null,
      '',
      `${window.location.pathname}${query ? `?${query}` : ''}`,
    );
  }, [initialSearch.landingNodeKey]);

  const chains = useMemo(() => chainsQuery.data ?? [], [chainsQuery.data]);
  const candidateChain =
    candidateChainId == null
      ? null
      : chains.find((chain) => chain.id === candidateChainId) ?? null;

  function refreshAll(): void {
    void queryClient.invalidateQueries({ queryKey: CHAIN_QUERY_KEYS.list });
  }

  const deleteMutation = useMutation({
    mutationFn: (chain: Chain) => deleteChain(chain.id, chain.revision),
    onSuccess: (_, chain) => {
      setDeleteTarget(null);
      setPageError(null);
      setNotice(`链路「${chain.name}」已删除。`);
      if (candidateChainId === chain.id) setCandidateChainId(null);
      refreshAll();
    },
  });

  const counts = useMemo(() => {
    const result: Record<ChainMode, number> = { fixed: 0, auto: 0, node: 0 };
    for (const chain of chains) result[chainMode(chain)] += 1;
    return result;
  }, [chains]);

  function changeMode(next: string): void {
    const value = next as ChainMode;
    setMode(value);
    writeChainSearch(value);
  }

  function openCreate(): void {
    setPageError(null);
    setNotice(null);
    setFormState({ chain: null, initialMode: mode });
  }

  function openEdit(chain: Chain): void {
    setPageError(null);
    setNotice(null);
    setFormState({ chain });
  }

  async function handleConfirmDelete(): Promise<void> {
    if (!deleteTarget) return;
    await deleteMutation.mutateAsync(deleteTarget);
  }

  function handleDeleteError(error: unknown): void {
    setDeleteTarget(null);
    setPageError(`删除链路失败：${describeError(error)}`);
    refreshAll();
  }

  function renderList(list: Chain[]) {
    if (chainsQuery.isPending) {
      return (
        <p role="status" className="p-5 text-sm text-text-muted">
          链路加载中…
        </p>
      );
    }
    if (chainsQuery.isError) {
      return (
        <div className="space-y-3 p-5">
          <p role="alert" className="text-sm text-danger">
            加载链路失败：{describeError(chainsQuery.error)}
          </p>
          <Button onClick={() => void chainsQuery.refetch()}>重试</Button>
        </div>
      );
    }
    if (chains.length === 0) {
      return (
        <div className="flex flex-col items-center gap-3 p-8 text-sm text-text-muted">
          <p>还没有链路。</p>
          <Button variant="primary" onClick={openCreate}>
            新建第一条链路
          </Button>
        </div>
      );
    }
    if (list.length === 0) {
      return (
        <div className="flex flex-col items-center gap-3 p-8 text-sm text-text-muted">
          <p>该分类下暂无链路。</p>
          <Button variant="primary" onClick={openCreate}>
            新建链路
          </Button>
        </div>
      );
    }
    return (
      <div className="overflow-x-auto">
        <table
          className="w-full min-w-[1180px] border-collapse text-left text-sm"
          aria-label="链路列表"
        >
          <thead className="bg-surface-muted text-xs uppercase text-text-muted">
            <tr>
              <th scope="col" className="px-4 py-2.5 font-medium">名称</th>
              <th scope="col" className="px-4 py-2.5 font-medium">模式</th>
              <th scope="col" className="px-4 py-2.5 font-medium">启用 / 健康</th>
              <th scope="col" className="px-4 py-2.5 font-medium">路径 / 过滤</th>
              <th scope="col" className="px-4 py-2.5 font-medium">候选数</th>
              <th scope="col" className="px-4 py-2.5 font-medium">操作</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border">
            {list.map((chain) => {
              const chainModeValue = chainMode(chain);
              const isAuto = chainModeValue === 'auto';
              const isNode = chainModeValue === 'node';
              const supportsCandidates = isAuto || isNode;
              return (
                <tr key={chain.id} className="align-top">
                  <td className="px-4 py-3">
                    <div className="font-medium">{chain.name}</div>
                    <div className="mt-0.5 flex flex-wrap items-center gap-1.5 font-mono text-xs text-text-muted">
                      <span>#{chain.id}</span>
                      <span className="max-w-[10rem] truncate" title={chain.revision}>
                        rev {chain.revision}
                      </span>
                    </div>
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge tone={MODE_TONES[chainModeValue]}>
                        {MODE_LABELS[chainModeValue]}
                      </Badge>
                      <span className="font-mono text-xs text-text-muted">
                        {chainModeValue}
                      </span>
                    </div>
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge tone={chain.enabled ? 'success' : 'neutral'}>
                        {chain.enabled ? '已启用' : '已停用'}
                      </Badge>
                      <StatusBadge status={chain.health.state} />
                    </div>
                    {chain.health.latency_ms != null ? (
                      <div className="mt-1 font-mono text-xs text-text-muted">
                        {chain.health.latency_ms} ms
                      </div>
                    ) : null}
                  </td>
                  <td className="max-w-[28rem] px-4 py-3">
                    {isNode ? (
                      <div className="space-y-1">
                        <div className="text-xs">
                          落地节点：
                          <code className="break-all font-mono">
                            {chain.landing_node_key || '—'}
                          </code>
                          （固定）
                        </div>
                        <div className="flex flex-wrap items-center gap-1.5">
                          <span className="text-xs text-text-muted">当前路径：</span>
                          <code className="break-all font-mono text-xs">
                            {formatHops(chain)}
                          </code>
                        </div>
                        <p className="text-xs text-text-muted">
                          中转过滤（仅作用于中转）：{formatFilter(chain.filter)}
                        </p>
                      </div>
                    ) : (
                      <div className="flex flex-wrap items-center gap-1.5">
                        <code className="break-all font-mono text-xs">
                          {formatHops(chain)}
                        </code>
                      </div>
                    )}
                    {isAuto ? (
                      <p className="mt-1 text-xs text-text-muted">
                        过滤：{formatFilter(chain.filter)}
                      </p>
                    ) : null}
                  </td>
                  <td className="px-4 py-3">
                    {supportsCandidates ? (
                      <CandidateCount chainId={chain.id} />
                    ) : (
                      <span className="text-xs text-text-muted">—</span>
                    )}
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex flex-wrap items-start gap-1.5">
                      {supportsCandidates ? (
                        <Button
                          onClick={() => {
                            setPageError(null);
                            setNotice(null);
                            setCandidateChainId(chain.id);
                          }}
                          aria-label={`查看 ${chain.name} 的候选`}
                        >
                          查看候选
                        </Button>
                      ) : null}
                      {isAuto ? (
                        <a
                          href={`/ports?mode=chain&chain_id=${chain.id}&intent=fastest`}
                          className={LINK_BUTTON}
                          aria-label={`为 ${chain.name} 创建最快代理端口`}
                        >
                          创建最快代理端口
                        </a>
                      ) : null}
                      {isNode ? (
                        <a
                          href={`/ports?mode=chain&chain_id=${chain.id}&intent=landing`}
                          className={LINK_BUTTON}
                          aria-label={`为 ${chain.name} 创建固定落地端口`}
                        >
                          创建固定落地端口
                        </a>
                      ) : null}
                      <Button
                        onClick={() => openEdit(chain)}
                        aria-label={`编辑 ${chain.name}`}
                      >
                        编辑
                      </Button>
                      <Button
                        variant="danger"
                        onClick={() => {
                          setPageError(null);
                          setNotice(null);
                          setDeleteTarget(chain);
                        }}
                        aria-label={`删除 ${chain.name}`}
                      >
                        删除
                      </Button>
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    );
  }

  return (
    <div className="space-y-5">
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold">链路</h1>
          <p className="mt-1 text-sm text-text-muted">
            固定路径使用显式 hops；整路径自动按候选实测选择末跳；节点链路优化固定落地节点，只优化到达它的中转前缀。
          </p>
          {chainsQuery.data ? (
            <p role="status" className="mt-2 text-sm text-text-muted" data-testid="chains-summary">
              共 {chains.length} 条链路 · 固定 {counts.fixed} · 自动 {counts.auto} · 优化{' '}
              {counts.node}
            </p>
          ) : null}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button onClick={refreshAll}>刷新列表</Button>
          <Button variant="primary" onClick={openCreate}>
            新建链路
          </Button>
        </div>
      </header>

      {pageError ? (
        <div
          role="alert"
          className="flex items-start justify-between gap-3 rounded-md border border-danger/40 bg-danger/10 px-3 py-2 text-sm text-danger"
        >
          <span className="min-w-0 break-words">{pageError}</span>
          <button
            type="button"
            onClick={() => setPageError(null)}
            className="shrink-0 rounded px-1 text-xs font-medium underline underline-offset-2"
          >
            关闭
          </button>
        </div>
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
        <Tabs value={mode} onValueChange={changeMode} className="gap-0">
          <TabsList aria-label="链路模式" className="px-3 pt-2">
            {MODE_TABS.map((tab) => (
              <TabsTrigger key={tab.value} value={tab.value}>
                {tab.label}
                <span className="font-mono text-xs text-text-muted">
                  {counts[tab.value]}
                </span>
              </TabsTrigger>
            ))}
          </TabsList>
          {MODE_TABS.map((tab) => (
            <TabsContent key={tab.value} value={tab.value}>
              {renderList(chains.filter((chain) => chainMode(chain) === tab.value))}
            </TabsContent>
          ))}
        </Tabs>
      </section>

      {formState ? (
        <ChainFormDialog
          chain={formState.chain}
          initialMode={formState.initialMode}
          initialLandingNodeKey={formState.initialLandingNodeKey}
          onClose={() => setFormState(null)}
          onSaved={(saved) => {
            setFormState(null);
            setPageError(null);
            const savedMode = chainMode(saved);
            setMode(savedMode);
            writeChainSearch(savedMode);
            setNotice(
              formState.chain
                ? `链路「${saved.name}」已更新。`
                : `链路「${saved.name}」已创建。`,
            );
            refreshAll();
          }}
          onConflict={() => refreshAll()}
        />
      ) : null}

      {candidateChain ? (
        <ChainCandidatesDrawer
          chain={candidateChain}
          onClose={() => setCandidateChainId(null)}
        />
      ) : null}

      <ConfirmDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) setDeleteTarget(null);
        }}
        title="删除链路"
        description={
          deleteTarget ? (
            <>
              确认删除链路 <strong>{deleteTarget.name}</strong>（#{deleteTarget.id}）？
              该操作不可撤销；被端口条目或账号引用的链路会被服务端拒绝（409）。
            </>
          ) : null
        }
        confirmLabel="确认删除"
        variant="danger"
        onConfirm={handleConfirmDelete}
        onError={handleDeleteError}
      />
    </div>
  );
}
