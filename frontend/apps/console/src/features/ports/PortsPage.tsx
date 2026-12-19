import { useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button, Badge, ErrorBanner, type BadgeTone } from './ui';
import {
  PORT_QUERY_KEYS,
  apiErrorMessage,
  chainsQueryOptions,
  deleteEntry,
  entriesQueryOptions,
  isPreconditionFailure,
  patchEntry,
  preconditionMessage,
  type Entry,
  type EntryFilter,
  type ListenerState,
} from './api';
import {
  ENTRY_MODE_LABELS,
  STRATEGY_LABELS,
  chainModeLabel,
  chainModeOf,
} from './labels';
import { EntryFormDialog, type EntryFormPreset } from './EntryFormDialog';
import { AccountsDrawer } from './AccountsDrawer';
import { ConfirmDialog } from './ConfirmDialog';
import { EntryProbeControl } from './EntryProbeControl';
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
  if (filter.protocols.length > 0) {
    parts.push(`协议 ${filter.protocols.join(', ')}`);
  }
  if (filter.source_ids.length > 0) {
    parts.push(`来源 ${filter.source_ids.map((id) => `#${id}`).join(', ')}`);
  }
  if (filter.tags.length > 0) {
    parts.push(`标签 ${filter.tags.join(', ')}`);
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
  const [deleteTarget, setDeleteTarget] = useState<Entry | null>(null);

  const entriesQuery = useQuery(entriesQueryOptions);
  const chainsQuery = useQuery(chainsQueryOptions);

  const entries = entriesQuery.data ?? [];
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

  useEffect(() => {
    return streamManager.addEventListener((event) => {
      if (
        event.event === 'entry.listener_changed' ||
        event.event === 'engine.rebuilt'
      ) {
        void queryClient.invalidateQueries({
          queryKey: PORT_QUERY_KEYS.entries,
        });
      }
    });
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
        <Button variant="primary" onClick={openCreate}>
          新建条目
        </Button>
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

        {entriesQuery.isSuccess && entries.length === 0 ? (
          <div className="flex flex-col items-center gap-3 p-8 text-sm text-text-muted">
            <p>还没有端口条目。</p>
            <Button variant="primary" onClick={openCreate}>
              新建第一个条目
            </Button>
          </div>
        ) : null}

        {entriesQuery.isSuccess && entries.length > 0 ? (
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
              <tbody className="divide-y divide-border">
                {entries.map((entry) => (
                  <tr key={entry.id} className="align-top">
                    <td className="px-4 py-3">
                      <div className="font-medium">{entry.name}</div>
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
                    </td>
                    <td className="max-w-[16rem] px-4 py-3 text-xs text-text-muted">
                      {entry.mode === 'random' || entry.mode === 'sticky'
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
    </div>
  );
}
