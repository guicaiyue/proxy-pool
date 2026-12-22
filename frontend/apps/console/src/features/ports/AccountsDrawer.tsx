import { useId, useState, type FormEvent } from 'react';
import {
  useMutation,
  useQueries,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import { Button, Badge, ErrorBanner, type BadgeTone } from './ui';
import { useEscapeKey } from './useEscapeKey';
import { formatRelativeTime } from '../../shared/format/format';
import {
  PORT_QUERY_KEYS,
  accountQueryOptions,
  accountsQueryOptions,
  apiErrorMessage,
  chainsQueryOptions,
  createAccount,
  deleteAccount,
  isPreconditionFailure,
  nodeDetailQueryOptions,
  patchAccount,
  preconditionMessage,
  revealAccountPassword,
  rotateAccountPassword,
  snapshotQueryOptions,
  type Account,
  type AccountCreate,
  type AccountPatch,
  type AccountTarget,
  type Chain,
  type Entry,
  type NodeDetail,
  type NodeBase,
} from './api';
import {
  ENTRY_ACCOUNT_HINTS,
  ENTRY_MODE_LABELS,
  chainOptionLabel,
  groupChainsByMode,
} from './labels';

const INPUT_CLASS =
  'w-full rounded-md border border-border bg-surface px-3 py-1.5 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';
const LABEL_CLASS = 'block text-sm font-medium text-text';

const NETWORK_TYPE_LABELS: Record<string, string> = {
  residential: '家宽',
  datacenter: '机房',
  mobile: '移动',
  proxy: '代理',
  unknown: '未知',
};

const HEALTH_LABELS: Record<string, string> = {
  healthy: '正常',
  degraded: '降级',
  unknown: '未知',
  down: '不可用',
};

const HEALTH_TONES: Record<string, BadgeTone> = {
  healthy: 'success',
  degraded: 'warning',
  unknown: 'neutral',
  down: 'danger',
};

const PURITY_LABELS: Record<string, string> = {
  clean: '干净',
  moderate: '一般',
  suspicious: '可疑',
  poor: '差',
};

const TIER_LABELS: Record<number, string> = {
  1: 'T1',
  2: 'T2',
  3: 'T3',
};

const TIER_TONES: Record<number, BadgeTone> = {
  1: 'success',
  2: 'info',
  3: 'danger',
};

function ipFamilyOf(exitIp: string): string {
  if (!exitIp) return '';
  if (/^(\d{1,3}\.){3}\d{1,3}$/.test(exitIp)) return 'IPv4';
  if (exitIp.includes(':')) return 'IPv6';
  return '';
}

function latencyTone(latencyMs: number | null): BadgeTone {
  if (latencyMs == null) return 'neutral';
  if (latencyMs <= 200) return 'success';
  if (latencyMs <= 500) return 'info';
  return 'warning';
}

function purityTone(score: number): BadgeTone {
  if (score >= 80) return 'success';
  if (score >= 60) return 'info';
  if (score >= 40) return 'warning';
  return 'danger';
}

/**
 * Target node card for one specify account. The node detail carries the exit
 * IP/country, health latency and quality tier; the snapshot only has the name,
 * so the caller fetches one detail per distinct target node key.
 */
function NodeTargetSummary({
  nodeKey,
  label = '目标',
  fallbackName,
  node,
  pending,
  failed,
}: {
  nodeKey: string;
  label?: string;
  fallbackName?: string;
  node?: NodeDetail;
  pending: boolean;
  failed: boolean;
}) {
  const name = node?.name || fallbackName;
  const profile = node?.profile ?? null;
  const exitIp = profile?.exit_ip ?? '';
  const family = ipFamilyOf(exitIp);
  const country = profile?.country || node?.country || '';
  const network = profile?.network_type ?? '';
  const latency = node?.health?.latency_ms ?? null;
  const healthState = node?.health?.state ?? 'unknown';
  const checkedAt = node?.health?.checked_at ?? null;
  const tier = node?.quality_tier ?? null;
  const qualityScore = node?.quality_score ?? null;
  const qualityReason = node?.quality_reason ?? '';
  const purity = profile?.purity;
  const asn = profile?.asn ?? 0;
  const org = profile?.org ?? '';

  return (
    <div className="mt-1 space-y-1">
      <p className="break-words text-xs text-text-muted">
        {label}：
        <span className="text-text">{name || '节点'}</span>
        <span className="ml-1 font-mono">{nodeKey}</span>
        {node?.disabled ? (
          <Badge tone="warning" className="ml-1">
            节点已停用
          </Badge>
        ) : null}
      </p>
      {node ? (
        <>
          <p className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs text-text-muted">
            <span>
              出口{' '}
              <span className="font-mono text-text">{exitIp || '未测出'}</span>
              {family ? ` · ${family}` : ''}
            </span>
            <span>国家 {country || '未测出'}</span>
            {network ? (
              <span>{NETWORK_TYPE_LABELS[network] ?? network}</span>
            ) : null}
            {asn ? (
              <span className="max-w-full truncate" title={`AS${asn} ${org}`}>
                AS{asn}
                {org ? ` ${org}` : ''}
              </span>
            ) : null}
          </p>
          <p className="flex flex-wrap items-center gap-1.5 text-xs">
            <Badge tone={latencyTone(latency)}>
              {latency == null ? '未测速' : `${latency} ms`}
            </Badge>
            <Badge tone={HEALTH_TONES[healthState] ?? 'neutral'}>
              {HEALTH_LABELS[healthState] ?? healthState}
            </Badge>
            {checkedAt ? (
              <span className="text-text-muted">
                测于 {formatRelativeTime(checkedAt)}
              </span>
            ) : null}
            <span className="text-text-muted">质量</span>
            <span title={qualityReason || undefined}>
              <Badge tone={tier != null ? (TIER_TONES[tier] ?? 'neutral') : 'neutral'}>
                {qualityScore != null
                  ? `${Math.round(qualityScore)}${
                      tier != null ? ` · ${TIER_LABELS[tier] ?? `T${tier}`}` : ''
                    }`
                  : '未评'}
              </Badge>
            </span>
            {purity ? (
              <>
                <span className="text-text-muted">纯度</span>
                <Badge tone={purityTone(purity.score)}>
                  {purity.score} {PURITY_LABELS[purity.label] ?? purity.label}
                </Badge>
              </>
            ) : null}
          </p>
        </>
      ) : (
        <p className="text-xs text-text-muted">
          {pending
            ? '节点信息加载中…'
            : failed
              ? '节点信息不可用（节点可能已被移出或删除）'
              : '节点信息不可用'}
        </p>
      )}
    </div>
  );
}

interface ShownSecret {
  accountId: number;
  username: string;
  password: string;
  kind: 'reveal' | 'rotate';
}

function SecretBox({
  username,
  password,
  kind,
  onClose,
}: {
  username: string;
  password: string;
  kind: 'reveal' | 'rotate';
  onClose: () => void;
}) {
  const [copyStatus, setCopyStatus] = useState<'idle' | 'copied' | 'unavailable'>(
    'idle',
  );

  async function handleCopy(): Promise<void> {
    try {
      if (!navigator.clipboard?.writeText) {
        setCopyStatus('unavailable');
        return;
      }
      await navigator.clipboard.writeText(password);
      setCopyStatus('copied');
    } catch {
      setCopyStatus('unavailable');
    }
  }

  return (
    <div
      className="rounded-md border border-warning/50 bg-warning/10 p-3"
      role="group"
      aria-label="账号密码（仅显示一次）"
    >
      <div className="flex items-start justify-between gap-2">
        <div className="text-sm font-medium text-text">
          {username} 的{kind === 'rotate' ? '新' : ''}密码
          <span className="ml-1 text-xs font-normal text-warning">
            仅显示一次，关闭后需重新获取
          </span>
        </div>
        <Button
          variant="ghost"
          onClick={onClose}
          aria-label="关闭密码显示"
          className="shrink-0"
        >
          关闭
        </Button>
      </div>
      <div className="mt-2 flex gap-2">
        <input
          readOnly
          value={password}
          aria-label={`${username} 的密码`}
          className="min-w-0 flex-1 rounded-md border border-border bg-surface px-2 py-1 font-mono text-sm"
          onFocus={(event) => event.currentTarget.select()}
        />
        <Button onClick={() => void handleCopy()}>复制</Button>
      </div>
      {copyStatus === 'copied' ? (
        <p role="status" className="mt-1 text-xs text-success">
          已复制到剪贴板
        </p>
      ) : null}
      {copyStatus === 'unavailable' ? (
        <p role="status" className="mt-1 text-xs text-warning">
          无法访问剪贴板，请手动复制。
        </p>
      ) : null}
    </div>
  );
}

interface AccountSubmit {
  username: string;
  enabled: boolean;
  target?: AccountTarget;
}

function AccountForm({
  entry,
  account,
  nodes,
  nodesLoading,
  nodesError,
  chains,
  onSaved,
  onCancel,
}: {
  entry: Entry;
  account: Account | null;
  nodes: NodeBase[];
  nodesLoading: boolean;
  nodesError: string | null;
  chains: Chain[];
  onSaved: (saved: Account, created: boolean) => void;
  onCancel: () => void;
}) {
  const queryClient = useQueryClient();
  const idPrefix = useId();
  const [username, setUsername] = useState(account?.username ?? '');
  const [enabled, setEnabled] = useState(account?.enabled ?? true);
  const [targetKind, setTargetKind] = useState<'node' | 'chain'>(
    account?.target?.kind ?? 'node',
  );
  const [nodeKey, setNodeKey] = useState(
    account?.target?.kind === 'node' ? account.target.node_key ?? '' : '',
  );
  const [chainId, setChainId] = useState(
    account?.target?.kind === 'chain' && account.target.chain_id != null
      ? String(account.target.chain_id)
      : '',
  );
  const [fieldError, setFieldError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const mutation = useMutation({
    mutationFn: (payload: AccountSubmit) => {
      if (account) {
        const patch: AccountPatch = {
          username: payload.username,
          enabled: payload.enabled,
          ...(payload.target ? { target: payload.target } : {}),
        };
        return patchAccount(entry.id, account.id, account.revision, patch);
      }
      const body: AccountCreate = {
        username: payload.username,
        enabled: payload.enabled,
        ...(payload.target ? { target: payload.target } : {}),
      };
      return createAccount(entry.id, body);
    },
    onSuccess: (saved) => {
      void queryClient.invalidateQueries({
        queryKey: PORT_QUERY_KEYS.accounts(entry.id),
      });
      onSaved(saved, account === null);
    },
    onError: (mutationError) => {
      if (isPreconditionFailure(mutationError)) {
        setError(preconditionMessage('账号', mutationError));
        void queryClient.invalidateQueries({
          queryKey: PORT_QUERY_KEYS.accounts(entry.id),
        });
      } else {
        setError(apiErrorMessage(mutationError));
      }
    },
  });

  const saving = mutation.isPending;
  const title = account ? `编辑账号 ${account.username}` : '新建账号';
  const nodeKeyInList = nodes.some((node) => node.key === nodeKey);
  const chainIdInList = chains.some((chain) => String(chain.id) === chainId);
  const chainGroups = groupChainsByMode(chains);

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    setFieldError(null);
    setError(null);
    const trimmed = username.trim();
    if (!trimmed) {
      setFieldError('请输入用户名');
      return;
    }
    let target: AccountTarget | undefined;
    if (entry.mode === 'specify') {
      if (targetKind === 'node') {
        if (!nodeKey) {
          setFieldError('请选择目标节点');
          return;
        }
        target = { kind: 'node', node_key: nodeKey };
      } else {
        const id = Number(chainId);
        if (!chainId || !Number.isSafeInteger(id) || id <= 0) {
          setFieldError('请选择目标链路');
          return;
        }
        target = { kind: 'chain', chain_id: id };
      }
    }
    mutation.mutate({
      username: trimmed,
      enabled,
      ...(target ? { target } : {}),
    });
  }

  return (
    <form
      onSubmit={handleSubmit}
      className="space-y-3 rounded-md border border-border bg-surface-muted/40 p-3"
      aria-label={title}
    >
      <h3 className="text-sm font-semibold">{title}</h3>
      <div className="grid gap-3 sm:grid-cols-[1fr_auto]">
        <div>
          <label htmlFor={`${idPrefix}-username`} className={LABEL_CLASS}>
            用户名
          </label>
          <input
            id={`${idPrefix}-username`}
            name="username"
            type="text"
            value={username}
            onChange={(event) => setUsername(event.target.value)}
            autoComplete="off"
            className={`${INPUT_CLASS} mt-1 font-mono`}
            placeholder="例如：alice"
          />
        </div>
        <label className="flex items-end gap-2 pb-1.5 text-sm">
          <input
            type="checkbox"
            checked={enabled}
            onChange={(event) => setEnabled(event.target.checked)}
            className="h-4 w-4 accent-primary"
          />
          启用
        </label>
      </div>

      {entry.mode === 'specify' ? (
        <fieldset className="space-y-2">
          <legend className="text-xs font-medium text-text-muted">
            目标（specify 模式必选）
          </legend>
          <div className="grid gap-2 sm:grid-cols-2">
            <select
              aria-label="目标类型"
              value={targetKind}
              onChange={(event) =>
                setTargetKind(event.target.value as 'node' | 'chain')
              }
              className={INPUT_CLASS}
            >
              <option value="node">节点</option>
              <option value="chain">链路</option>
            </select>
            {targetKind === 'node' ? (
              <select
                aria-label="目标节点"
                value={nodeKey}
                onChange={(event) => setNodeKey(event.target.value)}
                className={INPUT_CLASS}
                disabled={nodesLoading}
              >
                <option value="">
                  {nodesLoading ? '节点加载中…' : '请选择节点'}
                </option>
                {nodeKey && !nodeKeyInList ? (
                  <option value={nodeKey}>当前：{nodeKey}</option>
                ) : null}
                {nodes.map((node) => (
                  <option key={node.key} value={node.key}>
                    {node.name}（{node.key}）
                  </option>
                ))}
              </select>
            ) : (
              <select
                aria-label="目标链路"
                value={chainId}
                onChange={(event) => setChainId(event.target.value)}
                className={INPUT_CLASS}
              >
                <option value="">请选择链路</option>
                {chainId && !chainIdInList ? (
                  <option value={chainId}>当前：#{chainId}</option>
                ) : null}
                {chainGroups.map((group) => (
                  <optgroup key={group.mode} label={group.label}>
                    {group.chains.map((chain) => (
                      <option key={chain.id} value={String(chain.id)}>
                        {chainOptionLabel(chain)}
                      </option>
                    ))}
                  </optgroup>
                ))}
              </select>
            )}
          </div>
          {nodesError ? (
            <p className="text-xs text-danger">节点列表加载失败：{nodesError}</p>
          ) : null}
        </fieldset>
      ) : (
        <p className="text-xs text-text-muted">
          {ENTRY_MODE_LABELS[entry.mode]} 模式无需为账号设置 target。
        </p>
      )}

      {fieldError ? (
        <p role="alert" className="text-xs text-danger">
          {fieldError}
        </p>
      ) : null}
      {error ? <ErrorBanner message={error} /> : null}

      <div className="flex justify-end gap-2">
        <Button onClick={onCancel} disabled={saving}>
          取消
        </Button>
        <Button type="submit" variant="primary" disabled={saving}>
          {saving ? '保存中…' : '保存账号'}
        </Button>
      </div>
    </form>
  );
}

function AccountEditPanel({
  entry,
  account,
  nodes,
  nodesLoading,
  nodesError,
  chains,
  onSaved,
  onCancel,
}: {
  entry: Entry;
  account: Account;
  nodes: NodeBase[];
  nodesLoading: boolean;
  nodesError: string | null;
  chains: Chain[];
  onSaved: (saved: Account, created: boolean) => void;
  onCancel: () => void;
}) {
  const detailQuery = useQuery(accountQueryOptions(entry.id, account.id));

  if (detailQuery.isPending) {
    return (
      <p
        role="status"
        className="rounded-md border border-border p-3 text-sm text-text-muted"
      >
        账号 {account.username} 加载中…
      </p>
    );
  }

  if (detailQuery.isError) {
    return (
      <div className="space-y-2">
        <ErrorBanner
          message={`账号加载失败：${apiErrorMessage(detailQuery.error)}`}
        />
        <div className="flex justify-end gap-2">
          <Button onClick={() => void detailQuery.refetch()}>重试</Button>
          <Button onClick={onCancel}>取消</Button>
        </div>
      </div>
    );
  }

  return (
    <AccountForm
      key={`edit-${detailQuery.data.id}-${detailQuery.data.revision}`}
      entry={entry}
      account={detailQuery.data}
      nodes={nodes}
      nodesLoading={nodesLoading}
      nodesError={nodesError}
      chains={chains}
      onSaved={onSaved}
      onCancel={onCancel}
    />
  );
}

export function AccountsDrawer({
  entry,
  onClose,
}: {
  entry: Entry;
  onClose: () => void;
}) {
  const queryClient = useQueryClient();
  const titleId = useId();
  const [formState, setFormState] = useState<
    { mode: 'create' } | { mode: 'edit'; account: Account } | null
  >(null);
  const [secret, setSecret] = useState<ShownSecret | null>(null);
  const [secretBusyId, setSecretBusyId] = useState<number | null>(null);
  const [deletingId, setDeletingId] = useState<number | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const accountsQuery = useQuery(accountsQueryOptions(entry.id));
  const chainsQuery = useQuery(chainsQueryOptions);
  const snapshotQuery = useQuery({
    ...snapshotQueryOptions,
    enabled: entry.mode === 'specify',
  });

  const accounts = accountsQuery.data ?? [];
  const chains = chainsQuery.data ?? [];
  const nodes = snapshotQuery.data?.nodes ?? [];
  const nodeNames = new Map(nodes.map((node) => [node.key, node.name]));
  const chainById = new Map(chains.map((chain) => [chain.id, chain]));

  // One detail request per distinct specify target node: the snapshot only has
  // the name, while the exit IP/country, latency and quality live on the node
  // resource.
  const targetNodeKeys: string[] = [];
  if (entry.mode === 'specify') {
    const seen = new Set<string>();
    for (const account of accounts) {
      let key = '';
      const target = account.target;
      if (target?.kind === 'node') {
        key = target.node_key ?? '';
      } else if (target?.kind === 'chain' && target.chain_id != null) {
        const chain = chainById.get(target.chain_id);
        if (chain && (chain.mode ?? 'fixed') === 'node') {
          key = chain.landing_node_key ?? '';
        }
      }
      if (key && !seen.has(key)) {
        seen.add(key);
        targetNodeKeys.push(key);
      }
    }
  }
  const targetNodeQueries = useQueries({
    queries: targetNodeKeys.map((key) => nodeDetailQueryOptions(key)),
  });
  const targetNodeState = new Map<
    string,
    { node?: NodeDetail; pending: boolean; failed: boolean }
  >();
  targetNodeKeys.forEach((key, index) => {
    const result = targetNodeQueries[index];
    targetNodeState.set(key, {
      node: result?.data,
      pending: result?.isPending ?? false,
      failed: result?.isError ?? false,
    });
  });

  useEscapeKey(onClose);

  function formatTarget(target: AccountTarget | null): string {
    if (!target) return '未指定';
    if (target.kind === 'node') {
      const key = target.node_key ?? '';
      const name = nodeNames.get(key);
      return name ? `${name}（${key}）` : key || '节点';
    }
    const chainId = target.chain_id;
    if (chainId == null) return '链路';
    const chain = chainById.get(chainId);
    if (!chain) return `链 #${chainId}`;
    const landing =
      (chain.mode ?? 'fixed') === 'node'
        ? ` · 落地固定：${chain.landing_node_key || '—'}`
        : '';
    return `${chain.name}（#${chainId}${landing}）`;
  }

  async function handleSecret(
    account: Account,
    kind: 'reveal' | 'rotate',
  ): Promise<void> {
    setActionError(null);
    setNotice(null);
    setSecretBusyId(account.id);
    try {
      const result =
        kind === 'reveal'
          ? await revealAccountPassword(entry.id, account.id)
          : await rotateAccountPassword(entry.id, account.id);
      setSecret({
        accountId: account.id,
        username: result.username,
        password: result.password,
        kind,
      });
    } catch (error) {
      setSecret((prev) =>
        prev && prev.accountId === account.id ? null : prev,
      );
      setActionError(apiErrorMessage(error));
    } finally {
      setSecretBusyId(null);
    }
  }

  const deleteMutation = useMutation({
    mutationFn: (account: Account) =>
      deleteAccount(entry.id, account.id, account.revision),
    onSuccess: (_, account) => {
      setDeletingId(null);
      setActionError(null);
      setNotice(`账号 ${account.username} 已删除`);
      setSecret((prev) =>
        prev && prev.accountId === account.id ? null : prev,
      );
      void queryClient.invalidateQueries({
        queryKey: PORT_QUERY_KEYS.accounts(entry.id),
      });
    },
    onError: (error) => {
      setDeletingId(null);
      setActionError(
        isPreconditionFailure(error)
          ? preconditionMessage('账号', error)
          : apiErrorMessage(error),
      );
      if (isPreconditionFailure(error)) {
        void queryClient.invalidateQueries({
          queryKey: PORT_QUERY_KEYS.accounts(entry.id),
        });
      }
    },
  });

  const secretBusy = secretBusyId !== null;

  return (
    <div className="fixed inset-0 z-40">
      <button
        type="button"
        aria-label="关闭账号面板背景"
        className="absolute inset-0 h-full w-full cursor-default bg-text/30"
        onClick={onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="absolute inset-y-0 right-0 z-10 flex w-full max-w-xl flex-col border-l border-border bg-surface shadow-xl"
      >
        <header className="flex items-start justify-between gap-3 border-b border-border px-5 py-4">
          <div className="min-w-0">
            <h2 id={titleId} className="text-lg font-semibold">
              账号管理 · {entry.name}
            </h2>
            <p className="mt-1 truncate font-mono text-xs text-text-muted">
              {entry.listen_host}:{entry.port} · 模式 {entry.mode}
            </p>
          </div>
          <Button variant="ghost" onClick={onClose} aria-label="关闭账号面板">
            关闭
          </Button>
        </header>

        <div className="flex-1 space-y-4 overflow-y-auto p-5">
          <p className="rounded-md border border-border bg-surface-muted/50 p-3 text-xs text-text-muted">
            {ENTRY_ACCOUNT_HINTS[entry.mode]}
          </p>

          {actionError ? (
            <ErrorBanner
              message={actionError}
              onDismiss={() => setActionError(null)}
            />
          ) : null}
          {notice ? (
            <p
              role="status"
              className="rounded-md border border-success/40 bg-success/10 px-3 py-2 text-sm text-success"
            >
              {notice}
            </p>
          ) : null}

          <div className="flex items-center justify-between gap-2">
            <h3 className="text-sm font-semibold">
              账号列表
              {accountsQuery.data ? `（${accountsQuery.data.length}）` : ''}
            </h3>
            <Button
              variant="primary"
              onClick={() => {
                setFormState({ mode: 'create' });
                setNotice(null);
                setActionError(null);
                setDeletingId(null);
              }}
              aria-label="新建账号"
            >
              新建账号
            </Button>
          </div>

          {formState ? (
            formState.mode === 'edit' ? (
              <AccountEditPanel
                key={`edit-panel-${formState.account.id}`}
                entry={entry}
                account={formState.account}
                nodes={nodes}
                nodesLoading={snapshotQuery.isPending}
                nodesError={
                  snapshotQuery.isError
                    ? apiErrorMessage(snapshotQuery.error)
                    : null
                }
                chains={chains}
                onSaved={(saved, created) => {
                  setFormState(null);
                  setNotice(
                    created
                      ? `账号 ${saved.username} 已创建；密码未返回，请使用「显示密码」或「轮换密码」获取。`
                      : `账号 ${saved.username} 已更新`,
                  );
                }}
                onCancel={() => setFormState(null)}
              />
            ) : (
              <AccountForm
                key="create"
                entry={entry}
                account={null}
                nodes={nodes}
                nodesLoading={snapshotQuery.isPending}
                nodesError={
                  snapshotQuery.isError
                    ? apiErrorMessage(snapshotQuery.error)
                    : null
                }
                chains={chains}
                onSaved={(saved, created) => {
                  setFormState(null);
                  setNotice(
                    created
                      ? `账号 ${saved.username} 已创建；密码未返回，请使用「显示密码」或「轮换密码」获取。`
                      : `账号 ${saved.username} 已更新`,
                  );
                }}
                onCancel={() => setFormState(null)}
              />
            )
          ) : null}

          {accountsQuery.isPending ? (
            <p role="status" className="text-sm text-text-muted">
              账号加载中…
            </p>
          ) : null}

          {accountsQuery.isError ? (
            <div className="space-y-2">
              <ErrorBanner
                message={`账号列表加载失败：${apiErrorMessage(accountsQuery.error)}`}
              />
              <Button onClick={() => void accountsQuery.refetch()}>
                重试
              </Button>
            </div>
          ) : null}

          {accountsQuery.isSuccess && accounts.length === 0 ? (
            <p className="rounded-md border border-dashed border-border p-4 text-sm text-text-muted">
              还没有账号。
              {entry.mode === 'specify'
                ? 'specify 模式需要为每个账号绑定目标节点或链路。'
                : '可点击「新建账号」添加。'}
            </p>
          ) : null}

          <ul className="space-y-2">
            {accounts.map((account) => {
              const rowBusy = secretBusyId === account.id;
              const targetNodeKey =
                account.target?.kind === 'node'
                  ? (account.target.node_key ?? '')
                  : '';
              const targetNode = targetNodeKey
                ? targetNodeState.get(targetNodeKey)
                : undefined;
              const chainTarget =
                account.target?.kind === 'chain' &&
                account.target.chain_id != null
                  ? chainById.get(account.target.chain_id)
                  : undefined;
              const landingNodeKey =
                !targetNodeKey &&
                chainTarget &&
                (chainTarget.mode ?? 'fixed') === 'node'
                  ? (chainTarget.landing_node_key ?? '')
                  : '';
              const landingNode = landingNodeKey
                ? targetNodeState.get(landingNodeKey)
                : undefined;
              return (
                <li
                  key={account.id}
                  className="rounded-md border border-border bg-surface p-3"
                >
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-mono text-sm font-medium">
                          {account.username}
                        </span>
                        <Badge tone={account.enabled ? 'success' : 'neutral'}>
                          {account.enabled ? '启用' : '停用'}
                        </Badge>
                        {entry.mode === 'specify' && !account.target ? (
                          <Badge tone="warning">缺少 target</Badge>
                        ) : null}
                      </div>
                      {targetNodeKey ? (
                        <NodeTargetSummary
                          nodeKey={targetNodeKey}
                          fallbackName={nodeNames.get(targetNodeKey)}
                          node={targetNode?.node}
                          pending={targetNode?.pending ?? false}
                          failed={targetNode?.failed ?? false}
                        />
                      ) : (
                        <>
                          <p className="mt-1 break-words text-xs text-text-muted">
                            目标：{formatTarget(account.target)}
                            {entry.mode === 'specify' && !account.target
                              ? '（specify 模式缺少 target，账号不可用）'
                              : ''}
                          </p>
                          {landingNodeKey ? (
                            <NodeTargetSummary
                              label="落地节点"
                              nodeKey={landingNodeKey}
                              fallbackName={nodeNames.get(landingNodeKey)}
                              node={landingNode?.node}
                              pending={landingNode?.pending ?? false}
                              failed={landingNode?.failed ?? false}
                            />
                          ) : null}
                        </>
                      )}
                    </div>
                    <div className="flex flex-wrap gap-1.5">
                      <Button
                        onClick={() => void handleSecret(account, 'reveal')}
                        disabled={secretBusy}
                        aria-label={`显示 ${account.username} 的密码`}
                      >
                        {rowBusy ? '获取中…' : '显示密码'}
                      </Button>
                      <Button
                        onClick={() => void handleSecret(account, 'rotate')}
                        disabled={secretBusy}
                        aria-label={`轮换 ${account.username} 的密码`}
                      >
                        轮换密码
                      </Button>
                      <Button
                        onClick={() =>
                          setFormState({ mode: 'edit', account })
                        }
                        disabled={secretBusy}
                        aria-label={`编辑账号 ${account.username}`}
                      >
                        编辑
                      </Button>
                      <Button
                        variant="danger"
                        onClick={() => setDeletingId(account.id)}
                        disabled={secretBusy}
                        aria-label={`删除账号 ${account.username}`}
                      >
                        删除
                      </Button>
                    </div>
                  </div>

                  {secret && secret.accountId === account.id ? (
                    <div className="mt-3">
                      <SecretBox
                        key={`${secret.accountId}-${secret.kind}-${secret.password}`}
                        username={secret.username}
                        password={secret.password}
                        kind={secret.kind}
                        onClose={() => setSecret(null)}
                      />
                    </div>
                  ) : null}

                  {deletingId === account.id ? (
                    <div
                      className="mt-3 rounded-md border border-danger/40 bg-danger/10 p-2 text-xs"
                      role="group"
                      aria-label={`确认删除账号 ${account.username}`}
                    >
                      <p>
                        确认删除账号{' '}
                        <strong className="font-mono">
                          {account.username}
                        </strong>
                        ？该操作不可撤销。
                      </p>
                      <div className="mt-2 flex justify-end gap-2">
                        <Button
                          onClick={() => setDeletingId(null)}
                          disabled={deleteMutation.isPending}
                        >
                          取消
                        </Button>
                        <Button
                          variant="danger"
                          onClick={() => deleteMutation.mutate(account)}
                          disabled={deleteMutation.isPending}
                          aria-label={`确认删除账号 ${account.username}`}
                        >
                          {deleteMutation.isPending ? '删除中…' : '确认删除'}
                        </Button>
                      </div>
                    </div>
                  ) : null}
                </li>
              );
            })}
          </ul>
        </div>
      </aside>
    </div>
  );
}
