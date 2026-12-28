import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
  type FormEvent,
} from 'react';
import {
  useMutation,
  useQueries,
  useQuery,
  useQueryClient,
  type QueryClient,
} from '@tanstack/react-query';
import { Button, Badge, ErrorBanner } from './ui';
import { useEscapeKey } from './useEscapeKey';
import { useCancelAbandonedRead } from './useCancelAbandonedRead';
import {
  AccountDetailRevisionMismatchError,
  PORT_QUERY_KEYS,
  accountQueryOptions,
  accountsQueryOptions,
  apiErrorMessage,
  candidatesQueryOptions,
  chainsQueryOptions,
  createAccount,
  deleteAccount,
  isPreconditionFailure,
  nodeDetailQueryOptions,
  nodeIndexQueryOptions,
  patchAccount,
  preconditionMessage,
  revealAccountPassword,
  rotateAccountPassword,
  snapshotQueryOptions,
  type Account,
  type AccountCreate,
  type AccountFailover,
  type AccountPatch,
  type AccountTarget,
  type Entry,
  type EntryCandidate,
  type NodeDetail,
} from './api';
import {
  ENTRY_ACCOUNT_HINTS,
  ENTRY_MODE_LABELS,
  failoverRankLabel,
  failoverReasonLabel,
  failoverStatusLabel,
  failoverStatusTone,
  missingEvidenceLabel,
} from './labels';
import { NodeInfoFields } from './nodeInfo';
import { NodePicker, type PickerNode } from './NodePicker';
import { ServiceBadges } from './ServiceEvidence';
import { formatTimestamp } from '../../shared/format/format';

const INPUT_CLASS =
  'w-full rounded-md border border-border bg-surface px-3 py-1.5 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';
const LABEL_CLASS = 'block text-sm font-medium text-text';

/**
 * Account writes change both the account list and this port's candidate
 * occupancy (computed per request), so invalidate the entry-scoped queries
 * together. Otherwise the manual-pick occupancy hint keeps showing the stale
 * count until the next unrelated refresh.
 */
function invalidateEntryAccountQueries(
  queryClient: QueryClient,
  entryId: number,
): void {
  void queryClient.invalidateQueries({
    queryKey: PORT_QUERY_KEYS.accounts(entryId),
  });
  void queryClient.invalidateQueries({
    queryKey: PORT_QUERY_KEYS.candidates(entryId),
  });
}

/**
 * Project an admitted candidate row onto the picker option shape. The row
 * already carries the name and country the admission decision used; snapshot
 * nodes are deliberately not consulted, so a node outside the port's pool can
 * never appear as a selectable target for a custom specify port.
 */
function candidatePickerNode(row: EntryCandidate): PickerNode {
  return {
    key: row.node_key,
    name: row.name || row.node_key,
    country: row.country || row.exit_country?.toUpperCase() || '',
  };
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
        <NodeInfoFields node={node} />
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
  /** Ask the server to pick the best admitted candidate; no target is sent. */
  autoAssign?: boolean;
}

/**
 * Server-computed failover evidence for one specify account. Every field is
 * shown as the server returned it; the UI never recomputes admission or the
 * replacement decision. A disabled account keeps its last known state.
 */
function AccountFailoverEvidence({
  account,
  failover,
}: {
  account: Account;
  failover: AccountFailover;
}) {
  const evidence = failover.missing_evidence ?? [];
  return (
    <div
      className="mt-2 space-y-1 rounded-md border border-border bg-surface-muted/40 p-2 text-xs"
      aria-label={`账号 ${account.username} 的自动换绑状态`}
    >
      <div className="flex flex-wrap items-center gap-1.5">
        <span className="font-medium text-text">自动换绑</span>
        <Badge tone={failoverStatusTone(failover.status)}>
          {failoverStatusLabel(failover.status)}
        </Badge>
        {failover.needs_retest ? <Badge tone="warning">待复测</Badge> : null}
        {failover.source_missing ? (
          <Badge tone="warning">来源缺失</Badge>
        ) : null}
        <span className="text-text-muted">
          排序：{failoverRankLabel(failover.rank_by)} ·{' '}
          {failover.minimize_reuse
            ? '尽量分散出口 IP'
            : '不限制重复出口'}
        </span>
      </div>
      {!failover.enabled ? (
        <p className="text-text-muted">
          未启用自动换绑：该账号严格固定，不自动换绑。
        </p>
      ) : null}
      <p className="text-text-muted">
        生效延迟：
        <span className="text-text">
          {failover.effective_latency_ms != null
            ? `${failover.effective_latency_ms} ms`
            : '未知'}
        </span>
        {failover.admission_latency_ms != null
          ? ` · 准入 ≤ ${failover.admission_latency_ms} ms`
          : ''}
        {failover.trigger_latency_ms != null
          ? ` · 触发 ≥ ${failover.trigger_latency_ms} ms`
          : ''}
      </p>
      <p className="text-text-muted">
        出口 IP：
        <span className="font-mono text-text">
          {failover.exit_ip || '待确认'}
        </span>
        {failover.exit_country
          ? ` · 国家 ${failover.exit_country.toUpperCase()}`
          : ''}
        {failover.occupancy != null
          ? ` · 该出口已有 ${failover.occupancy} 个账号`
          : ''}
      </p>
      {failover.reason || failover.detail ? (
        <p className="break-words text-text-muted">
          原因：
          <span className="text-text">
            {failoverReasonLabel(failover.reason) || '—'}
          </span>
          {failover.detail ? `：${failover.detail}` : ''}
        </p>
      ) : null}
      {evidence.length > 0 ? (
        <p className="break-words text-text-muted">
          缺少证据：{evidence.map(missingEvidenceLabel).join('、')}
        </p>
      ) : null}
      {failover.services && failover.services.length > 0 ? (
        <div className="flex flex-wrap items-center gap-1.5 text-text-muted">
          <span>服务检测：</span>
          <ServiceBadges services={failover.services} />
        </div>
      ) : null}
      {failover.last_switch ? (
        <p className="break-words text-text-muted">
          上次换绑：{formatTimestamp(failover.last_switch.created_at)} ·{' '}
          <span className="font-mono text-text">
            {failover.last_switch.old_node_key}
          </span>{' '}
          →{' '}
          <span className="font-mono text-text">
            {failover.last_switch.new_node_key}
          </span>
          {' · '}原因：
          {failoverReasonLabel(failover.last_switch.reason) ||
            failover.last_switch.reason}
          {failover.last_switch.basis
            ? ` · 依据：${failover.last_switch.basis}`
            : ''}
        </p>
      ) : failover.enabled ? (
        <p className="text-text-muted">尚未发生自动换绑。</p>
      ) : null}
    </div>
  );
}

function AccountForm({
  entry,
  account,
  nodes,
  nodesLoading,
  nodesError,
  admittedCandidates,
  candidateByNode,
  accounts,
  onSaved,
  onCancel,
  onDirtyChange,
  outdated,
  onReloadLatest,
  onRefreshLatest,
}: {
  entry: Entry;
  account: Account | null;
  nodes: PickerNode[];
  nodesLoading: boolean;
  nodesError: string | null;
  admittedCandidates?: Map<string, EntryCandidate>;
  candidateByNode: Map<string, EntryCandidate>;
  accounts: Account[];
  onSaved: (saved: Account, created: boolean, autoAssigned: boolean) => void;
  onCancel: () => void;
  onDirtyChange?: (dirty: boolean) => void;
  outdated?: boolean;
  onReloadLatest?: () => void;
  onRefreshLatest?: () => void;
}) {
  const queryClient = useQueryClient();
  const idPrefix = useId();
  const [username, setUsername] = useState(account?.username ?? '');
  const [enabled, setEnabled] = useState(account?.enabled ?? true);
  const [nodeKey, setNodeKey] = useState(
    account?.target?.kind === 'node' ? account.target.node_key ?? '' : '',
  );
  const [fieldError, setFieldError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const initial = useRef({
    username: account?.username ?? '',
    enabled: account?.enabled ?? true,
    nodeKey:
      account?.target?.kind === 'node' ? account.target.node_key ?? '' : '',
  });
  const baseRevision = useRef(account?.revision ?? '');

  // A draft belongs to the revision it started from. If the list moves to a
  // newer revision while the user is typing, keep the draft and its original
  // If-Match value; saving then fails the same way any other concurrent write
  // does instead of silently rebasing the draft onto the new row.
  useEffect(() => {
    const changed =
      username !== initial.current.username ||
      enabled !== initial.current.enabled ||
      nodeKey !== initial.current.nodeKey;
    onDirtyChange?.(changed);
  }, [username, enabled, nodeKey, onDirtyChange]);

  const mutation = useMutation({
    mutationFn: (payload: AccountSubmit) => {
      if (account) {
        const patch: AccountPatch = {
          username: payload.username,
          enabled: payload.enabled,
          ...(payload.autoAssign
            ? { auto_assign: true }
            : payload.target
              ? { target: payload.target }
              : {}),
        };
        return patchAccount(entry.id, account.id, baseRevision.current, patch);
      }
      const body: AccountCreate = {
        username: payload.username,
        enabled: payload.enabled,
        ...(payload.autoAssign
          ? { auto_assign: true }
          : payload.target
            ? { target: payload.target }
            : {}),
      };
      return createAccount(entry.id, body);
    },
    onSuccess: (saved, variables) => {
      invalidateEntryAccountQueries(queryClient, entry.id);
      onSaved(saved, account === null, variables.autoAssign === true);
    },
    onError: (mutationError) => {
      if (isPreconditionFailure(mutationError)) {
        setError(preconditionMessage('账号', mutationError));
        invalidateEntryAccountQueries(queryClient, entry.id);
      } else {
        setError(apiErrorMessage(mutationError));
      }
    },
  });

  const saving = mutation.isPending;
  const title = account ? `编辑账号 ${account.username}` : '新建账号';
  // Account targets are nodes only: a specify account pins one exit node. An
  // account saved by an older build with a chain target is called out here so
  // saving it as a node target is a deliberate choice, never a silent swap.
  const legacyChainId =
    account?.target?.kind === 'chain'
      ? (account.target.chain_id ?? null)
      : null;
  const isSpecify = entry.mode === 'specify';
  const nodeIndexQuery = useQuery({
    ...nodeIndexQueryOptions,
    enabled: entry.mode === 'specify',
  });
  const nodeDetails = new Map(
    (nodeIndexQuery.data ?? []).map((node) => [node.key, node]),
  );
  const currentTargetKey =
    account?.target?.kind === 'node' ? (account.target.node_key ?? '') : '';
  const currentTargetDetail = currentTargetKey
    ? nodeDetails.get(currentTargetKey)
    : undefined;
  const currentTargetDisplay = currentTargetKey
    ? currentTargetDetail?.name
      ? `${currentTargetDetail.name}（${currentTargetKey}）`
      : currentTargetKey
    : '';
  const currentTargetFallbackLabel = currentTargetDetail?.name
    ? `${currentTargetDetail.name}（${currentTargetKey}）`
    : undefined;
  // A binding admitted under older limits stays editable without a forced
  // rebind: the form submits the unchanged node key, and the server skips
  // admission for an unchanged target. Only changing the target is re-checked.
  const currentTargetOutsideCandidates =
    isSpecify &&
    currentTargetKey !== '' &&
    admittedCandidates != null &&
    !admittedCandidates.has(currentTargetKey);
  const noAdmittedCandidates =
    isSpecify &&
    admittedCandidates != null &&
    admittedCandidates.size === 0;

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
      if (!nodeKey) {
        setFieldError('请选择目标节点');
        return;
      }
      target = { kind: 'node', node_key: nodeKey };
    }
    mutation.mutate({
      username: trimmed,
      enabled,
      ...(target ? { target } : {}),
    });
  }

  function handleAutoAssign(): void {
    setFieldError(null);
    setError(null);
    const trimmed = username.trim();
    if (!trimmed) {
      setFieldError('请输入用户名');
      return;
    }
    // No target is sent: the server picks the best admitted candidate from the
    // entry's port pool with the same rules as failover.
    mutation.mutate({ username: trimmed, enabled, autoAssign: true });
  }

  // Non-blocking occupancy hint for a manual pick. Prefer the candidate row's
  // server-computed occupancy (excluding the account being edited), and fall
  // back to other accounts' failover exit IP when candidates are unavailable.
  const selectedCandidate = nodeKey ? candidateByNode.get(nodeKey) : undefined;
  const selectedExitIp =
    selectedCandidate?.exit_ip ||
    nodeDetails.get(nodeKey)?.profile?.exit_ip ||
    '';
  const selfCurrentExitIp =
    account?.target?.kind === 'node'
      ? (candidateByNode.get(account.target.node_key ?? '')?.exit_ip ||
        account?.failover?.exit_ip ||
        '')
      : (account?.failover?.exit_ip ?? '');
  let othersOnExit: number | null = null;
  if (selectedExitIp) {
    if (selectedCandidate?.occupancy != null) {
      const includesSelf =
        account != null &&
        account.enabled &&
        selfCurrentExitIp !== '' &&
        selfCurrentExitIp === selectedExitIp;
      othersOnExit = Math.max(
        0,
        selectedCandidate.occupancy - (includesSelf ? 1 : 0),
      );
    } else {
      othersOnExit = accounts.filter(
        (item) =>
          item.id !== account?.id &&
          item.enabled &&
          item.failover?.exit_ip === selectedExitIp,
      ).length;
    }
  }

  return (
    <form
      onSubmit={handleSubmit}
      className="space-y-3 rounded-md border border-border bg-surface-muted/40 p-3"
      aria-label={title}
    >
      <h3 className="text-sm font-semibold">{title}</h3>
      {outdated ? (
        <div
          role="status"
          className="space-y-2 rounded-md border border-warning/40 bg-warning/10 p-3 text-xs text-warning"
        >
          <p>
            账号已在别处更新。当前草稿仍基于旧版本，保存会按并发写入冲突处理，
            不会覆盖新版本。
          </p>
          <div className="flex flex-wrap gap-2">
            <Button
              type="button"
              onClick={onReloadLatest ?? onRefreshLatest}
              disabled={saving}
            >
              {onReloadLatest ? '丢弃草稿并加载最新详情' : '重试加载最新详情'}
            </Button>
            <Button type="button" onClick={onCancel} disabled={saving}>
              退出编辑
            </Button>
          </div>
        </div>
      ) : null}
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
        // min-w-0: a fieldset defaults to min-width: min-content, so a long
        // node name in the picker would widen the whole form past the drawer
        // and push the latency/quality badges off-screen on a phone.
        <fieldset className="min-w-0 space-y-2">
          <legend className="text-xs font-medium text-text-muted">
            目标节点（specify 模式必选；或点「自动挑选」由服务端选）
          </legend>
          {legacyChainId != null ? (
            <p className="text-xs text-warning">
              当前目标是链路 #{legacyChainId}
              ；保存本表单会把目标改为下面所选节点。
            </p>
          ) : null}
          {currentTargetOutsideCandidates ? (
            <p role="status" className="text-xs text-warning">
              当前绑定 {currentTargetDisplay}{' '}
              不在本端口准入候选中；不更换目标时仍可保存其他字段并保留该绑定，改选会按准入候选重新校验。
            </p>
          ) : null}
          <NodePicker
            nodes={nodes}
            details={nodeDetails}
            candidates={admittedCandidates}
            value={nodeKey}
            onChange={setNodeKey}
            nodesLoading={nodesLoading}
            loadingLabel={isSpecify ? '候选节点加载中…' : undefined}
            emptyLabel={isSpecify ? '本端口暂无准入候选节点' : undefined}
            disabled={isSpecify && nodesError != null}
            disabledLabel={isSpecify ? '候选节点不可用' : undefined}
            fallbackSelectedLabel={
              currentTargetFallbackLabel && nodeKey === currentTargetKey
                ? currentTargetFallbackLabel
                : undefined
            }
            detailsLoading={nodeIndexQuery.isPending}
            detailsError={
              nodeIndexQuery.isError
                ? apiErrorMessage(nodeIndexQuery.error)
                : null
            }
          />
          {noAdmittedCandidates ? (
            <p className="text-xs text-text-muted">
              本端口当前没有准入候选节点，请调整端口筛选或稍后重试；自动挑选也按相同准入规则选择。
            </p>
          ) : null}
          {othersOnExit != null && othersOnExit > 0 ? (
            <p role="status" className="text-xs text-warning">
              该出口已有 {othersOnExit} 个账号占用，仍可保存
            </p>
          ) : null}
          {nodesError ? (
            <p className="text-xs text-danger">
              {isSpecify ? '准入候选加载失败' : '节点列表加载失败'}：{nodesError}
            </p>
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

      {entry.mode === 'specify' ? (
        <p className="text-xs text-text-muted">
          自动挑选：不填目标节点，由服务端按端口准入与排序规则选当前最优候选；手动选择已有出口仍可保存，且优先于最低重复率。
        </p>
      ) : null}

      <div className="flex justify-end gap-2">
        {entry.mode === 'specify' ? (
          <Button
            type="button"
            onClick={handleAutoAssign}
            disabled={saving}
            aria-label="自动挑选节点"
          >
            自动挑选
          </Button>
        ) : null}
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
  expectedRevision,
  nodes,
  nodesLoading,
  nodesError,
  admittedCandidates,
  candidateByNode,
  accounts,
  onSaved,
  onCancel,
}: {
  entry: Entry;
  account: Account;
  expectedRevision: string;
  nodes: PickerNode[];
  nodesLoading: boolean;
  nodesError: string | null;
  admittedCandidates?: Map<string, EntryCandidate>;
  candidateByNode: Map<string, EntryCandidate>;
  accounts: Account[];
  onSaved: (saved: Account, created: boolean, autoAssigned: boolean) => void;
  onCancel: () => void;
}) {
  const queryClient = useQueryClient();
  const detailQuery = useQuery(
    accountQueryOptions(entry.id, account.id, expectedRevision),
  );
  useCancelAbandonedRead(PORT_QUERY_KEYS.account(entry.id, account.id));
  const detail = detailQuery.data;
  const matchedDetail =
    detail != null && detail.revision === expectedRevision ? detail : null;
  const detailMatchesList = matchedDetail != null;
  const [frozenAccount, setFrozenAccount] = useState<Account | null>(null);
  const dirty = frozenAccount != null;
  const dirtyRef = useRef(false);
  const lastRevision = useRef(expectedRevision);
  const displayedAccount = frozenAccount ?? matchedDetail;
  const conflictError =
    detailQuery.error instanceof AccountDetailRevisionMismatchError;

  const handleDirtyChange = useCallback(
    (next: boolean) => {
      dirtyRef.current = next;
      setFrozenAccount((previous) => {
        if (!next) return null;
        return previous ?? displayedAccount ?? null;
      });
    },
    [displayedAccount],
  );

  // The query key is shared across revisions; a list refresh that advances the
  // row must explicitly re-read the detail for the new expected revision.
  useLayoutEffect(() => {
    if (lastRevision.current === expectedRevision) return;
    lastRevision.current = expectedRevision;
    // With no detail cached there is nothing to invalidate yet; keep the
    // explicit retry path instead of firing another request the user did not
    // ask for. A cached detail, by contrast, is known stale and must be
    // replaced as soon as the list names the new revision. Fetch with the new
    // revision explicitly: the observer's refetch closure can still carry the
    // previous expected revision during the layout-effect commit.
    if (detail == null) return;
    void queryClient
      .fetchQuery(accountQueryOptions(entry.id, account.id, expectedRevision))
      .catch(() => undefined);
  }, [account.id, detail, entry.id, expectedRevision, queryClient]);

  const showForm =
    displayedAccount != null && !(conflictError && !dirty);
  const outdated =
    showForm &&
    (displayedAccount.revision !== expectedRevision || conflictError);

  function retryConflict(): void {
    void queryClient
      .fetchQuery(accountQueryOptions(entry.id, account.id, expectedRevision))
      .catch(() => undefined);
  }

  function reloadLatest(): void {
    if (!matchedDetail) {
      retryConflict();
      return;
    }
    dirtyRef.current = false;
    setFrozenAccount(null);
  }

  if (showForm) {
    return (
      <AccountForm
        key={`edit-${displayedAccount.id}-${displayedAccount.revision}`}
        entry={entry}
        account={displayedAccount}
        nodes={nodes}
        nodesLoading={nodesLoading}
        nodesError={nodesError}
        admittedCandidates={admittedCandidates}
        candidateByNode={candidateByNode}
        accounts={accounts}
        onSaved={onSaved}
        onCancel={onCancel}
        onDirtyChange={handleDirtyChange}
        outdated={outdated}
        onReloadLatest={
          matchedDetail != null ? reloadLatest : undefined
        }
        onRefreshLatest={retryConflict}
      />
    );
  }

  const revisionMismatch =
    detailQuery.error instanceof AccountDetailRevisionMismatchError ||
    (detail != null && !detailMatchesList);

  if (detailQuery.isError && !revisionMismatch) {
    return (
      <div className="space-y-2">
        <ErrorBanner
          message={`账号加载失败：${apiErrorMessage(detailQuery.error)}`}
        />
        <div className="flex justify-end gap-2">
          <Button onClick={retryConflict}>重试</Button>
          <Button onClick={onCancel}>取消</Button>
        </div>
      </div>
    );
  }

  return (
    <div
      role="status"
      className="space-y-2 rounded-md border border-border p-3 text-sm text-text-muted"
    >
      <p>
        {revisionMismatch
          ? `账号 ${account.username} 已更新，正在加载最新详情…`
          : `账号 ${account.username} 加载中…`}
      </p>
      {detailQuery.isFetching ? null : (
        <Button onClick={retryConflict}>重试</Button>
      )}
      <div className="flex justify-end">
        <Button onClick={onCancel}>取消</Button>
      </div>
    </div>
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
  const candidatesQuery = useQuery({
    ...candidatesQueryOptions(entry.id),
    enabled: entry.mode === 'specify',
  });
  const snapshotQuery = useQuery({
    ...snapshotQueryOptions,
    enabled: entry.mode === 'specify',
  });
  // Opening and closing the drawer must not leave a first read in flight that
  // a later mount would join after an off-page failover switch (the candidate
  // query is shared with the candidates drawer and stays alive for it).
  useCancelAbandonedRead(PORT_QUERY_KEYS.accounts(entry.id));
  useCancelAbandonedRead(PORT_QUERY_KEYS.candidates(entry.id));

  const accounts = accountsQuery.data ?? [];
  const chains = chainsQuery.data ?? [];
  const snapshotNodes = snapshotQuery.data?.nodes ?? [];
  const candidateByNode = new Map(
    (candidatesQuery.data?.items ?? []).map((row) => [row.node_key, row]),
  );
  const isSpecify = entry.mode === 'specify';
  const admittedCandidates =
    isSpecify && candidatesQuery.isSuccess ? candidateByNode : undefined;
  // Both custom and system specify ports pick targets from the preview pool
  // (GET /entries/{id}/candidates), never from the global /snapshot list: only
  // genuinely available targets may be offered.
  const nodes: PickerNode[] = candidatesQuery.isSuccess
    ? (candidatesQuery.data?.items ?? []).map(candidatePickerNode)
    : [];
  const pickerLoading = candidatesQuery.isPending;
  const pickerError = candidatesQuery.isError
    ? apiErrorMessage(candidatesQuery.error)
    : null;
  const nodeNames = new Map(
    snapshotNodes.map((node) => [node.key, node.name]),
  );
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

  // Both forms report the saved account the same way: close the form and show
  // a notice (a created account's password is never returned here).
  function handleSaved(
    saved: Account,
    created: boolean,
    autoAssigned = false,
  ): void {
    setFormState(null);
    const autoNote = autoAssigned
      ? saved.target
        ? `，已自动分配到 ${formatTarget(saved.target)}`
        : '，已请求服务端自动分配'
      : '';
    setNotice(
      created
        ? `账号 ${saved.username} 已创建${autoNote}；密码未返回，请使用「显示密码」或「轮换密码」获取。`
        : `账号 ${saved.username} 已更新${autoNote}`,
    );
  }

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
      invalidateEntryAccountQueries(queryClient, entry.id);
    },
    onError: (error) => {
      setDeletingId(null);
      setActionError(
        isPreconditionFailure(error)
          ? preconditionMessage('账号', error)
          : apiErrorMessage(error),
      );
      if (isPreconditionFailure(error)) {
        invalidateEntryAccountQueries(queryClient, entry.id);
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

          {/*
            The create form sits here, right under the button that opens it. The
            edit form is rendered inside the account's own row instead: on a
            phone (or any scrolled drawer) a form inserted at the top of the
            list is off-screen, so tapping 编辑 looked like nothing happened.
          */}
          {formState?.mode === 'create' ? (
            <AccountForm
              key="create"
              entry={entry}
              account={null}
              nodes={nodes}
              nodesLoading={pickerLoading}
              nodesError={pickerError}
              admittedCandidates={admittedCandidates}
              candidateByNode={candidateByNode}
              accounts={accounts}
              onSaved={handleSaved}
              onCancel={() => setFormState(null)}
            />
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
                ? 'specify 模式需要为每个账号绑定目标节点，或点「自动挑选」由服务端从合格落地池分配。'
                : '可点击「新建账号」添加。'}
            </p>
          ) : null}

          <ul className="space-y-2">
            {accounts.map((account) => {
              const editingAccount =
                formState?.mode === 'edit' &&
                formState.account.id === account.id
                  ? account
                  : null;
              // The edit form replaces its own row: the reaction to a tap on
              // 编辑 then appears exactly where the user looked, instead of at
              // the top of a drawer that may be scrolled away from it.
              if (editingAccount) {
                return (
                  <li key={account.id}>
                    <AccountEditPanel
                      entry={entry}
                      account={account}
                      expectedRevision={editingAccount.revision}
                      nodes={nodes}
                      nodesLoading={pickerLoading}
                      nodesError={pickerError}
                      admittedCandidates={admittedCandidates}
                      candidateByNode={candidateByNode}
                      accounts={accounts}
                      onSaved={handleSaved}
                      onCancel={() => setFormState(null)}
                    />
                  </li>
                );
              }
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

                  {entry.mode === 'specify' ? (
                    account.failover ? (
                      <AccountFailoverEvidence
                        account={account}
                        failover={account.failover}
                      />
                    ) : (
                      <p className="mt-2 flex flex-wrap items-center gap-1.5 rounded-md border border-border bg-surface-muted/40 p-2 text-xs text-text-muted">
                        <span>自动换绑：</span>
                        <Badge tone={entry.failover ? 'info' : 'neutral'}>
                          {entry.failover ? '待评估' : '固定'}
                        </Badge>
                        <span>
                          {entry.failover
                            ? '该端口已启用自动换绑，服务端暂未返回该账号状态。'
                            : '该端口未启用自动换绑，账号严格固定。'}
                        </span>
                      </p>
                    )
                  ) : null}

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
