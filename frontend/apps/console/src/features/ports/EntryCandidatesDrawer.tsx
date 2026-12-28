import { useId } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Badge, Button, ErrorBanner, type BadgeTone } from './ui';
import {
  PORT_QUERY_KEYS,
  candidatesQueryOptions,
  apiErrorDetail,
  apiErrorMessage,
  isQualityUnavailable,
  type Entry,
  type EntryCandidate,
  type EntryCandidates,
  type EntryFailoverPreview,
} from './api';
import { TIER_LABELS, qualityTone } from './nodeLabels';
import {
  failoverRankLabel,
  failoverReasonLabel,
  failoverStatusLabel,
  failoverStatusTone,
} from './labels';
import { ServiceBadges } from './ServiceEvidence';
import { PathTypeBadge } from './PathTypeBadge';
import { formatTimestamp } from '../../shared/format/format';
import { useEscapeKey } from './useEscapeKey';
import { useCancelAbandonedRead } from './useCancelAbandonedRead';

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

function latencyTone(latencyMs: number | null): BadgeTone {
  if (latencyMs == null) return 'neutral';
  if (latencyMs <= 200) return 'success';
  if (latencyMs <= 500) return 'info';
  return 'warning';
}

/**
 * Quality cell. `quality_state` decides what a missing tier means: with
 * `unavailable` there is no snapshot at all, so an empty tier must read
 * 「暂不可用」, not 「未评」; with `not_applicable` the entry has no quality
 * condition, so tiers do not gate anything and the cell is a plain dash.
 */
function CandidateQuality({
  row,
  qualityState,
}: {
  row: EntryCandidate;
  qualityState: EntryCandidates['quality_state'];
}) {
  if (qualityState === 'unavailable') {
    return <span className="text-xs text-text-muted">暂不可用</span>;
  }
  if (qualityState === 'not_applicable') {
    return <span className="text-xs text-text-muted">—</span>;
  }
  return (
    <Badge tone={qualityTone(row.quality_tier)}>
      {row.quality_tier != null
        ? (TIER_LABELS[row.quality_tier] ?? `T${row.quality_tier}`)
        : '未评'}
    </Badge>
  );
}

function CandidateRow({
  row,
  qualityState,
  showServices,
}: {
  row: EntryCandidate;
  qualityState: EntryCandidates['quality_state'];
  showServices: boolean;
}) {
  return (
    <tr className="align-top">
      <td className="px-3 py-2">
        <div className="flex flex-wrap items-center gap-1">
          <Badge tone={latencyTone(row.latency_ms)}>
            {row.latency_ms == null ? '未测速' : `${row.latency_ms} ms`}
          </Badge>
          <PathTypeBadge
            pathType={row.path_type}
            testId={`candidate-path-type-${row.node_key}`}
          />
        </div>
      </td>
      <td className="px-3 py-2">
        <div className="flex flex-wrap items-center gap-1">
          <span className="font-medium">{row.name || row.node_key}</span>
          {row.source_missing ? (
            <Badge tone="warning">来源缺失</Badge>
          ) : null}
        </div>
        <div className="font-mono text-xs text-text-muted">{row.node_key}</div>
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {row.country || '—'}
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {row.exit_ip ? (
          <div className="font-mono text-text">{row.exit_ip}</div>
        ) : null}
        <div>{row.ip_family || '未测'}</div>
      </td>
      <td className="px-3 py-2">
        <CandidateQuality row={row} qualityState={qualityState} />
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">{row.protocol}</td>
      <td className="px-3 py-2">
        <Badge tone={HEALTH_TONES[row.health_state] ?? 'neutral'}>
          {HEALTH_LABELS[row.health_state] ?? row.health_state}
        </Badge>
      </td>
      {showServices ? (
        <td className="px-3 py-2">
          <ServiceBadges services={row.services} />
        </td>
      ) : null}
    </tr>
  );
}

/**
 * One row of the custom specify landing pool. Order is the server's admission
 * and replacement order; every row is already admitted, so the rank column
 * also marks it 合格.
 */
function SpecifyCandidateRow({
  row,
  index,
  qualityState,
}: {
  row: EntryCandidate;
  index: number;
  qualityState: EntryCandidates['quality_state'];
}) {
  const exitCountry = (row.exit_country ?? '').toUpperCase();
  const configuredCountry = (row.country ?? '').toUpperCase();
  return (
    <tr className="align-top">
      <td className="px-3 py-2">
        <div className="flex flex-col items-start gap-1">
          <span className="font-mono text-xs text-text-muted">#{index + 1}</span>
          <Badge tone="success">合格</Badge>
        </div>
      </td>
      <td className="px-3 py-2">
        <div className="flex flex-wrap items-center gap-1">
          <Badge tone={latencyTone(row.latency_ms)}>
            {row.latency_ms == null ? '延迟未知' : `${row.latency_ms} ms`}
          </Badge>
          <PathTypeBadge
            pathType={row.path_type}
            testId={`candidate-path-type-${row.node_key}`}
          />
        </div>
      </td>
      <td className="px-3 py-2">
        <div className="flex flex-wrap items-center gap-1">
          <span className="font-medium">{row.name || row.node_key}</span>
          {row.source_missing ? (
            <Badge tone="warning">来源缺失</Badge>
          ) : null}
        </div>
        <div className="font-mono text-xs text-text-muted">{row.node_key}</div>
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {configuredCountry || exitCountry || '—'}
        {configuredCountry && exitCountry && configuredCountry !== exitCountry ? (
          <div className="text-[11px]">实测出口 {exitCountry}</div>
        ) : null}
      </td>
      <td className="px-3 py-2 text-xs">
        {row.exit_ip ? (
          <span className="font-mono text-text">{row.exit_ip}</span>
        ) : (
          <span className="text-text-muted">待确认</span>
        )}
      </td>
      <td className="px-3 py-2">
        <CandidateQuality row={row} qualityState={qualityState} />
      </td>
      <td className="px-3 py-2 text-xs text-text-muted">
        {row.occupancy != null ? `${row.occupancy} 个账号占用` : '—'}
      </td>
      <td className="px-3 py-2">
        <ServiceBadges services={row.services} />
      </td>
      <td className="px-3 py-2">
        <Badge tone={HEALTH_TONES[row.health_state] ?? 'neutral'}>
          {HEALTH_LABELS[row.health_state] ?? row.health_state}
        </Badge>
      </td>
    </tr>
  );
}

/**
 * Account impact of the entry's failover policy. A disabled policy still gets
 * a preview (enabled=false): it explains what enabling would change, while
 * making clear that every specify account stays strictly fixed until enabled.
 */
function FailoverPreviewBlock({
  preview,
}: {
  preview: EntryFailoverPreview;
}) {
  const summary = preview.enabled
    ? `自动换绑已启用：${preview.total_accounts} 个账号（保持 ${preview.keep_accounts}、换绑 ${preview.switch_accounts}、超限等待 ${preview.degraded_accounts}、等待数据 ${preview.waiting_accounts}、不可用 ${preview.unavailable_accounts}）`
    : `开启自动换绑后预计影响：${preview.total_accounts} 个账号（换绑 ${preview.switch_accounts}、超限等待 ${preview.degraded_accounts}、等待数据 ${preview.waiting_accounts}、不可用 ${preview.unavailable_accounts}）`;
  return (
    <section
      aria-label="自动换绑影响预览"
      className="space-y-2 rounded-md border border-border p-3"
    >
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="text-sm font-semibold">自动换绑</h3>
        <Badge tone={preview.enabled ? 'success' : 'neutral'}>
          {preview.enabled ? '已启用' : '未启用'}
        </Badge>
        <span className="text-xs text-text-muted">
          排序：{failoverRankLabel(preview.rank_by)} ·{' '}
          {preview.minimize_reuse ? '尽量分散出口 IP' : '不限制重复出口'}
        </span>
      </div>
      <p className="text-sm text-text">{summary}</p>
      {preview.enabled ? (
        <p className="text-xs text-text-muted">
          以下为服务端按当前证据算出的账号状态；切换只影响该账号的新连接，其他正常绑定保持原样。
        </p>
      ) : (
        <p className="text-xs text-text-muted">
          当前未启用自动换绑：specify 账号仍严格固定，不会自动换绑；以下只是开启后的预计影响，不会改变任何账号的绑定。
        </p>
      )}
      {preview.accounts.length > 0 ? (
        <ul className="space-y-1.5">
          {preview.accounts.map((account) => (
            <li
              key={account.account_id}
              className="rounded border border-border/70 bg-surface-muted/40 px-2 py-1.5 text-xs"
            >
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="font-medium text-text">{account.username}</span>
                <Badge tone={failoverStatusTone(account.status)}>
                  {failoverStatusLabel(account.status)}
                </Badge>
                <span className="font-mono text-text-muted">
                  {account.current_node_key || '未绑定'}
                </span>
                {account.replacement_node_key ? (
                  <span className="text-text-muted">
                    →{' '}
                    <span className="font-mono">
                      {account.replacement_node_key}
                    </span>
                  </span>
                ) : null}
              </div>
              {account.reason || account.detail ? (
                <p className="mt-0.5 text-text-muted">
                  {failoverReasonLabel(account.reason)}
                  {account.reason && account.detail ? '：' : ''}
                  {account.detail}
                </p>
              ) : null}
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-xs text-text-muted">该端口当前没有 specify 账号。</p>
      )}
    </section>
  );
}

/**
 * Read-only view of the nodes an entry would route to right now. The server
 * computes the list per request (filter ∧ health ∧ engine outbounds); nothing
 * is scheduled or cached here, so 刷新 simply asks again.
 */
export function EntryCandidatesDrawer({
  entry,
  onClose,
}: {
  entry: Entry;
  onClose: () => void;
}) {
  const titleId = useId();
  useEscapeKey(onClose);

  const query = useQuery(candidatesQueryOptions(entry.id));
  // Leaving the page while the first read is in flight must not let a later
  // mount join that read after an off-page change; only cancel when no other
  // observer (for example the accounts drawer) still watches this key.
  useCancelAbandonedRead(PORT_QUERY_KEYS.candidates(entry.id));
  const data = query.data;
  const items = data?.items ?? [];
  const missing = data?.missing_outbound ?? [];
  const computedMode = data?.mode ?? entry.mode;
  const qualityState = data?.quality_state;
  const qualityUpdatedAt = data?.quality_updated_at ?? null;
  const viewSource = data?.view_source;
  const showServices =
    computedMode !== 'specify' &&
    items.some((row) => (row.services ?? []).length > 0);
  const failoverPreview = data?.failover_preview ?? null;
  const errorDetail = apiErrorDetail(query.error);
  // A 503 quality_unavailable means the server refused to compute candidates.
  // Never render that as an empty list: it is an error, not zero candidates.
  const qualityUnavailable = isQualityUnavailable(query.error);

  return (
    <div className="fixed inset-0 z-40">
      <div
        className="absolute inset-0 bg-text/30"
        aria-hidden="true"
        onClick={onClose}
      />
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className={`absolute inset-y-0 right-0 z-10 flex w-full flex-col border-l border-border bg-surface shadow-xl ${
          computedMode === 'specify' ? 'max-w-2xl' : 'max-w-xl'
        }`}
      >
        <header className="flex items-start justify-between gap-3 border-b border-border px-5 py-4">
          <div className="min-w-0">
            <h2 id={titleId} className="text-lg font-semibold">
              候选节点 · {entry.name}
            </h2>
            <p className="mt-1 truncate font-mono text-xs text-text-muted">
              {entry.listen_host}:{entry.port} · 模式 {computedMode}
            </p>
          </div>
          <div className="flex shrink-0 items-center gap-2">
            <Button
              onClick={() => void query.refetch()}
              disabled={query.isFetching}
              aria-label="重新计算候选"
            >
              {query.isFetching ? '计算中…' : '刷新'}
            </Button>
            <Button variant="ghost" onClick={onClose} aria-label="关闭候选面板">
              关闭
            </Button>
          </div>
        </header>

        <div className="flex-1 space-y-4 overflow-y-auto px-5 py-4">
          <p className="text-xs text-text-muted">
            候选在服务端按请求现算（过滤 ∧ 健康 ∧ 引擎现有出站；specify 定制端口还按必需服务、延迟与质量门槛筛出合格落地池），不缓存、不定时刷新；这里显示的是本次计算的结果。
          </p>

          {query.isPending ? (
            <p role="status" className="text-sm text-text-muted">
              计算中…
            </p>
          ) : null}

          {query.isError && qualityUnavailable ? (
            <div
              role="alert"
              className="space-y-2 rounded-md border border-danger/40 bg-danger/10 px-3 py-2 text-sm text-danger"
            >
              <p className="font-medium">质量数据不可用，无法计算候选</p>
              <p>该端口启用了质量条件；质量数据不可用时不会放宽筛选条件，所以这里不列出候选，也不代表候选为零。</p>
              <p>请先恢复质量数据，再点「重试」重新计算。</p>
              {errorDetail ? (
                <p className="text-xs break-words">服务端说明：{errorDetail}</p>
              ) : null}
              <Button onClick={() => void query.refetch()}>重试</Button>
            </div>
          ) : null}

          {query.isError && !qualityUnavailable ? (
            <div className="space-y-2">
              <ErrorBanner
                message={`计算候选失败：${apiErrorMessage(query.error)}`}
              />
              <Button onClick={() => void query.refetch()}>重试</Button>
            </div>
          ) : null}

          {data && !query.isError ? (
            <>
              {qualityState === 'stale' ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  质量数据更新失败，正按上次成功快照选路；上次成功读取：
                  {qualityUpdatedAt ? formatTimestamp(qualityUpdatedAt) : '未知'}
                </p>
              ) : null}

              {qualityState === 'unavailable' ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  质量数据暂不可用（普通端口仍可按健康与过滤展示，质量列显示「暂不可用」）。
                </p>
              ) : null}

              {viewSource === 'store' ? (
                <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-xs text-text-muted">
                  运行时状态不可读，候选来自已保存数据，可能与本机实际选路有差异。
                </p>
              ) : null}

              <div className="flex flex-wrap items-center gap-2 text-sm">
                <Badge tone={items.length > 0 ? 'success' : 'warning'}>
                  当前候选 {data.candidate_count} 个
                </Badge>
                {missing.length > 0 ? (
                  <Badge tone="warning">未进引擎 {missing.length} 个</Badge>
                ) : null}
                <span className="text-xs text-text-muted">
                  计算于 {formatTimestamp(data.generated_at)}
                </span>
              </div>

              <p className="text-sm text-text">
                {data.candidate_count} 个候选节点 · {data.known_exit_count}{' '}
                个已知独立出口 · {data.unknown_exit_count} 个出口待确认
              </p>

              <div className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
                <Badge
                  tone={(data.eligible_count ?? 0) > 0 ? 'info' : 'neutral'}
                >
                  <span data-testid="candidates-eligible-count">
                    合格基础 {data.eligible_count ?? 0} 个
                  </span>
                </Badge>
                <Badge
                  tone={(data.to_explore_count ?? 0) > 0 ? 'warning' : 'neutral'}
                >
                  <span data-testid="candidates-to-explore-count">
                    待探索 {data.to_explore_count ?? 0} 个
                  </span>
                </Badge>
                <Badge
                  tone={(data.over_limit_count ?? 0) > 0 ? 'warning' : 'neutral'}
                >
                  <span data-testid="candidates-over-limit-count">
                    超限待优化 {data.over_limit_count ?? 0} 个
                  </span>
                </Badge>
                <span>
                  合格基础＝通过过滤/健康且有可用生效路径；待探索＝尚无新鲜生效延迟；超限待优化＝延迟高于上限、等待更快的已测路径。
                </span>
              </div>

              {!data.engine_checked && (computedMode === 'random' || computedMode === 'sticky') ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  运行时的出站视图不可用：下面的列表只按过滤条件与健康状态计算，拨号时还可能被引擎拒掉。
                </p>
              ) : null}

              {missing.length > 0 ? (
                <p className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
                  这 {missing.length} 个节点符合过滤与健康条件，但当前引擎里没有它们的出站，暂时拨不通；等下一次引擎重建后才进入候选：
                  <span className="ml-1 font-mono break-all">
                    {missing.join('、')}
                  </span>
                </p>
              ) : null}

              {computedMode === 'random' || computedMode === 'sticky' ? (
                items.length === 0 ? (
                  <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                    当前没有可用候选：可能节点都还没测过速、都超过延迟上限、被国家或 IP 版本条件排除，或全部落在上面那批「未进引擎」里。
                  </p>
                ) : (
                  <div className="overflow-x-auto rounded-md border border-border">
                    <table
                      className="w-full border-collapse text-left text-sm"
                      aria-label="当前候选节点"
                    >
                      <thead className="bg-surface-muted text-xs uppercase text-text-muted">
                        <tr>
                          <th scope="col" className="px-3 py-2 font-medium">
                            延迟
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            节点
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            国家
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            出口 IP
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            质量
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            协议
                          </th>
                          <th scope="col" className="px-3 py-2 font-medium">
                            健康
                          </th>
                          {showServices ? (
                            <th scope="col" className="px-3 py-2 font-medium">
                              服务检测
                            </th>
                          ) : null}
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border">
                        {items.map((row) => (
                          <CandidateRow
                            key={row.node_key}
                            row={row}
                            qualityState={qualityState ?? 'ok'}
                            showServices={showServices}
                          />
                        ))}
                      </tbody>
                    </table>
                  </div>
                )
              ) : null}

              {computedMode === 'specify' ? (
                <>
                  <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                    specify 模式：下面是按该端口过滤条件、必需服务、延迟与质量门槛筛出的合格落地池，也是自动换绑的候选来源；每个账号仍按自己的当前绑定拨号。
                  </p>
                  {items.length === 0 ? (
                    <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                      当前没有合格落地候选：可能节点都还没测出有效路径、超过延迟上限、必需服务未通过或证据过期、被国家 / 出口 IP 版本 / 质量条件排除，或全部落在上面那批「未进引擎」里。
                    </p>
                  ) : (
                    <div className="overflow-x-auto rounded-md border border-border">
                      <table
                        className="w-full border-collapse text-left text-sm"
                        aria-label="指定端口候选池"
                      >
                        <thead className="bg-surface-muted text-xs uppercase text-text-muted">
                          <tr>
                            <th scope="col" className="px-3 py-2 font-medium">
                              排序
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              生效延迟
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              节点
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              国家
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              出口 IP
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              质量
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              占用
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              服务检测
                            </th>
                            <th scope="col" className="px-3 py-2 font-medium">
                              状态
                            </th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-border">
                          {items.map((row, index) => (
                            <SpecifyCandidateRow
                              key={row.node_key}
                              row={row}
                              index={index}
                              qualityState={qualityState ?? 'ok'}
                            />
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                  {failoverPreview ? (
                    <FailoverPreviewBlock preview={failoverPreview} />
                  ) : (
                    <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                      {entry.failover
                        ? '自动换绑已启用，但本次未返回账号影响预览。'
                        : '该端口未启用自动换绑：specify 账号严格固定。开启自动换绑后，这里会显示开启后的预计影响。'}
                    </p>
                  )}
                </>
              ) : null}

              {computedMode === 'chain' ? (
                <p className="rounded-md border border-border bg-surface-muted px-3 py-2 text-sm text-text-muted">
                  chain 模式由链路
                  {entry.chain_id != null ? ` #${entry.chain_id} ` : ' '}
                  决定出口；节点候选请看链路的候选列表（链路页）。
                </p>
              ) : null}
            </>
          ) : null}
        </div>
      </div>
    </div>
  );
}
