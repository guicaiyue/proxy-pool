import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useState } from 'react';
import type { ReactNode } from 'react';
import { isApiError } from '@proxy-pool/api-client';
import { formatTimestamp } from '../../../shared/format/format';
import { settingsQueryOptions } from '../../../shared/api/settings';
import {
  abnormalDisableText,
  normalizeProbeLadder,
  NODE_TIER_SCHEDULE,
  normalizeQualityTier,
  patchSnapshotNodes,
  type NodeProfile,
  type NodeRow,
} from '../model';
import {
  countryFlag,
  formatCoordinates,
  optionalBoolText,
  purityLabel,
} from '../model';
import { describeApiError, updateNode, type CatalogSnapshot } from '../api';
import { nodeQueryKeys, profileQueryOptions } from '../queries';
import {
  EnabledBadge,
  HealthBadge,
  LatencyText,
  NetworkTypeBadge,
  QualityTierBadge,
} from './StatusBadges';
import { NodeAccessSection } from './NodeAccessSection';
import { NodeReachabilitySection } from './NodeReachabilitySection';

interface NodeDetailDrawerProps {
  node: NodeRow | null;
  onClose: () => void;
}

function DetailRow({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid grid-cols-[7rem_1fr] gap-2 py-1">
      <dt className="text-text-muted">{label}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </div>
  );
}

function ProfileSection({ nodeKey }: { nodeKey: string }) {
  const profileQuery = useQuery(profileQueryOptions(nodeKey));

  if (profileQuery.isPending) {
    return (
      <div role="status" className="text-sm text-text-muted">
        正在加载出口画像…
      </div>
    );
  }
  if (profileQuery.isError) {
    if (isApiError(profileQuery.error) && profileQuery.error.status === 404) {
      return <div className="text-sm text-text-muted">尚未获取出口画像</div>;
    }
    return (
      <div role="alert" className="space-y-2 text-sm text-danger">
        <div>画像加载失败：{describeApiError(profileQuery.error)}</div>
        <button
          type="button"
          onClick={() => void profileQuery.refetch()}
          className="rounded-sm border border-border px-2 py-1 text-xs text-text hover:bg-surface-muted"
        >
          重试
        </button>
      </div>
    );
  }
  const profile: NodeProfile | undefined = profileQuery.data;
  if (!profile) return <div className="text-sm text-text-muted">尚未获取出口画像</div>;

  const flag = countryFlag(profile.country);
  const region = profile.region?.trim() || profile.state?.trim() || '';
  return (
    <div className="space-y-3">
      <dl className="divide-y divide-border text-sm">
        <DetailRow label="出口 IP">
          <span className="font-mono">{profile.exit_ip}</span>
          <div className="mt-0.5 text-[11px] text-text-muted">
            来源：节点画像（画像更新 {formatTimestamp(profile.updated_at)}）；非候选探测结果。
          </div>
        </DetailRow>
        <DetailRow label="地理">
          {flag ? <span aria-hidden="true">{flag} </span> : null}
          {profile.country || '—'}
          {profile.city ? ` · ${profile.city}` : ''}
        </DetailRow>
        <DetailRow label="州 / 地区">{region || '—'}</DetailRow>
        <DetailRow label="经纬度">
          <span className="font-mono">
            {formatCoordinates(profile.latitude, profile.longitude)}
          </span>
        </DetailRow>
        <DetailRow label="网络类型">
          <span className="inline-flex flex-wrap items-center gap-2">
            <NetworkTypeBadge networkType={profile.network_type} />
            <span className="font-mono text-xs text-text-muted">
              {profile.network_type ?? '—'}
            </span>
          </span>
        </DetailRow>
        <DetailRow label="地理来源">{profile.geo_source || '—'}</DetailRow>
        <DetailRow label="托管">{optionalBoolText(profile.hosting)}</DetailRow>
        <DetailRow label="代理">{optionalBoolText(profile.proxy)}</DetailRow>
        <DetailRow label="ASN">
          AS{profile.asn}
        </DetailRow>
        <DetailRow label="组织">{profile.org || '—'}</DetailRow>
        <DetailRow label="纯度">
          <span className="font-medium">{profile.purity.score} 分</span>
          <span className="ml-2 text-text-muted">
            {purityLabel(profile.purity.label)}（{profile.purity.label}）
          </span>
        </DetailRow>
        <DetailRow label="规则版本">
          <span className="font-mono text-xs">{profile.purity.rules_version}</span>
        </DetailRow>
        <DetailRow label="画像更新">{formatTimestamp(profile.updated_at)}</DetailRow>
      </dl>
      <div>
        <h3 className="mb-1 text-sm font-medium">纯度因子</h3>
        {profile.purity.factors.length === 0 ? (
          <div className="text-sm text-text-muted">无纯度因子记录</div>
        ) : (
          <ul className="space-y-1">
            {profile.purity.factors.map((factor, index) => (
              <li
                key={`${factor.rule}-${factor.label}-${index}`}
                className="rounded-sm border border-border bg-surface-muted px-2 py-1.5 text-xs"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="font-medium">{factor.label}</span>
                  <span
                    className={
                      factor.delta < 0
                        ? 'font-mono text-danger'
                        : factor.delta > 0
                          ? 'font-mono text-success'
                          : 'font-mono text-text-muted'
                    }
                  >
                    {factor.delta > 0 ? '+' : ''}
                    {factor.delta}
                  </span>
                </div>
                {factor.detail ? (
                  <div className="mt-0.5 text-text-muted">{factor.detail}</div>
                ) : null}
                <div className="mt-0.5 font-mono text-[11px] text-text-muted">
                  {factor.rule}
                </div>
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}

/** Node-level DNS override: resolves this node's server domain via the given
 * DNS servers instead of inheriting the source/global setting. */
function DnsOverrideSection({ node }: { node: NodeRow }) {
  const queryClient = useQueryClient();
  const [text, setText] = useState((node.dns_servers ?? []).join('\n'));
  const [message, setMessage] = useState<string | null>(null);
  const saveMutation = useMutation({
    mutationFn: (servers: string[]) =>
      updateNode(node.key, { dns_servers: servers }, node.revision),
    onSuccess: (updated) => {
      queryClient.setQueryData<CatalogSnapshot>(nodeQueryKeys.snapshot, (prev) =>
        patchSnapshotNodes(prev, [updated]),
      );
      setMessage(
        (updated.dns_servers ?? []).length > 0
          ? '已保存节点 DNS 覆盖，引擎正在重建。'
          : '已清除节点 DNS 覆盖，继承来源/全局设置。',
      );
    },
    onError: (error) => {
      setMessage(`保存失败：${describeApiError(error)}`);
    },
  });

  const servers = (node.dns_servers ?? []).filter((s) => s.trim() !== '');
  function save(clear: boolean): void {
    setMessage(null);
    const list = clear
      ? []
      : text
          .split('\n')
          .map((line) => line.trim())
          .filter((line) => line !== '');
    saveMutation.mutate(list);
  }

  return (
    <section>
      <h3 className="mb-2 text-sm font-medium">DNS 覆盖（节点域名解析）</h3>
      <p className="mb-2 text-xs text-text-muted">
        当前：
        {servers.length > 0 ? (
          <span className="font-mono">{servers.join(' · ')}</span>
        ) : (
          '继承来源/全局 DNS'
        )}
        。每行一个，按顺序使用第一个；支持 udp://host[:port]、tcp://、tls://、https://host/path、system。
      </p>
      <label htmlFor="node-dns-servers" className="mb-1 block text-xs text-text-muted">
        节点 DNS 服务器（留空继承）
      </label>
      <textarea
        id="node-dns-servers"
        aria-label="节点 DNS 服务器"
        rows={2}
        spellCheck={false}
        value={text}
        onChange={(event) => setText(event.target.value)}
        placeholder={'https://dns.alidns.com/dns-query\nudp://223.5.5.5'}
        className="w-full rounded-md border border-border bg-bg px-2.5 py-1.5 font-mono text-xs text-text placeholder:text-text-muted focus:border-primary focus:outline-none"
      />
      <div className="mt-2 flex flex-wrap items-center gap-2">
        <button
          type="button"
          disabled={saveMutation.isPending}
          onClick={() => save(false)}
          className="rounded-md border border-primary bg-primary px-3 py-1.5 text-xs font-medium text-primary-contrast hover:opacity-90 disabled:opacity-50"
        >
          {saveMutation.isPending ? '保存中…' : '保存 DNS 覆盖'}
        </button>
        <button
          type="button"
          disabled={saveMutation.isPending || servers.length === 0}
          onClick={() => save(true)}
          className="rounded-md border border-border bg-surface px-3 py-1.5 text-xs font-medium text-text hover:bg-surface-muted disabled:opacity-50"
        >
          清除覆盖
        </button>
        {message ? (
          <span role="status" className="text-xs text-text-muted">
            {message}
          </span>
        ) : null}
      </div>
      <p className="mt-1 text-xs text-text-muted">
        修改 DNS 会触发引擎重建；动态 IP 场景建议全局关闭 DNS 缓存（dns_disable_cache）。
      </p>
    </section>
  );
}

function DrawerContent({ node, onClose }: { node: NodeRow; onClose: () => void }) {
  // Ladder tier is decoration only: an unavailable settings read falls back to
  // the contract default ladder instead of hiding the notice.
  const settingsLadderQuery = useQuery({
    ...settingsQueryOptions(),
    retry: false,
    select: (settings) => settings.node_probe_ladder_s,
  });
  const probeLadderS = normalizeProbeLadder(settingsLadderQuery.data);
  const disableText = abnormalDisableText(node.health, probeLadderS);

  return (
    <div
      className="fixed inset-0 z-50 flex justify-end bg-black/40"
      role="presentation"
      onClick={onClose}
    >
      <aside
        role="dialog"
        aria-modal="true"
        aria-labelledby="node-detail-title"
        className="h-full w-full max-w-xl overflow-y-auto border-l border-border bg-surface p-5 shadow-xl"
        onClick={(event) => event.stopPropagation()}
      >
        <div className="mb-4 flex items-start justify-between gap-4">
          <div className="min-w-0">
            <h2 id="node-detail-title" className="truncate text-lg font-semibold">
              {node.name}
            </h2>
            <div className="truncate font-mono text-xs text-text-muted">{node.key}</div>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="shrink-0 rounded-sm border border-border px-2 py-1 text-sm hover:bg-surface-muted"
          >
            关闭
          </button>
        </div>

        <div className="space-y-5">
          <section>
            <h3 className="mb-2 text-sm font-medium">基本信息</h3>
            <dl className="divide-y divide-border text-sm">
              <DetailRow label="协议">
                {node.protocol} · {node.transport.type}/{node.security.type}
              </DetailRow>
              <DetailRow label="服务器">
                <span className="font-mono">
                  {node.server}:{node.port}
                </span>
              </DetailRow>
              <DetailRow label="传输 / 安全">
                path={node.transport.path || '—'} · host={node.transport.host || '—'} · sni=
                {node.security.sni || '—'}
              </DetailRow>
              <DetailRow label="国家">
                {node.country || '—'}
                {node.country_source ? `（${node.country_source}）` : ''}
              </DetailRow>
              <DetailRow label="启用状态">
                <EnabledBadge disabled={node.disabled} />
              </DetailRow>
              <DetailRow label="标签">
                {node.tags.length > 0 ? node.tags.join('、') : '无标签'}
              </DetailRow>
              <DetailRow label="备注">{node.note || '—'}</DetailRow>
              <DetailRow label="来源">
                {node.sources.length > 0
                  ? node.sources
                      .map(
                        (source) =>
                          `#${source.source_id}${source.present ? '' : '（缺失）'}`,
                      )
                      .join('、')
                  : '—'}
              </DetailRow>
              <DetailRow label="首次发现">{formatTimestamp(node.first_seen_at)}</DetailRow>
              <DetailRow label="最后发现">{formatTimestamp(node.last_seen_at)}</DetailRow>
              <DetailRow label="版本">
                <span className="font-mono text-xs">{node.revision}</span>
              </DetailRow>
            </dl>
          </section>

          <section>
            <h3 className="mb-2 text-sm font-medium">健康状态</h3>
            <dl className="divide-y divide-border text-sm">
              <DetailRow label="状态">
                <HealthBadge health={node.health} probeLadderS={probeLadderS} />
              </DetailRow>
              <DetailRow label="延迟">
                <LatencyText latencyMs={node.health.latency_ms} />
              </DetailRow>
              <DetailRow label="最近测速">
                {node.health.checked_at ? formatTimestamp(node.health.checked_at) : '未测速'}
              </DetailRow>
              <DetailRow label="连续失败">
                {node.health.fail_streak}
              </DetailRow>
              <DetailRow label="异常禁用">
                {disableText ? (
                  <span data-testid="node-health-disable-notice" className="text-warning">
                    {disableText}
                  </span>
                ) : (
                  '—'
                )}
              </DetailRow>
              <DetailRow label="最近错误">{node.health.last_error || '—'}</DetailRow>
            </dl>
          </section>

          <section>
            <h3 className="mb-2 text-sm font-medium">质量分层</h3>
            <dl className="divide-y divide-border text-sm">
              <DetailRow label="层级">
                <span className="inline-flex flex-wrap items-center gap-2">
                  <QualityTierBadge
                    tier={node.quality_tier}
                    reason={node.quality_reason}
                    score={node.quality_score}
                    nextProbeAt={node.next_probe_at}
                  />
                  <span className="text-xs text-text-muted">
                    {normalizeQualityTier(node.quality_tier) === null
                      ? '未评估（字段缺失时优雅降级）'
                      : NODE_TIER_SCHEDULE[normalizeQualityTier(node.quality_tier)!]}
                  </span>
                </span>
              </DetailRow>
              <DetailRow label="质量分">
                {typeof node.quality_score === 'number' &&
                Number.isFinite(node.quality_score)
                  ? node.quality_score.toFixed(1)
                  : '—'}
              </DetailRow>
              <DetailRow label="原因">{node.quality_reason || '—'}</DetailRow>
              <DetailRow label="质量更新时间">
                {node.quality_updated_at
                  ? formatTimestamp(node.quality_updated_at)
                  : '—'}
              </DetailRow>
              <DetailRow label="下次计划探测">
                {node.next_probe_at ? formatTimestamp(node.next_probe_at) : '—'}
              </DetailRow>
              {normalizeQualityTier(node.quality_tier) === 3 ? (
                <DetailRow label="调度说明">仅做恢复探测，暂停候选优化</DetailRow>
              ) : null}
            </dl>
          </section>

          <NodeAccessSection key={`access-${node.key}`} node={node} />

          <section>
            <h3 className="mb-2 text-sm font-medium">出口画像</h3>
            <ProfileSection nodeKey={node.key} />
          </section>
          <NodeReachabilitySection key={`reachability-${node.key}`} node={node} />
          <DnsOverrideSection key={`dns-${node.key}`} node={node} />
        </div>
      </aside>
    </div>
  );
}

export function NodeDetailDrawer({ node, onClose }: NodeDetailDrawerProps) {
  useEffect(() => {
    if (!node) return;
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [node, onClose]);

  if (!node) return null;
  return <DrawerContent node={node} onClose={onClose} />;
}
