import { Badge, cn, type BadgeTone } from '@proxy-pool/ui';
import type { Health, HealthState } from '../api';
import {
  abnormalDisableText,
  healthStateAt,
  healthLabel,
  normalizeProbeLadder,
  networkTypeLabel,
  normalizeNetworkType,
  normalizeQualityTier,
  nodePathTypeLabel,
  NODE_TIER_LABELS,
  NODE_TIER_SHORT,
  type NodeAccessPathType,
  type NetworkType,
} from '../model';

const HEALTH_TONE: Record<HealthState, string> = {
  unknown: 'text-text-muted',
  healthy: 'text-success',
  degraded: 'text-warning',
  down: 'text-danger',
};

export function HealthBadge({
  health,
  probeLadderS,
  now,
}: {
  health: Health;
  /** Settings ladder; the default ladder is used when omitted. */
  probeLadderS?: readonly number[];
  /** Test/SSR seam: evaluate the derived state at this timestamp. */
  now?: number;
}) {
  const state = healthStateAt(health, now);
  const disableText = abnormalDisableText(
    health,
    normalizeProbeLadder(probeLadderS),
    now,
  );
  return (
    <span className="inline-flex flex-wrap items-center gap-1">
      <span
        className={cn(
          'inline-flex items-center rounded-sm border border-border bg-surface-muted px-1.5 py-0.5 text-xs font-medium',
          HEALTH_TONE[state],
        )}
        data-health={state}
      >
        {healthLabel(state)}
      </span>
      {disableText ? (
        <span
          data-health-disabled="true"
          className="inline-flex items-center rounded-sm border border-border px-1.5 py-0.5 text-xs font-medium text-warning"
          title={`连续失败 ${health.fail_streak} 次，已按阶梯暂时禁用；恢复探测成功后自动解除`}
        >
          {disableText}
        </span>
      ) : null}
    </span>
  );
}

export function LatencyText({ latencyMs }: { latencyMs: number | null | undefined }) {
  if (latencyMs === null || latencyMs === undefined) {
    return <span className="text-xs text-text-muted">未测速</span>;
  }
  return <span className="font-mono text-xs">{latencyMs} ms</span>;
}

const PATH_TYPE_TONE: Record<NodeAccessPathType, BadgeTone> = {
  direct: 'info',
  transit: 'success',
  unknown: 'neutral',
};

/**
 * Effective-path type badge from the node-status access summary. Only the
 * published enum is rendered; anything else degrades to 未知 (never inferred
 * from a latency value).
 */
export function PathTypeBadge({
  pathType,
  title,
}: {
  pathType: string | null | undefined;
  title?: string;
}) {
  const key: NodeAccessPathType =
    pathType === 'direct' || pathType === 'transit' ? pathType : 'unknown';
  return (
    <Badge
      tone={PATH_TYPE_TONE[key]}
      variant="outline"
      data-path-type={key}
      title={title ?? `当前生效路径：${nodePathTypeLabel(key)}`}
    >
      {nodePathTypeLabel(key)}
    </Badge>
  );
}

export function EnabledBadge({ disabled }: { disabled: boolean }) {
  return (
    <span
      className={cn(
        'inline-flex items-center rounded-sm border border-border px-1.5 py-0.5 text-xs font-medium',
        disabled ? 'text-text-muted' : 'text-success',
      )}
    >
      {disabled ? '已停用' : '已启用'}
    </span>
  );
}

const TIER_TONE: Record<1 | 2 | 3, BadgeTone> = {
  1: 'success',
  2: 'info',
  3: 'danger',
};

/**
 * Node value tier badge. Missing/invalid tier values degrade to "未评估"
 * instead of guessing a tier.
 */
export function QualityTierBadge({
  tier,
  reason,
  nextProbeAt,
  score,
}: {
  tier: number | null | undefined;
  reason?: string;
  nextProbeAt?: string;
  score?: number;
}) {
  const normalized = normalizeQualityTier(tier);
  const titleParts: string[] = [];
  if (reason) titleParts.push(`原因：${reason}`);
  if (typeof score === 'number' && Number.isFinite(score)) {
    titleParts.push(`质量分：${score.toFixed(1)}`);
  }
  if (nextProbeAt) titleParts.push(`下次计划探测：${nextProbeAt}`);
  if (normalized === 3) titleParts.push('仅做恢复探测');
  if (normalized === null) {
    return (
      <Badge tone="neutral" variant="outline" title={titleParts.join(' · ') || undefined}>
        未评估
      </Badge>
    );
  }
  return (
    <span className="inline-flex flex-wrap items-center gap-1">
      <Badge
        tone={TIER_TONE[normalized]}
        title={titleParts.join(' · ') || undefined}
        data-tier={normalized}
      >
        {NODE_TIER_LABELS[normalized]}
      </Badge>
      <span className="font-mono text-[11px] text-text-muted">
        {NODE_TIER_SHORT[normalized]}
      </span>
    </span>
  );
}

const NETWORK_TYPE_TONE: Record<NetworkType, BadgeTone> = {
  residential: 'success',
  datacenter: 'warning',
  mobile: 'info',
  proxy: 'danger',
  unknown: 'neutral',
};

/**
 * Exit network type badge. Missing / unrecognized values fall back to
 * "未知" instead of guessing from other fields.
 */
export function NetworkTypeBadge({
  networkType,
  title,
}: {
  networkType: string | null | undefined;
  title?: string;
}) {
  const key = normalizeNetworkType(networkType);
  return (
    <Badge
      tone={NETWORK_TYPE_TONE[key]}
      variant="outline"
      data-network-type={key}
      title={title ?? `network_type=${networkType ?? 'unknown'}`}
    >
      {networkTypeLabel(key)}
    </Badge>
  );
}
