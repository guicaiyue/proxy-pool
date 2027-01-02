import { Badge } from './ui';
import { formatRelativeTime } from '../../shared/format/format';
import {
  HEALTH_LABELS,
  HEALTH_TONES,
  NETWORK_TYPE_LABELS,
  PURITY_LABELS,
  ipFamilyOf,
  latencyTone,
  nodeLatency,
  nodeQualityLabel,
  purityTone,
  qualityTone,
} from './nodeLabels';
import type { NodeDetail } from './api';
import { healthStateAt } from '../../shared/health/health';

/**
 * The two detail rows shared by the account target summary and the node
 * picker's hover tooltip: exit IP/country/network/ASN, then latency/health,
 * quality and purity.
 */
export function NodeInfoFields({ node }: { node: NodeDetail }) {
  const profile = node.profile ?? null;
  const exitIp = profile?.exit_ip ?? '';
  const family = ipFamilyOf(exitIp);
  const country = profile?.country || node.country || '';
  const network = profile?.network_type ?? '';
  const latency = nodeLatency(node);
  const healthState = node.health ? healthStateAt(node.health) : 'unknown';
  const checkedAt = node.health?.checked_at ?? null;
  const tier = node.quality_tier ?? null;
  const qualityReason = node.quality_reason ?? '';
  const purity = profile?.purity;
  const asn = profile?.asn ?? 0;
  const org = profile?.org ?? '';

  return (
    <>
      <p className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs text-text-muted">
        <span>
          出口 <span className="font-mono text-text">{exitIp || '未测出'}</span>
          {family ? ` · ${family}` : ''}
        </span>
        <span>国家 {country || '未测出'}</span>
        {network ? <span>{NETWORK_TYPE_LABELS[network] ?? network}</span> : null}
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
          <Badge tone={qualityTone(tier)}>{nodeQualityLabel(node)}</Badge>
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
  );
}
