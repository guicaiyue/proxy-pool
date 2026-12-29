import { Badge } from './ui';
import {
  requiredServiceLabel,
  serviceStatusView,
} from './labels';
import type { EntryCandidateService } from './api';
import { formatTimestamp } from '../../shared/format/format';

/**
 * Canonical display order for AI-entry service evidence. Services that are not
 * in this list (or duplicates) keep their relative order after the known ones.
 */
const SERVICE_ORDER = ['openai', 'anthropic', 'gemini', 'grok', 'workbuddy'];

function sortServices(
  services: readonly EntryCandidateService[],
): EntryCandidateService[] {
  return [...services].sort((a, b) => {
    const ai = SERVICE_ORDER.indexOf(a.service);
    const bi = SERVICE_ORDER.indexOf(b.service);
    const ar = ai === -1 ? SERVICE_ORDER.length : ai;
    const br = bi === -1 ? SERVICE_ORDER.length : bi;
    return ar - br;
  });
}

/**
 * Per-service AI-entry evidence badges. A stale result shows why it is stale
 * (expired / exit changed) and keeps a non-pass warning, so an old pass never
 * reads as current evidence.
 */
export function ServiceBadges({
  services,
  emptyLabel = '未检测',
}: {
  services?: EntryCandidateService[] | null;
  emptyLabel?: string;
}) {
  if (!services || services.length === 0) {
    return <span className="text-xs text-text-muted">{emptyLabel}</span>;
  }
  return (
    <span className="inline-flex flex-wrap items-center gap-1">
      {sortServices(services).map((service) => {
        const view = serviceStatusView(service);
        const label = requiredServiceLabel(service.service);
        const checked = service.checked_at
          ? `，检测于 ${formatTimestamp(service.checked_at)}`
          : '，未检测';
        return (
          <span key={service.service} title={`${label}：${view.title}${checked}`}>
            <Badge tone={view.tone}>
              {label} {view.label}
            </Badge>
          </span>
        );
      })}
    </span>
  );
}
