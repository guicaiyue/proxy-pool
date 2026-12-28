import { Badge, type BadgeTone } from './ui';
import type { EntryCandidate } from './api';

type PathType = EntryCandidate['path_type'];

export const PATH_TYPE_LABELS: Record<PathType, string> = {
  direct: '直连',
  transit: '中转',
  unknown: '未知',
};

const PATH_TYPE_TONES: Record<PathType, BadgeTone> = {
  direct: 'info',
  transit: 'success',
  unknown: 'neutral',
};

function normalizePathType(value: string | null | undefined): PathType {
  return value === 'direct' || value === 'transit' ? value : 'unknown';
}

/**
 * Effective path type behind a candidate latency: direct, transit (managed
 * transit prefix to the fixed landing), or unknown. Never inferred from the
 * latency value itself.
 */
export function PathTypeBadge({
  pathType,
  testId,
}: {
  pathType: string | null | undefined;
  testId?: string;
}) {
  const normalized = normalizePathType(pathType);
  return (
    <span
      data-testid={testId}
      data-path-type={normalized}
      title={`生效路径：${PATH_TYPE_LABELS[normalized]}`}
    >
      <Badge tone={PATH_TYPE_TONES[normalized]}>
        {PATH_TYPE_LABELS[normalized]}
      </Badge>
    </span>
  );
}
