import type {
  Health,
  HealthState,
  Node,
  NodeBase,
  NodeAccessSummary,
  NodeProfile as SchemaNodeProfile,
  NodeStatusView,
  CatalogSnapshot,
} from './api';
import {
  DEFAULT_NODE_PROBE_LADDER_S,
  abnormalDisableText,
  healthDisabledUntilMs,
  healthStateAt,
  normalizeProbeLadder,
  probeLadderTier,
} from '../../shared/health/health';

export {
  DEFAULT_NODE_PROBE_LADDER_S,
  abnormalDisableText,
  healthDisabledUntilMs,
  healthStateAt,
  normalizeProbeLadder,
  probeLadderTier,
};

export type NetworkType =
  | 'residential'
  | 'datacenter'
  | 'mobile'
  | 'proxy'
  | 'unknown';

/**
 * Optional exit-profile fields the backend is adding ahead of the generated TS
 * schema. Keep them optional so older payloads / fixtures stay compatible.
 */
export interface NodeProfileExtras {
  latitude?: number;
  longitude?: number;
  region?: string;
  state?: string;
  network_type?: NetworkType;
  geo_source?: string;
  hosting?: boolean;
  proxy?: boolean;
}

export type NodeProfile = SchemaNodeProfile & NodeProfileExtras;

export type NodeRow = Omit<Node, 'profile'> & {
  profile: NodeProfile | null;
  /** Effective-path summary from /node-status; health.latency_ms stays the direct baseline. */
  access: NodeAccessSummary | null;
};

export type NodeAccessPathType = NodeAccessSummary['path_type'];

export const NODE_PATH_TYPE_LABELS: Record<NodeAccessPathType, string> = {
  direct: '直连',
  transit: '中转',
  unknown: '未知',
};

export function nodePathTypeLabel(value: string | null | undefined): string {
  switch (value) {
    case 'direct':
    case 'transit':
    case 'unknown':
      return NODE_PATH_TYPE_LABELS[value];
    default:
      return NODE_PATH_TYPE_LABELS.unknown;
  }
}

/**
 * Effective-path latency a new connection would use, taken only from a fresh
 * usable sample of the published effective path. `health.latency_ms` is the
 * direct baseline and is never substituted here: when the effective path has
 * no fresh sample the value is genuinely unknown.
 */
export function effectiveLatency(node: NodeRow): number | null {
  const access = node.access;
  if (!access) return null;
  if (!access.latency_fresh) return null;
  const value = access.effective_latency_ms;
  if (typeof value !== 'number' || !Number.isFinite(value)) return null;
  return value;
}

/** Direct baseline latency from the node health record. */
export function directLatency(node: NodeRow): number | null {
  const value = node.health.latency_ms;
  if (typeof value !== 'number' || !Number.isFinite(value)) return null;
  return value;
}

export type NodeTier = 1 | 2 | 3;

export function normalizeQualityTier(value: number | null | undefined): NodeTier | null {
  return value === 1 || value === 2 || value === 3 ? value : null;
}

export const NODE_TIER_LABELS: Record<NodeTier, string> = {
  1: 'T1 高价值',
  2: 'T2 普通',
  3: 'T3 不可用',
};

export const NODE_TIER_SHORT: Record<NodeTier, string> = {
  1: 'T1',
  2: 'T2',
  3: 'T3',
};

export const NODE_TIER_SCHEDULE: Record<NodeTier, string> = {
  1: 'T1 高频',
  2: 'T2 中频',
  3: 'T3 暂停优化（仅做恢复探测）',
};

export function qualityTierLabel(value: number | null | undefined): string {
  const tier = normalizeQualityTier(value);
  return tier === null ? '未评估' : NODE_TIER_LABELS[tier];
}

export const NETWORK_TYPE_LABELS: Record<NetworkType, string> = {
  residential: '家宽',
  datacenter: '机房',
  mobile: '移动',
  proxy: '代理',
  unknown: '未知',
};

export function normalizeNetworkType(value: string | null | undefined): NetworkType {
  switch (value) {
    case 'residential':
    case 'datacenter':
    case 'mobile':
    case 'proxy':
    case 'unknown':
      return value;
    default:
      return 'unknown';
  }
}

export function networkTypeLabel(value: string | null | undefined): string {
  return NETWORK_TYPE_LABELS[normalizeNetworkType(value)];
}

export function countryFlag(country: string | null | undefined): string {
  const code = (country ?? '').trim().toUpperCase();
  if (!/^[A-Z]{2}$/.test(code)) return '';
  return String.fromCodePoint(
    ...[...code].map((char) => 0x1f1e6 + char.charCodeAt(0) - 65),
  );
}

export function formatCoordinates(
  latitude: number | null | undefined,
  longitude: number | null | undefined,
): string {
  if (
    typeof latitude !== 'number' ||
    typeof longitude !== 'number' ||
    !Number.isFinite(latitude) ||
    !Number.isFinite(longitude)
  ) {
    return '—';
  }
  return `${latitude.toFixed(2)}, ${longitude.toFixed(2)}`;
}

export function optionalBoolText(value: boolean | null | undefined): string {
  if (value === true) return '是';
  if (value === false) return '否';
  return '—';
}

export const HEALTH_LABELS: Record<HealthState, string> = {
  unknown: '未知',
  healthy: '健康',
  degraded: '降级',
  down: '不可用',
};

export const HEALTH_FILTER_ORDER: HealthState[] = ['unknown', 'healthy', 'degraded', 'down'];

const HEALTH_SORT_RANK: Record<HealthState, number> = {
  healthy: 0,
  degraded: 1,
  unknown: 2,
  down: 3,
};

export const PURITY_LABELS: Record<string, string> = {
  clean: '纯净',
  moderate: '一般',
  suspicious: '可疑',
  poor: '差',
};

export function healthLabel(state: HealthState): string {
  return HEALTH_LABELS[state] ?? state;
}

export function purityLabel(label: string): string {
  return PURITY_LABELS[label] ?? label;
}

export function emptyHealth(): Health {
  return {
    latency_ms: null,
    checked_at: null,
    fail_streak: 0,
    last_error: '',
    disabled_until: null,
  };
}

/**
 * Combine the catalog snapshot (node metadata) with the independent health /
 * profile view. A node without a status row is genuinely unknown: it has never
 * been measured, so latency stays null rather than becoming a failure.
 */
export function mergeNodes(
  snapshot: CatalogSnapshot | undefined,
  status: NodeStatusView | undefined,
  qualityNodes?: readonly Node[],
): NodeRow[] {
  if (!snapshot) return [];
  const statusByKey = new Map((status?.items ?? []).map((item) => [item.node_key, item]));
  const qualityByKey = new Map((qualityNodes ?? []).map((node) => [node.key, node]));
  return snapshot.nodes.map((base) => {
    const statusItem = statusByKey.get(base.key);
    const quality = qualityByKey.get(base.key);
    return {
      ...base,
      health: statusItem?.health ?? emptyHealth(),
      profile: statusItem?.profile ?? null,
      access: statusItem?.access ?? null,
      ...(quality
        ? {
            quality_tier: quality.quality_tier,
            quality_score: quality.quality_score,
            quality_reason: quality.quality_reason,
            quality_updated_at: quality.quality_updated_at,
            next_probe_at: quality.next_probe_at,
          }
        : {}),
    };
  });
}

export interface NodeFilterState {
  q: string;
  country: string;
  protocol: string;
  sourceId: string;
  health: '' | HealthState;
  tier: '' | '1' | '2' | '3' | 'unknown';
  disabled: 'all' | 'true' | 'false';
  tag: string;
}

export const INITIAL_NODE_FILTERS: NodeFilterState = {
  q: '',
  country: '',
  protocol: '',
  sourceId: '',
  health: '',
  tier: '',
  disabled: 'all',
  tag: '',
};

export function hasActiveFilters(filters: NodeFilterState): boolean {
  return (
    filters.q.trim() !== '' ||
    filters.country !== '' ||
    filters.protocol !== '' ||
    filters.sourceId !== '' ||
    filters.health !== '' ||
    filters.tier !== '' ||
    filters.disabled !== 'all' ||
    filters.tag !== ''
  );
}

export interface NodeFilterOptions {
  countries: string[];
  protocols: string[];
  sourceIds: number[];
  tags: string[];
}

export function filterOptions(nodes: NodeRow[]): NodeFilterOptions {
  const countries = new Set<string>();
  const protocols = new Set<string>();
  const sourceIds = new Set<number>();
  const tags = new Set<string>();
  for (const node of nodes) {
    if (node.country) countries.add(node.country);
    if (node.protocol) protocols.add(node.protocol);
    for (const source of node.sources) sourceIds.add(source.source_id);
    for (const tag of node.tags) if (tag) tags.add(tag);
  }
  return {
    countries: [...countries].sort((a, b) => a.localeCompare(b)),
    protocols: [...protocols].sort((a, b) => a.localeCompare(b)),
    sourceIds: [...sourceIds].sort((a, b) => a - b),
    tags: [...tags].sort((a, b) => a.localeCompare(b)),
  };
}

export function filterNodes(nodes: NodeRow[], filters: NodeFilterState): NodeRow[] {
  const q = filters.q.trim().toLowerCase();
  const country = filters.country.toLowerCase();
  const protocol = filters.protocol.toLowerCase();
  const tag = filters.tag.toLowerCase();
  const sourceId = filters.sourceId === '' ? null : Number(filters.sourceId);

  return nodes.filter((node) => {
    if (q) {
      const haystack = [
        node.name,
        node.key,
        node.server,
        node.country,
        node.note,
        node.protocol,
        ...node.tags,
      ]
        .join(' ')
        .toLowerCase();
      if (!haystack.includes(q)) return false;
    }
    if (country && node.country.toLowerCase() !== country) return false;
    if (protocol && node.protocol.toLowerCase() !== protocol) return false;
    if (
      sourceId !== null &&
      Number.isFinite(sourceId) &&
      !node.sources.some((source) => source.source_id === sourceId)
    ) {
      return false;
    }
    if (filters.health && healthStateAt(node.health) !== filters.health) return false;
    if (filters.tier) {
      const tier = normalizeQualityTier(node.quality_tier);
      if (filters.tier === 'unknown') {
        if (tier !== null) return false;
      } else if (tier !== Number(filters.tier)) {
        return false;
      }
    }
    if (filters.disabled === 'true' && !node.disabled) return false;
    if (filters.disabled === 'false' && node.disabled) return false;
    if (tag && !node.tags.some((item) => item.toLowerCase() === tag)) return false;
    return true;
  });
}

export type SortField =
  | 'name'
  | 'protocol'
  | 'country'
  | 'health'
  | 'latency'
  | 'purity'
  | 'tier'
  | 'last_seen';

export type SortDirection = 'asc' | 'desc';

export interface NodeSortState {
  field: SortField;
  dir: SortDirection;
}

/** Fastest first; unknown/unavailable nodes are always pushed to the end. */
export const DEFAULT_NODE_SORT: NodeSortState = {
  field: 'latency',
  dir: 'asc',
};

function compareText(a: string, b: string): number {
  return a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' });
}

function compareNullableNumber(
  a: number | null | undefined,
  b: number | null | undefined,
  dir: SortDirection,
): number {
  const aMissing = typeof a !== 'number' || !Number.isFinite(a);
  const bMissing = typeof b !== 'number' || !Number.isFinite(b);
  if (aMissing && bMissing) return 0;
  // Missing values sort last in both directions, never ahead of real values.
  if (aMissing) return 1;
  if (bMissing) return -1;
  return dir === 'asc' ? a - b : b - a;
}

function compareNullableText(
  a: string | null | undefined,
  b: string | null | undefined,
  dir: SortDirection,
): number {
  if (!a) return b ? 1 : 0;
  if (!b) return -1;
  const value = compareText(a, b);
  return dir === 'asc' ? value : -value;
}

function tieBreak(a: NodeRow, b: NodeRow): number {
  return compareText(a.name, b.name) || compareText(a.key, b.key);
}

function nodeCountry(node: NodeRow): string {
  return node.profile?.country?.trim() || node.country;
}

/**
 * Latency used for sorting: the effective-path latency when the status view
 * publishes an access summary. Older payloads without an access summary fall
 * back to the direct health baseline, where unknown/down nodes have no usable
 * latency even if a stale number lingers in the record.
 */
export function sortableLatency(node: NodeRow): number | null {
  const effective = effectiveLatency(node);
  if (effective !== null) return effective;
  if (node.access) return null;
  const state = healthStateAt(node.health);
  if (state === 'unknown' || state === 'down') return null;
  const value = node.health.latency_ms;
  if (typeof value !== 'number' || !Number.isFinite(value)) return null;
  return value;
}

export function sortNodes(nodes: NodeRow[], sort: NodeSortState): NodeRow[] {
  const sorted = [...nodes];
  const factor = sort.dir === 'asc' ? 1 : -1;
  sorted.sort((a, b) => {
    switch (sort.field) {
      case 'protocol':
        return compareText(a.protocol, b.protocol) * factor || tieBreak(a, b);
      case 'country':
        return compareText(nodeCountry(a), nodeCountry(b)) * factor || tieBreak(a, b);
      case 'health': {
        const diff =
          HEALTH_SORT_RANK[healthStateAt(a.health)] -
          HEALTH_SORT_RANK[healthStateAt(b.health)];
        return diff * factor || tieBreak(a, b);
      }
      case 'latency':
        return (
          compareNullableNumber(sortableLatency(a), sortableLatency(b), sort.dir) ||
          tieBreak(a, b)
        );
      case 'purity':
        return (
          compareNullableNumber(
            a.profile?.purity.score,
            b.profile?.purity.score,
            sort.dir,
          ) || tieBreak(a, b)
        );
      case 'tier':
        return (
          compareNullableNumber(
            normalizeQualityTier(a.quality_tier),
            normalizeQualityTier(b.quality_tier),
            sort.dir,
          ) || tieBreak(a, b)
        );
      case 'last_seen':
        return (
          compareNullableText(a.last_seen_at, b.last_seen_at, sort.dir) ||
          tieBreak(a, b)
        );
      case 'name':
      default:
        return compareText(a.name, b.name) * factor || compareText(a.key, b.key);
    }
  });
  return sorted;
}

/** Apply PATCH/bulk responses to the catalog cache without refetching it. */
export function patchSnapshotNodes(
  prev: CatalogSnapshot | undefined,
  updates: NodeBase[],
): CatalogSnapshot | undefined {
  if (!prev || updates.length === 0) return prev;
  const byKey = new Map(updates.map((update) => [update.key, update]));
  return {
    ...prev,
    nodes: prev.nodes.map((node) => {
      const update = byKey.get(node.key);
      if (!update) return node;
      return {
        ...node,
        disabled: update.disabled,
        tags: update.tags,
        note: update.note,
        country: update.country,
        dns_servers: update.dns_servers,
        revision: update.revision,
      };
    }),
  };
}

export function patchStatusNodes(
  prev: NodeStatusView | undefined,
  updates: Node[],
): NodeStatusView | undefined {
  if (!prev || updates.length === 0) return prev;
  const byKey = new Map(prev.items.map((item) => [item.node_key, item]));
  for (const update of updates) {
    const existing = byKey.get(update.key);
    byKey.set(update.key, {
      node_key: update.key,
      health: update.health,
      profile: update.profile,
      ...(existing?.access !== undefined ? { access: existing.access } : {}),
    });
  }
  return { ...prev, items: [...byKey.values()] };
}

export function patchStatusHealth(
  prev: NodeStatusView | undefined,
  patch: {
    node_key: string;
    latency_ms?: number | null;
    checked_at?: string | null;
    fail_streak?: number;
    disabled_until?: string | null;
  },
): NodeStatusView | undefined {
  if (!prev) return prev;
  const nextHealth = (health: Health): Health => ({
    ...health,
    ...(patch.latency_ms !== undefined ? { latency_ms: patch.latency_ms } : {}),
    ...(patch.checked_at !== undefined ? { checked_at: patch.checked_at } : {}),
    ...(patch.fail_streak !== undefined ? { fail_streak: patch.fail_streak } : {}),
    ...(patch.disabled_until !== undefined
      ? { disabled_until: patch.disabled_until }
      : {}),
  });
  const existing = prev.items.find((item) => item.node_key === patch.node_key);
  if (!existing) {
    return {
      ...prev,
      items: [
        ...prev.items,
        {
          node_key: patch.node_key,
          health: nextHealth(emptyHealth()),
          profile: null,
        },
      ],
    };
  }
  return {
    ...prev,
    items: prev.items.map((item) => {
      if (item.node_key !== patch.node_key) return item;
      return {
        ...item,
        health: nextHealth(item.health),
      };
    }),
  };
}

export function patchStatusProfilePurity(
  prev: NodeStatusView | undefined,
  patch: { node_key: string; purity_score?: number; purity_label?: string },
): NodeStatusView | undefined {
  if (!prev) return prev;
  const labels = ['clean', 'moderate', 'suspicious', 'poor'] as const;
  const label = labels.find((candidate) => candidate === patch.purity_label);
  return {
    ...prev,
    items: prev.items.map((item) => {
      if (item.node_key !== patch.node_key || !item.profile) return item;
      return {
        ...item,
        profile: {
          ...item.profile,
          purity: {
            ...item.profile.purity,
            ...(patch.purity_score !== undefined ? { score: patch.purity_score } : {}),
            ...(label ? { label } : {}),
          },
        },
      };
    }),
  };
}
