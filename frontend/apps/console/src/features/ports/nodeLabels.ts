import type { BadgeTone } from './ui';
import type { NodeBase, NodeDetail } from './api';

export const NETWORK_TYPE_LABELS: Record<string, string> = {
  residential: '家宽',
  datacenter: '机房',
  mobile: '移动',
  proxy: '代理',
  unknown: '未知',
};

export const HEALTH_LABELS: Record<string, string> = {
  healthy: '正常',
  degraded: '降级',
  unknown: '未知',
  down: '不可用',
};

export const HEALTH_TONES: Record<string, BadgeTone> = {
  healthy: 'success',
  degraded: 'warning',
  unknown: 'neutral',
  down: 'danger',
};

export const PURITY_LABELS: Record<string, string> = {
  clean: '干净',
  moderate: '一般',
  suspicious: '可疑',
  poor: '差',
};

export const TIER_LABELS: Record<number, string> = {
  1: 'T1',
  2: 'T2',
  3: 'T3',
};

export const TIER_TONES: Record<number, BadgeTone> = {
  1: 'success',
  2: 'info',
  3: 'danger',
};

export function ipFamilyOf(exitIp: string): string {
  if (!exitIp) return '';
  if (/^(\d{1,3}\.){3}\d{1,3}$/.test(exitIp)) return 'IPv4';
  if (exitIp.includes(':')) return 'IPv6';
  return '';
}

export function latencyTone(latencyMs: number | null): BadgeTone {
  if (latencyMs == null) return 'neutral';
  if (latencyMs <= 200) return 'success';
  if (latencyMs <= 500) return 'info';
  return 'warning';
}

export function purityTone(score: number): BadgeTone {
  if (score >= 80) return 'success';
  if (score >= 60) return 'info';
  if (score >= 40) return 'warning';
  return 'danger';
}

export function qualityTone(tier: number | null | undefined): BadgeTone {
  if (tier == null) return 'neutral';
  return TIER_TONES[tier] ?? 'neutral';
}

export function nodeLatency(node?: NodeDetail | null): number | null {
  return node?.health?.latency_ms ?? null;
}

/**
 * Region shown next to a node in the picker: the node's own country first,
 * falling back to the measured exit country when the node config has none.
 */
export function nodeCountry(
  node?: Pick<NodeBase, 'country'> | null,
  detail?: NodeDetail | null,
): string {
  return node?.country || detail?.country || detail?.profile?.country || '';
}

export function nodeQualityLabel(node?: NodeDetail | null): string {
  const score = node?.quality_score;
  if (score == null) return '未评';
  const tier = node?.quality_tier;
  return `${Math.round(score)}${tier != null ? ` · ${TIER_LABELS[tier] ?? `T${tier}`}` : ''}`;
}
