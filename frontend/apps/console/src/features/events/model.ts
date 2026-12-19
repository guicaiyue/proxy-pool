import type { components } from '@proxy-pool/api-client/schema';
import type { BadgeTone } from '@proxy-pool/ui';
import type { SseEvent } from '../../shared/realtime';

export type Event = components['schemas']['Event'];
export type EventList = components['schemas']['EventList'];

export const EVENT_PAGE_LIMIT = 200;
export const EVENT_BUFFER_LIMIT = 1000;
/** Fallback polling while live updates are not paused. */
export const EVENTS_POLL_MS = 15_000;

export const KNOWN_EVENT_TYPES = [
  'engine.rebuilt',
  'engine.build_failed',
  'source.run_finished',
  'source.suspect',
  'node.catalog_changed',
  'node.health_changed',
  'node.profile_updated',
  'node.tier_changed',
  'entry.listener_changed',
  'chain.auto_switched',
  'chain.node_switched',
  'operation.updated',
  'probe.sweep_finished',
  'settings.changed',
  'stream.gap',
] as const;

function asRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

export function maxEventSeq(events: readonly Event[]): number {
  let max = 0;
  for (const event of events) {
    if (event.seq > max) max = event.seq;
  }
  return max;
}

/** Merge, dedupe by seq, newest first, and enforce the buffer cap. */
export function mergeEvents(...lists: ReadonlyArray<readonly Event[]>): Event[] {
  const bySeq = new Map<number, Event>();
  for (const list of lists) {
    for (const event of list) {
      bySeq.set(event.seq, event);
    }
  }
  return [...bySeq.values()]
    .sort((a, b) => b.seq - a.seq)
    .slice(0, EVENT_BUFFER_LIMIT);
}

/**
 * Replace the old history window with a fresh server response while keeping
 * live events newer than the fetched window.
 */
export function mergeHistoryWithLive(
  history: readonly Event[],
  current: readonly Event[],
): Event[] {
  const historyMax = maxEventSeq(history);
  const newer = current.filter((event) => event.seq > historyMax);
  return mergeEvents(history, newer);
}

/**
 * Parse one core SSE event. Persistent events carry the full `Event` envelope
 * `{seq,type,at,data}` in `data`; a bare payload with a seq and the SSE event
 * name is tolerated as well.
 */
export function parseEventSse(sse: SseEvent): Event | null {
  if (!sse.data) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(sse.data);
  } catch {
    return null;
  }
  const record = asRecord(parsed);
  if (!record) return null;
  const seq = typeof record.seq === 'number' && Number.isFinite(record.seq) ? record.seq : null;
  if (seq === null) return null;
  const sseType = sse.event && sse.event !== 'message' ? sse.event : undefined;
  const recordType = typeof record.type === 'string' && record.type ? record.type : undefined;
  const type = recordType ?? sseType;
  if (!type) return null;
  const at = typeof record.at === 'string' ? record.at : new Date().toISOString();
  const isEnvelope =
    recordType !== undefined && ('at' in record || 'data' in record);
  const data = isEnvelope ? asRecord(record.data) : record;
  return { seq, type, at, ...(data ? { data } : {}) };
}

export function eventTypeTone(type: string): BadgeTone {
  if (
    type.endsWith('failed') ||
    type === 'source.suspect' ||
    type === 'stream.gap' ||
    type === 'entry.listener_changed'
  ) {
    return 'danger';
  }
  if (type === 'engine.rebuilt' || type === 'operation.updated') return 'info';
  if (type === 'chain.auto_switched' || type === 'chain.node_switched') return 'info';
  if (
    type === 'settings.changed' ||
    type === 'node.catalog_changed' ||
    type === 'node.tier_changed' ||
    type === 'probe.sweep_finished'
  ) {
    return 'warning';
  }
  return 'neutral';
}

const SUMMARY_KEYS = [
  'error',
  'hash',
  'state',
  'source_id',
  'run_id',
  'node_key',
  'entry_id',
  'id',
  'kind',
  'count',
  'node_count',
  'prev_count',
  'total',
  'failed',
  'suspect',
  'applied',
  'latest_seq',
  'window',
  'keys',
  'purity_score',
  'latency_ms',
  'chain_id',
  'landing_node_key',
  'old_prefix',
  'new_prefix',
  'old_tier',
  'new_tier',
  'reason',
] as const;

function formatSummaryValue(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

/** Compact one-line summary of an event's `data` for the list row. */
export function summarizeEvent(event: Event): string {
  const data = event.data;
  if (!data) return '—';
  const keys = Object.keys(data);
  if (keys.length === 0) return '—';
  const ordered = [
    ...SUMMARY_KEYS.filter((key) => Object.hasOwn(data, key)),
    ...keys.filter((key) => !(SUMMARY_KEYS as readonly string[]).includes(key)),
  ].slice(0, 5);
  return ordered
    .map((key) => `${key}=${formatSummaryValue(data[key])}`)
    .join(' · ');
}
