import type { components } from '@proxy-pool/api-client/schema';
import type { LogLine, LogLevel } from '@proxy-pool/ui';
import { formatTimestamp } from '../../shared/format/format';

export type LogEntry = components['schemas']['LogEntry'];
export type LogList = components['schemas']['LogList'];
export type LevelFilter = LogLevel | 'all';

/** Fixed-size ring buffer cap for the rendered log feed. */
export const LOG_BUFFER_LIMIT = 2000;
/** OpenAPI `limit` maximum is 200. */
export const LOG_PAGE_LIMIT = 200;
/** Cap history backfill pagination (25 * 200 = 5000 lines read, last 2000 kept). */
export const LOG_MAX_HISTORY_PAGES = 25;
/** Cap gap-fill pagination after a detected sequence hole. */
export const LOG_GAP_MAX_PAGES = 5;

const LOG_LEVELS: readonly LogLevel[] = ['debug', 'info', 'warn', 'error'];

export function isLogLevel(value: unknown): value is LogLevel {
  return typeof value === 'string' && (LOG_LEVELS as readonly string[]).includes(value);
}

export function maxLogSeq(entries: readonly LogEntry[]): number {
  let max = 0;
  for (const entry of entries) {
    if (entry.seq > max) max = entry.seq;
  }
  return max;
}

/** Merge, dedupe by seq, sort ascending (chronological) and enforce the ring cap. */
export function mergeLogEntries(...lists: ReadonlyArray<readonly LogEntry[]>): LogEntry[] {
  const bySeq = new Map<number, LogEntry>();
  for (const list of lists) {
    for (const entry of list) {
      bySeq.set(entry.seq, entry);
    }
  }
  return [...bySeq.values()]
    .sort((a, b) => a.seq - b.seq)
    .slice(-LOG_BUFFER_LIMIT);
}

/**
 * Replace the older history with a fresh server response while keeping any
 * live entries that arrived after the fetched window.
 */
export function mergeHistoryWithLive(
  history: readonly LogEntry[],
  current: readonly LogEntry[],
): LogEntry[] {
  const historyMax = maxLogSeq(history);
  const newer = current.filter((entry) => entry.seq > historyMax);
  return mergeLogEntries(history, newer);
}

/** Parse one SSE `event: log` payload (LogEntry JSON; tolerate a `type: "log"` field). */
export function parseLogEvent(raw: string): LogEntry | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return null;
  const record = parsed as Record<string, unknown>;
  const { seq, at, level, message } = record;
  if (typeof seq !== 'number' || !Number.isFinite(seq)) return null;
  if (typeof at !== 'string' || typeof message !== 'string' || !isLogLevel(level)) return null;
  const attrsRecord =
    typeof record.attrs === 'object' && record.attrs !== null && !Array.isArray(record.attrs)
      ? (record.attrs as Record<string, unknown>)
      : undefined;
  const attrs = attrsRecord && Object.keys(attrsRecord).length > 0 ? attrsRecord : undefined;
  return { seq, at, level, message, ...(attrs ? { attrs } : {}) };
}

export function matchesLevel(filter: LevelFilter, level: LogEntry['level']): boolean {
  return filter === 'all' || filter === level;
}

export function formatLogText(entry: LogEntry): string {
  if (entry.attrs && Object.keys(entry.attrs).length > 0) {
    return `${entry.message} ${JSON.stringify(entry.attrs)}`;
  }
  return entry.message;
}

export function exportLogLines(entries: readonly LogEntry[]): string {
  return entries
    .map((entry) => `${entry.seq} ${entry.at} ${entry.level.toUpperCase()} ${formatLogText(entry)}`)
    .join('\n');
}

export function toLogLine(entry: LogEntry): LogLine {
  return {
    id: entry.seq,
    text: formatLogText(entry),
    level: entry.level,
    timestamp: formatTimestamp(entry.at),
  };
}
