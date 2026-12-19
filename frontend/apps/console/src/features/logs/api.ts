import { queryOptions } from '@tanstack/react-query';
import { apiClient } from '../../shared/api/client';
import {
  LOG_GAP_MAX_PAGES,
  LOG_MAX_HISTORY_PAGES,
  LOG_PAGE_LIMIT,
  mergeLogEntries,
  type LevelFilter,
  type LogEntry,
  type LogList,
} from './model';

export const logsKeys = {
  all: ['logs'] as const,
  history: (level: LevelFilter) => ['logs', 'history', level] as const,
};

export interface LogPageArgs {
  after?: number;
  limit?: number;
  level?: Exclude<LevelFilter, 'all'>;
}

export async function fetchLogPage(args: LogPageArgs): Promise<LogList> {
  const query: { after?: number; limit?: number; level?: Exclude<LevelFilter, 'all'> } = {
    after: args.after ?? 0,
    limit: args.limit ?? LOG_PAGE_LIMIT,
  };
  if (args.level) query.level = args.level;
  const result = await apiClient.raw.GET('/api/v1/logs', { params: { query } });
  return apiClient.unwrap(result);
}

/**
 * Load persisted history from `after=0` following `seq` pages until the
 * backend runs out, keeping the most recent LOG_BUFFER_LIMIT lines.
 */
export async function fetchLogHistory(level: LevelFilter): Promise<LogEntry[]> {
  const collected: LogEntry[] = [];
  let after = 0;
  for (let page = 0; page < LOG_MAX_HISTORY_PAGES; page += 1) {
    const data = await fetchLogPage({
      after,
      limit: LOG_PAGE_LIMIT,
      ...(level === 'all' ? {} : { level }),
    });
    if (data.items.length === 0) break;
    collected.push(...data.items);
    const next = data.items[data.items.length - 1]?.seq ?? after;
    if (data.items.length < LOG_PAGE_LIMIT || next <= after) break;
    after = next;
  }
  return mergeLogEntries(collected);
}

/** Backfill missing entries after a sequence hole (`GET /logs?after=<seq>`). */
export async function fetchLogsAfter(after: number, level: LevelFilter): Promise<LogEntry[]> {
  const collected: LogEntry[] = [];
  let cursor = after;
  for (let page = 0; page < LOG_GAP_MAX_PAGES; page += 1) {
    const data = await fetchLogPage({
      after: cursor,
      limit: LOG_PAGE_LIMIT,
      ...(level === 'all' ? {} : { level }),
    });
    if (data.items.length === 0) break;
    collected.push(...data.items);
    const next = data.items[data.items.length - 1]?.seq ?? cursor;
    if (data.items.length < LOG_PAGE_LIMIT || next <= cursor) break;
    cursor = next;
  }
  return mergeLogEntries(collected);
}

export function logsHistoryQueryOptions(level: LevelFilter) {
  return queryOptions<LogEntry[]>({
    queryKey: logsKeys.history(level),
    queryFn: () => fetchLogHistory(level),
    staleTime: 0,
    refetchOnWindowFocus: false,
  });
}
