import { queryOptions } from '@tanstack/react-query';
import { isApiError, type components } from '@proxy-pool/api-client';
import { apiClient } from '../../shared/api/client';

export type Connection = components['schemas']['Connection'];
export type ConnectionState = components['schemas']['ConnectionState'];
export type ConnectionList = components['schemas']['ConnectionList'];
export type CatalogSnapshot = components['schemas']['CatalogSnapshot'];

/** A connection row plus client-side rates derived from two list samples. */
export interface ConnectionWithRates extends Connection {
  upRate: number;
  downRate: number;
}

export interface ConnectionListWithRates {
  items: ConnectionWithRates[];
  active: number;
}

interface RateSample {
  up: number;
  down: number;
  at: number;
  upRate: number;
  downRate: number;
}

// The backend exposes byte counters, not rates; the list poll computes them
// here so render stays pure (no refs/state written during render).
const rateSamples = new Map<number, RateSample>();

export const connectionKeys = {
  list: ['logs', 'connections'] as const,
  snapshot: ['logs', 'connections', 'snapshot'] as const,
};

export async function fetchConnections(): Promise<ConnectionListWithRates> {
  const result = await apiClient.raw.GET('/api/v1/connections');
  const list = apiClient.unwrap(result);
  const now = Date.now();
  const next = new Map<number, RateSample>();
  const items = list.items.map((item) => {
    const prior = rateSamples.get(item.id);
    let upRate = 0;
    let downRate = 0;
    if (prior) {
      const elapsed = (now - prior.at) / 1000;
      if (elapsed >= 0.3) {
        upRate = Math.max(0, item.bytes_up - prior.up) / elapsed;
        downRate = Math.max(0, item.bytes_down - prior.down) / elapsed;
      } else {
        upRate = prior.upRate;
        downRate = prior.downRate;
      }
    }
    next.set(item.id, {
      up: item.bytes_up,
      down: item.bytes_down,
      at: now,
      upRate,
      downRate,
    });
    return { ...item, upRate, downRate };
  });
  rateSamples.clear();
  for (const [id, sample] of next) rateSamples.set(id, sample);
  return { items, active: list.active };
}

/**
 * Live connection list. The backend keeps active connections plus a bounded
 * closed history; 1.5s polling is enough to compute per-row rates client-side
 * without a second server-side rate subsystem.
 */
export const connectionsQueryOptions = queryOptions({
  queryKey: connectionKeys.list,
  queryFn: fetchConnections,
  staleTime: 0,
  refetchInterval: 1500,
});

export async function fetchConnectionSnapshot(): Promise<CatalogSnapshot> {
  const result = await apiClient.raw.GET('/api/v1/snapshot');
  return apiClient.unwrap(result);
}

export const connectionSnapshotQueryOptions = queryOptions({
  queryKey: connectionKeys.snapshot,
  queryFn: fetchConnectionSnapshot,
  staleTime: 30_000,
});

export async function closeConnection(id: number): Promise<void> {
  const result = await apiClient.raw.POST('/api/v1/connections/{id}/close', {
    params: { path: { id } },
  });
  apiClient.unwrap(result);
}

export function apiErrorMessage(error: unknown): string {
  if (isApiError(error)) {
    const summary = [error.title, error.detail].filter(Boolean).join('：');
    if (error.errors && error.errors.length > 0) {
      const fields = error.errors
        .map((item) => (item.path ? `${item.path}：${item.message}` : item.message))
        .join('；');
      return `${summary || '请求失败'}（${fields}）`;
    }
    return summary || `请求失败（HTTP ${error.status}）`;
  }
  return error instanceof Error ? error.message : '请求失败';
}
