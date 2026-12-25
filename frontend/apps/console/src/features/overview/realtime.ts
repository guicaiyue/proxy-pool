import { useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { streamManager } from '../../shared/realtime';
import { operationQueryKey } from '../../shared/operations';
import { overviewKeys } from './queries';

/**
 * Low-frequency server events that change the overview payloads.
 * High-frequency per-node events are covered by the 4s poll instead of
 * triggering one invalidation per node event.
 */
const REFRESH_EVENTS = new Set([
  'engine.rebuilt',
  'engine.build_failed',
  'entry.listener_changed',
  'node.catalog_changed',
  'node.profile_updated',
  'source.run_finished',
  'source.suspect',
  'probe.sweep_finished',
  'settings.changed',
  'stream.gap',
]);

/** Persistent SSE events carry the Event envelope `{seq,type,at,data}`. */
function eventId(event: { data: string }): string | null {
  try {
    const parsed: unknown = JSON.parse(event.data);
    if (typeof parsed !== 'object' || parsed === null) return null;
    const record = parsed as Record<string, unknown>;
    const data = record.data;
    const payload =
      typeof data === 'object' && data !== null ? (data as Record<string, unknown>) : record;
    return typeof payload.id === 'string' && payload.id !== '' ? payload.id : null;
  } catch {
    return null;
  }
}

/** Subscribe to the shared SSE manager and invalidate overview queries. */
export function useOverviewLiveUpdates(): void {
  const queryClient = useQueryClient();
  useEffect(() => {
    return streamManager.addEventListener((event) => {
      if (event.event === 'operation.updated') {
        const id = eventId(event);
        if (id) {
          void queryClient.invalidateQueries({
            queryKey: operationQueryKey(id),
            exact: true,
          });
        }
        return;
      }
      if (REFRESH_EVENTS.has(event.event)) {
        void queryClient.invalidateQueries({ queryKey: overviewKeys.all });
      }
    });
  }, [queryClient]);
}
