import { useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { streamManager } from '../../shared/realtime';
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

/** Subscribe to the shared SSE manager and invalidate overview queries. */
export function useOverviewLiveUpdates(): void {
  const queryClient = useQueryClient();
  useEffect(() => {
    return streamManager.addEventListener((event) => {
      if (event.event === 'operation.updated') {
        void queryClient.invalidateQueries({ queryKey: overviewKeys.operations });
        return;
      }
      if (REFRESH_EVENTS.has(event.event)) {
        void queryClient.invalidateQueries({ queryKey: overviewKeys.all });
      }
    });
  }, [queryClient]);
}
