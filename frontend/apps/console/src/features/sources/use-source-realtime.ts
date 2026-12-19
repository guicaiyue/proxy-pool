import { useEffect } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { streamManager } from '../../shared/realtime';
import { sourceKeys } from './api';

const SOURCE_EVENTS = new Set([
  'source.run_finished',
  'source.suspect',
  'node.catalog_changed',
  'settings.changed',
]);

/** Invalidate source queries when the backend reports a source/catalog change over SSE. */
export function useSourceRealtime(): void {
  const queryClient = useQueryClient();
  useEffect(
    () =>
      streamManager.addEventListener((event) => {
        if (!SOURCE_EVENTS.has(event.event)) return;
        void queryClient.invalidateQueries({ queryKey: sourceKeys.all });
      }),
    [queryClient],
  );
}
