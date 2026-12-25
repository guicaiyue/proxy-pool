import { useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { streamManager, type SseEvent } from '../../shared/realtime';
import { isTerminalOperationState, operationQueryKey } from '../../shared/operations';
import { diagnosticsKeys } from './api';

const REFRESH_EVENTS = new Set([
  'engine.rebuilt',
  'engine.build_failed',
  'entry.listener_changed',
  'node.catalog_changed',
  'source.run_finished',
  'source.suspect',
  'probe.sweep_finished',
  'settings.changed',
  'stream.gap',
]);

function asRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

/** Persistent SSE events carry the Event envelope `{seq,type,at,data}`. */
function parsePayload(sse: SseEvent): Record<string, unknown> | null {
  try {
    const parsed: unknown = JSON.parse(sse.data);
    const record = asRecord(parsed);
    if (!record) return null;
    return asRecord(record.data) ?? record;
  } catch {
    return null;
  }
}

function invalidateSummary(queryClient: QueryClient): void {
  void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.diagnostics });
  void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.status });
  void queryClient.invalidateQueries({ queryKey: diagnosticsKeys.engine });
}

/**
 * Live diagnostics refresh: invalidate the three summary queries on engine,
 * listener, catalog and sweep events; `operation.updated` refreshes the
 * tracked reconcile operation and refreshes summaries once it reaches a
 * terminal state.
 */
export function useDiagnosticsRealtime(operationId: string | null): void {
  const queryClient = useQueryClient();
  useEffect(() => {
    return streamManager.addEventListener((sse) => {
      if (REFRESH_EVENTS.has(sse.event)) {
        invalidateSummary(queryClient);
        return;
      }
      if (sse.event !== 'operation.updated') return;
      const payload = parsePayload(sse);
      const id = typeof payload?.id === 'string' ? payload.id : null;
      const state = typeof payload?.state === 'string' ? payload.state : null;
      if (id && operationId && id === operationId) {
        void queryClient.invalidateQueries({
          queryKey: operationQueryKey(id),
          exact: true,
        });
      }
      if (isTerminalOperationState(state)) {
        invalidateSummary(queryClient);
      }
    });
  }, [operationId, queryClient]);
}
