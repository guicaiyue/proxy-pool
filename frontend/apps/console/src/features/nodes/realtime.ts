import { useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { streamManager, type SseEvent } from '../../shared/realtime';
import type { NodeStatusView, Operation } from './api';
import {
  isTerminalOperationState,
  patchStatusHealth,
  patchStatusProfilePurity,
} from './model';
import { nodeQueryKeys } from './queries';

type Payload = Record<string, unknown>;

function asRecord(value: unknown): Payload | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Payload)
    : null;
}

function asString(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function asNumber(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

function asHealthState(value: unknown): 'unknown' | 'healthy' | 'degraded' | 'down' | undefined {
  return value === 'unknown' ||
    value === 'healthy' ||
    value === 'degraded' ||
    value === 'down'
    ? value
    : undefined;
}

export interface ParsedNodeEvent {
  type: string;
  payload: Payload;
}

/**
 * Persistent SSE events carry the full Event JSON `{seq,type,at,data}` in
 * `data`; tolerate a bare payload / direct envelope as well so tests and
 * proxies that relay only the inner object keep working.
 */
export function parseNodeEvent(event: SseEvent): ParsedNodeEvent | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(event.data);
  } catch {
    return null;
  }
  const record = asRecord(parsed);
  if (!record) return null;
  const data = asRecord(record.data);
  const type =
    (event.event && event.event !== 'message' ? event.event : undefined) ??
    asString(record.type) ??
    '';
  if (!type) return null;
  return { type, payload: data ?? record };
}

/**
 * Bind the nodes page to the single realtime stream:
 * - node.catalog_changed => refetch /snapshot
 * - node.health_changed / node.profile_updated => patch + refetch /node-status
 * - operation.updated => refresh the tracked operation and node status on completion
 */
export function useNodeRealtime(): void {
  const queryClient = useQueryClient();

  useEffect(() => {
    return streamManager.addEventListener((event) => {
      const parsed = parseNodeEvent(event);
      if (!parsed) return;
      const { type, payload } = parsed;

      switch (type) {
        case 'node.catalog_changed': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.snapshot });
          return;
        }
        case 'node.health_changed': {
          const nodeKey = asString(payload.node_key);
          const state = asHealthState(payload.state);
          if (nodeKey && state) {
            const latency =
              payload.latency_ms === null
                ? null
                : asNumber(payload.latency_ms);
            queryClient.setQueryData<NodeStatusView>(nodeQueryKeys.status, (prev) =>
              patchStatusHealth(prev, {
                node_key: nodeKey,
                state,
                ...(latency !== undefined ? { latency_ms: latency } : {}),
              }),
            );
          }
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          return;
        }
        case 'node.profile_updated': {
          const nodeKey = asString(payload.node_key);
          if (nodeKey) {
            const purityScore = asNumber(payload.purity_score);
            const purityLabel = asString(payload.purity_label);
            queryClient.setQueryData<NodeStatusView>(nodeQueryKeys.status, (prev) =>
              patchStatusProfilePurity(prev, {
                node_key: nodeKey,
                ...(purityScore !== undefined ? { purity_score: purityScore } : {}),
                ...(purityLabel !== undefined ? { purity_label: purityLabel } : {}),
              }),
            );
            void queryClient.invalidateQueries({
              queryKey: nodeQueryKeys.profile(nodeKey),
              exact: true,
            });
          }
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          return;
        }
        case 'node.tier_changed': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
          return;
        }
        case 'chain.node_switched': {
          void queryClient.invalidateQueries({
            predicate: (query) =>
              query.queryKey[0] === 'nodes' &&
              (query.queryKey[1] === 'landing-chains' ||
                query.queryKey[1] === 'chain-candidates'),
          });
          return;
        }
        case 'operation.updated': {
          const id = asString(payload.id);
          const state = asString(payload.state);
          if (!id) return;
          queryClient.setQueryData<Operation>(nodeQueryKeys.operation(id), (prev) => {
            if (!prev) return prev;
            return {
              ...prev,
              state:
                state === 'queued' ||
                state === 'running' ||
                state === 'succeeded' ||
                state === 'failed' ||
                state === 'canceled'
                  ? state
                  : prev.state,
            };
          });
          void queryClient.invalidateQueries({
            queryKey: nodeQueryKeys.operation(id),
            exact: true,
          });
          if (state && isTerminalOperationState(state)) {
            void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          }
          return;
        }
        case 'probe.sweep_finished': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          return;
        }
        case 'stream.gap': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.snapshot });
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          return;
        }
        default:
          return;
      }
    });
  }, [queryClient]);
}
