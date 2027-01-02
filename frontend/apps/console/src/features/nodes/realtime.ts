import { useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { streamManager, type SseEvent } from '../../shared/realtime';
import { isTerminalOperationState, operationQueryKey } from '../../shared/operations';
import type { NodeStatusView } from './api';
import { patchStatusHealth, patchStatusProfilePurity } from './model';
import {
  nodeQueryKeys,
  refreshNodeAccessView,
  refreshReachability,
} from './queries';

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

/** `null` is an explicit clear (e.g. disabled_until cleared); undefined means absent. */
function asNullableString(value: unknown): string | null | undefined {
  if (value === null) return null;
  return typeof value === 'string' ? value : undefined;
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
 * - engine.rebuilt / node.access_measured => refresh node status/list/access and candidate views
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
          if (nodeKey) {
            const latency =
              payload.latency_ms === null
                ? null
                : asNumber(payload.latency_ms);
            const failStreak = asNumber(payload.fail_streak);
            const disabledUntil = Object.prototype.hasOwnProperty.call(
              payload,
              'disabled_until',
            )
              ? asNullableString(payload.disabled_until)
              : undefined;
            queryClient.setQueryData<NodeStatusView>(nodeQueryKeys.status, (prev) =>
              patchStatusHealth(prev, {
                node_key: nodeKey,
                ...(latency !== undefined ? { latency_ms: latency } : {}),
                ...(failStreak !== undefined ? { fail_streak: failStreak } : {}),
                ...(disabledUntil !== undefined
                  ? { disabled_until: disabledUntil }
                  : {}),
              }),
            );
            // The access view derives landing availability from node health,
            // so only this node's open view needs a re-read (cancel stale
            // in-flight read first).
            refreshNodeAccessView(queryClient, nodeKey);
          }
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          return;
        }
        case 'node.profile_updated': {
          const nodeKey = asString(payload.node_key);
          if (nodeKey) {
            // The exit may have changed. Only the result GET knows whether the
            // stored rows are stale, so re-read it instead of guessing here.
            void refreshReachability(queryClient, nodeKey);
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
        case 'node.access_path_switched': {
          // The event names the landing node (and its content tags). Refresh only that
          // landing's access view; a payload without a landing key (older
          // emitter) refreshes every access view, which is cheap because only
          // active (open drawer) queries refetch and inactive ones go stale.
          const landingNodeKey = asString(payload.landing_node_key);
          refreshNodeAccessView(queryClient, landingNodeKey);
          void queryClient.invalidateQueries({
            predicate: (query) =>
              query.queryKey[0] === 'nodes' &&
              (query.queryKey[1] === 'landing-chains' ||
                query.queryKey[1] === 'chain-candidates'),
          });
          return;
        }
        case 'engine.rebuilt': {
          // A new engine generation changes outbound availability and
          // invalidates pending_engine waits, so refresh the node views and
          // the candidate lists that depend on engine outbounds.
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.snapshot });
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
          void refreshNodeAccessView(queryClient);
          void queryClient.invalidateQueries({
            predicate: (query) =>
              query.queryKey[0] === 'nodes' &&
              (query.queryKey[1] === 'landing-chains' ||
                query.queryKey[1] === 'chain-candidates'),
          });
          return;
        }
        case 'node.access_measured': {
          // One landing's managed path was measured: re-read its access view,
          // node status/list (effective latency and path type), and candidate
          // views. Port candidate views are invalidated by the ports page's
          // own listener for the same event.
          const nodeKey = asString(payload.node_key);
          void refreshNodeAccessView(queryClient, nodeKey);
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.list });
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
          // The event only carries a partial operation: invalidate the exact
          // detail key and let the full GET answer. Writing `state` into the
          // cache here would make observers see a terminal task with no error
          // detail before the detail arrives.
          void queryClient.invalidateQueries({
            queryKey: operationQueryKey(id),
            exact: true,
          });
          if (state && isTerminalOperationState(state)) {
            void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          }
          return;
        }
        case 'probe.sweep_finished': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          // Probe completion is the natural refresh point for access
          // measurements. Scope to the access key: only active (open) access
          // queries refetch, other cached views are merely marked stale.
          refreshNodeAccessView(queryClient);
          return;
        }
        case 'stream.gap': {
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.snapshot });
          void queryClient.invalidateQueries({ queryKey: nodeQueryKeys.status });
          refreshNodeAccessView(queryClient);
          return;
        }
        default:
          return;
      }
    });
  }, [queryClient]);
}
