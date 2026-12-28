import { type QueryClient, queryOptions } from '@tanstack/react-query';
import {
  fetchChainCandidates,
  fetchLandingChains,
  fetchNodeAccess,
  fetchNodeProfile,
  fetchNodeReachability,
  fetchNodeStatus,
  fetchNodes,
  fetchSnapshot,
  isNotFoundError,
  type NodeReachability,
} from './api';

export const nodeQueryKeys = {
  snapshot: ['nodes', 'snapshot'] as const,
  status: ['nodes', 'node-status'] as const,
  list: ['nodes', 'list'] as const,
  profiles: ['nodes', 'profile'] as const,
  profile: (key: string) => ['nodes', 'profile', key] as const,
  check: (key: string) => ['nodes', 'check', key] as const,
  reachability: (key: string) => ['nodes', 'reachability', key] as const,
  /** Prefix of every node-access query; invalidate to refresh all mounted views. */
  accessAll: ['nodes', 'access'] as const,
  access: (key: string) => ['nodes', 'access', key] as const,
  landingChains: (key: string) => ['nodes', 'landing-chains', key] as const,
  chainCandidates: (chainId: number) => ['nodes', 'chain-candidates', chainId] as const,
};

/**
 * Short-lived per-node check record kept in the QueryClient. Only the node
 * that started the POST owns it (keyed by nodeKey), and it is cleared or
 * turned into a retained notice once its operation reaches a terminal state.
 */
export type NodeCheckRecord =
  | { status: 'submitting' }
  | { status: 'running'; id: string }
  | { status: 'notice'; tone: 'error' | 'info'; message: string };

export const snapshotQueryOptions = queryOptions({
  queryKey: nodeQueryKeys.snapshot,
  queryFn: fetchSnapshot,
  staleTime: 15_000,
});

export const nodeStatusQueryOptions = queryOptions({
  queryKey: nodeQueryKeys.status,
  queryFn: fetchNodeStatus,
  staleTime: 15_000,
});

/** Quality tier/score list; failures degrade gracefully (no tier shown). */
export const nodesListQueryOptions = queryOptions({
  queryKey: nodeQueryKeys.list,
  queryFn: fetchNodes,
  staleTime: 15_000,
});

export function landingChainsQueryOptions(key: string) {
  return queryOptions({
    queryKey: nodeQueryKeys.landingChains(key),
    queryFn: () => fetchLandingChains(key),
    staleTime: 10_000,
    enabled: key !== '',
  });
}

export function nodeChainCandidatesQueryOptions(chainId: number) {
  return queryOptions({
    queryKey: nodeQueryKeys.chainCandidates(chainId),
    queryFn: () => fetchChainCandidates(chainId),
    staleTime: 10_000,
  });
}

/**
 * Automatic path optimization for one landing node. SSE events refresh this
 * key with an explicit cancel+refetch (so an in-flight stale GET cannot
 * overwrite the event's result). When no event arrives, the active query (an
 * open node drawer) refetches every 15s; unmounting stops the interval.
 */
export function nodeAccessQueryOptions(key: string) {
  return queryOptions({
    queryKey: nodeQueryKeys.access(key),
    queryFn: ({ signal }) => fetchNodeAccess(key, signal),
    staleTime: 15_000,
    refetchInterval: 15_000,
    enabled: key !== '',
  });
}

export function profileQueryOptions(key: string) {
  return queryOptions({
    queryKey: nodeQueryKeys.profile(key),
    queryFn: () => fetchNodeProfile(key),
    staleTime: 15_000,
  });
}

/**
 * Latest AI-entry reachability result. A 404 means "never checked", so it is
 * modelled as `null` data instead of an error (same idea as the untested
 * profile state). Other failures (503 capability missing) stay errors so the
 * section can explain them and keep the last valid result on screen.
 */
export function nodeReachabilityQueryOptions(key: string) {
  return queryOptions({
    queryKey: nodeQueryKeys.reachability(key),
    queryFn: async (): Promise<NodeReachability | null> => {
      try {
        return await fetchNodeReachability(key);
      } catch (error) {
        if (isNotFoundError(error)) return null;
        throw error;
      }
    },
    staleTime: 15_000,
    enabled: key !== '',
  });
}

/**
 * The one way a reachability result is refreshed. A read that started before
 * the task finished must not land after it, so cancel the exact key first and
 * then invalidate it: mounted readers re-read, unopened nodes are only marked
 * stale. Never invalidate all nodes and never guess at exit changes here.
 */
export async function refreshReachability(client: QueryClient, key: string) {
  const filter = { queryKey: nodeQueryKeys.reachability(key), exact: true };
  await client.cancelQueries(filter);
  await client.invalidateQueries(filter);
}

/**
 * Refresh the access view(s) after a realtime event or an explicit measure.
 * Cancelling first aborts an in-flight GET and reverts its partial state, so
 * the old response cannot land after the event and stick in the cache until
 * the next event; the following invalidate then starts a fresh read for active
 * (open) queries.
 */
export function refreshNodeAccessView(
  client: QueryClient,
  nodeKey?: string,
): Promise<void> {
  const queryKey = nodeKey ? nodeQueryKeys.access(nodeKey) : nodeQueryKeys.accessAll;
  const exact = Boolean(nodeKey);
  return client
    .cancelQueries({ queryKey, exact })
    .then(() => client.invalidateQueries({ queryKey, exact }))
    .then(() => undefined);
}

/**
 * After "measure now" finishes: re-read the access view for this landing,
 * node status/list (effective latency may have changed) and every candidate
 * view (node landing chains, chain candidates, port entry candidates).
 */
export async function refreshAfterNodeAccessMeasure(
  client: QueryClient,
  nodeKey: string,
): Promise<void> {
  await Promise.all([
    refreshNodeAccessView(client, nodeKey),
    client.invalidateQueries({ queryKey: nodeQueryKeys.status }),
    client.invalidateQueries({ queryKey: nodeQueryKeys.list }),
    client.invalidateQueries({
      predicate: (query) =>
        query.queryKey[0] === 'nodes' &&
        (query.queryKey[1] === 'landing-chains' ||
          query.queryKey[1] === 'chain-candidates'),
    }),
    client.invalidateQueries({
      predicate: (query) =>
        query.queryKey[0] === 'ports' &&
        query.queryKey[1] === 'entry-candidates',
    }),
  ]);
}
