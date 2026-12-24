import { queryOptions } from '@tanstack/react-query';
import {
  fetchChainCandidates,
  fetchLandingChains,
  fetchNodeProfile,
  fetchNodeReachability,
  fetchNodeStatus,
  fetchNodes,
  fetchOperation,
  fetchSnapshot,
  isNotFoundError,
  type NodeReachability,
} from './api';
import { isTerminalOperationState } from './model';

export const nodeQueryKeys = {
  snapshot: ['nodes', 'snapshot'] as const,
  status: ['nodes', 'node-status'] as const,
  list: ['nodes', 'list'] as const,
  profiles: ['nodes', 'profile'] as const,
  profile: (key: string) => ['nodes', 'profile', key] as const,
  reachability: (key: string) => ['nodes', 'reachability', key] as const,
  landingChains: (key: string) => ['nodes', 'landing-chains', key] as const,
  chainCandidates: (chainId: number) => ['nodes', 'chain-candidates', chainId] as const,
  operations: ['nodes', 'operation'] as const,
  operation: (id: string) => ['nodes', 'operation', id] as const,
};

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

export function operationQueryOptions(id: string) {
  return queryOptions({
    queryKey: nodeQueryKeys.operation(id),
    queryFn: () => fetchOperation(id),
    staleTime: 0,
    refetchInterval: (query) => {
      const state = query.state.data?.state;
      if (state && isTerminalOperationState(state)) return false;
      return 1_000;
    },
  });
}
