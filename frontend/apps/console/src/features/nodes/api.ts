import { isApiError, type components } from '@proxy-pool/api-client';
import { apiClient } from '../../shared/api/client';

export type CatalogSnapshot = components['schemas']['CatalogSnapshot'];
export type Node = components['schemas']['Node'];
export type NodeBase = components['schemas']['NodeBase'];
export type NodeBulkRequest = components['schemas']['NodeBulkRequest'];
export type NodeBulkResult = components['schemas']['NodeBulkResult'];
export type NodePatch = components['schemas']['NodePatch'];
export type NodeProfile = components['schemas']['NodeProfile'];
export type NodeStatusView = components['schemas']['NodeStatusView'];
export type Operation = components['schemas']['Operation'];
export type OperationState = components['schemas']['OperationState'];
export type Health = components['schemas']['Health'];
export type HealthState = components['schemas']['HealthState'];
export type Chain = components['schemas']['Chain'];
export type ChainCandidate = components['schemas']['ChainCandidate'];
export type NodeList = components['schemas']['NodeList'];
export type NodeReachability = components['schemas']['NodeReachability'];
export type ReachabilityItem = components['schemas']['ReachabilityItem'];
export type ReachabilityStatus = components['schemas']['ReachabilityStatus'];
export type ReachabilityCheckRequest = components['schemas']['ReachabilityCheckRequest'];
export type NodeAccessView = components['schemas']['NodeAccessView'];
export type NodeAccessPath = components['schemas']['NodeAccessPath'];
export type NodeAccessCandidate = components['schemas']['NodeAccessCandidate'];
export type NodeAccessSummary = components['schemas']['NodeAccessSummary'];

/** PATCH requires the opaque revision quoted per the API contract. */
export function quoteRevision(revision: string): string {
  return revision.startsWith('"') && revision.endsWith('"') ? revision : `"${revision}"`;
}

function idempotencyKey(): string {
  const cryptoObj = globalThis.crypto;
  if (cryptoObj && typeof cryptoObj.randomUUID === 'function') {
    return cryptoObj.randomUUID();
  }
  return `fe-${Date.now()}-${Math.random().toString(36).slice(2)}`;
}

export async function fetchSnapshot(): Promise<CatalogSnapshot> {
  const result = await apiClient.raw.GET('/api/v1/snapshot');
  return apiClient.unwrap(result);
}

const PAGE_LIMIT = 200;
const MAX_PAGES = 50;

async function fetchAllPages<T>(
  fetchPage: (
    cursor: string | undefined,
  ) => Promise<{ items: T[]; next_cursor: string | null }>,
): Promise<T[]> {
  const items: T[] = [];
  let cursor: string | undefined;
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const data = await fetchPage(cursor);
    items.push(...data.items);
    if (!data.next_cursor || data.next_cursor === cursor) return items;
    cursor = data.next_cursor;
  }
  return items;
}

function pageQuery(cursor: string | undefined): { limit: number; cursor?: string } {
  return { limit: PAGE_LIMIT, ...(cursor ? { cursor } : {}) };
}

/** Node list with quality fields (tier/score/reason) and health/profile. */
export async function fetchNodes(): Promise<Node[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/nodes', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchNode(key: string): Promise<Node> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}', {
    params: { path: { key } },
  });
  return apiClient.unwrap(result);
}

/** Node chains whose landing node is the given key. */
export async function fetchLandingChains(nodeKey: string): Promise<Chain[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/chains', {
      params: {
        query: {
          ...pageQuery(cursor),
          mode: 'node',
          landing_node_key: nodeKey,
          // Managed chains drive the automatic path optimization above; the
          // explicit-chain section only lists user-created chains.
          include_managed: false,
        },
      },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchChainCandidates(chainId: number): Promise<ChainCandidate[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/chains/{id}/candidates', {
      params: { path: { id: chainId }, query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchNodeStatus(): Promise<NodeStatusView> {
  const result = await apiClient.raw.GET('/api/v1/node-status');
  return apiClient.unwrap(result);
}

export async function fetchNodeProfile(key: string): Promise<NodeProfile> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}/profile', {
    params: { path: { key } },
  });
  return apiClient.unwrap(result);
}

export async function updateNode(
  key: string,
  patch: NodePatch,
  revision: string,
): Promise<Node> {
  const result = await apiClient.raw.PATCH('/api/v1/nodes/{key}', {
    params: {
      path: { key },
      header: { 'If-Match': quoteRevision(revision) },
    },
    body: patch,
  });
  return apiClient.unwrap(result);
}

export async function bulkUpdateNodes(
  keys: string[],
  patch: NodePatch,
): Promise<NodeBulkResult> {
  const result = await apiClient.raw.POST('/api/v1/nodes/bulk', {
    body: { keys, patch } satisfies NodeBulkRequest,
  });
  return apiClient.unwrap(result);
}

export async function probeNode(key: string): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/nodes/{key}/probe', {
    params: {
      path: { key },
      header: { 'Idempotency-Key': idempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

/** Latest AI-entry reachability result; 404 means the node was never checked. */
export async function fetchNodeReachability(key: string): Promise<NodeReachability> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}/reachability', {
    params: { path: { key } },
  });
  return apiClient.unwrap(result);
}

/**
 * Automatic path optimization view of one landing node: the path a new
 * connection uses right now, the direct baseline, and every candidate with its
 * measurement. The current path is chosen by the server; the UI never derives
 * it from the candidate latencies.
 */
export async function fetchNodeAccess(key: string, signal?: AbortSignal): Promise<NodeAccessView> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}/access', {
    params: { path: { key } },
    signal,
  });
  return apiClient.unwrap(result);
}

/**
 * Explicit "measure the path now" action (202 + pollable operation). The
 * operation result carries `{node_key, created, managed, probed,
 * waiting_reason, view}`; the UI polls the shared operation detail and then
 * re-reads the access view. Never changes account, port or chain config.
 */
export async function measureNodeAccess(key: string): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/nodes/{key}/access/measure', {
    params: {
      path: { key },
      header: { 'Idempotency-Key': idempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

/**
 * Start an on-demand reachability check (202 + pollable operation).
 * `force` bypasses the 600s result cache; the per-node start cooldown still
 * applies, so a forced check may return the previous result.
 */
export async function checkNodeReachability(
  key: string,
  force = false,
): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/nodes/{key}/reachability-check', {
    params: {
      path: { key },
      header: { 'Idempotency-Key': idempotencyKey() },
    },
    body: { force } satisfies ReachabilityCheckRequest,
  });
  return apiClient.unwrap(result);
}

export async function probeNodes(keys?: string[]): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/nodes/probe', {
    params: {
      header: { 'Idempotency-Key': idempotencyKey() },
    },
    body: keys && keys.length > 0 ? { keys } : {},
  });
  return apiClient.unwrap(result);
}

export async function probeChain(chainId: number): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/chains/{id}/probe', {
    params: {
      path: { id: chainId },
      header: { 'Idempotency-Key': idempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

export async function refreshChainCandidates(chainId: number): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/chains/{id}/candidates/refresh', {
    params: {
      path: { id: chainId },
      header: { 'Idempotency-Key': idempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

export function describeApiError(error: unknown): string {
  if (isApiError(error)) {
    if (error.status === 401) return '登录已失效，请重新登录。';
    return error.detail ?? error.title ?? `请求失败（HTTP ${error.status}）`;
  }
  if (error instanceof Error) return error.message;
  return '未知错误';
}

export function isUnauthorizedError(error: unknown): boolean {
  return isApiError(error) && error.status === 401;
}

export function isPreconditionFailedError(error: unknown): boolean {
  return isApiError(error) && error.status === 412;
}

/** Missing reachability row: "never checked", not a failure. */
export function isNotFoundError(error: unknown): boolean {
  return isApiError(error) && error.status === 404;
}

/** Service capability missing (no runtime outbound / local probe support). */
export function isServiceUnavailableError(error: unknown): boolean {
  return isApiError(error) && error.status === 503;
}
