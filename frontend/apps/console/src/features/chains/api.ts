import { queryOptions } from '@tanstack/react-query';
import { isApiError, type components } from '@proxy-pool/api-client';
import { apiClient } from '../../shared/api/client';

type Schemas = components['schemas'];

export type Chain = Schemas['Chain'];
export type ChainCreate = Schemas['ChainCreate'];
export type ChainPatch = Schemas['ChainPatch'];
export type ChainMode = 'fixed' | 'auto' | 'node';
export type ChainFilter = Schemas['Filter'];
export type ChainCandidate = Schemas['ChainCandidate'];
export type ChainCandidateHealth = Schemas['ChainCandidateHealth'];
export type ChainCandidateList = Schemas['ChainCandidateList'];
export type ChainNode = Schemas['Node'];
export type Operation = Schemas['Operation'];
export type OperationState = Schemas['OperationState'];

/** One point of a candidate's recent probe trend (`ChainCandidateHealth.recent_samples`). */
export type ChainCandidateSample = Schemas['ChainCandidateSample'];

/** Read optional `recent_samples` without fabricating data when absent/invalid. */
export function candidateRecentSamples(health: ChainCandidateHealth): ChainCandidateSample[] {
  const raw: unknown = health.recent_samples;
  if (!Array.isArray(raw)) return [];
  const samples: ChainCandidateSample[] = [];
  for (const item of raw) {
    if (typeof item !== 'object' || item === null) continue;
    const record = item as Record<string, unknown>;
    if (
      typeof record.at === 'string' &&
      typeof record.latency_ms === 'number' &&
      Number.isFinite(record.latency_ms) &&
      typeof record.ok === 'boolean'
    ) {
      samples.push({
        at: record.at,
        latency_ms: record.latency_ms,
        ok: record.ok,
      });
    }
  }
  return samples;
}

export const CHAIN_QUERY_KEYS = {
  all: ['chains'] as const,
  list: ['chains', 'list'] as const,
  nodes: ['chains', 'nodes'] as const,
  candidates: (chainId: number) => ['chains', 'candidates', chainId] as const,
  node: (key: string) => ['chains', 'node', key] as const,
  operation: (operationId: string) => ['chains', 'operation', operationId] as const,
};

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
    if (!data.next_cursor || data.next_cursor === cursor) {
      return items;
    }
    cursor = data.next_cursor;
  }
  return items;
}

function pageQuery(cursor: string | undefined): { limit: number; cursor?: string } {
  return { limit: PAGE_LIMIT, ...(cursor ? { cursor } : {}) };
}

export async function fetchChains(): Promise<Chain[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/chains', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

/** Fetch the node catalog with health/profile/quality (GET /nodes). */
export async function fetchChainNodes(): Promise<ChainNode[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/nodes', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchChainNode(key: string): Promise<ChainNode> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}', {
    params: { path: { key } },
  });
  return apiClient.unwrap(result);
}

export async function fetchChainCandidates(chainId: number): Promise<ChainCandidate[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/chains/{id}/candidates', {
      params: { path: { id: chainId }, query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchOperation(operationId: string): Promise<Operation> {
  const result = await apiClient.raw.GET('/api/v1/operations/{id}', {
    params: { path: { id: operationId } },
  });
  return apiClient.unwrap(result);
}

export const chainsQueryOptions = queryOptions({
  queryKey: CHAIN_QUERY_KEYS.list,
  queryFn: fetchChains,
  staleTime: 10_000,
});

export const chainNodesQueryOptions = queryOptions({
  queryKey: CHAIN_QUERY_KEYS.nodes,
  queryFn: fetchChainNodes,
  staleTime: 15_000,
});

export function chainNodeQueryOptions(key: string) {
  return queryOptions({
    queryKey: CHAIN_QUERY_KEYS.node(key),
    queryFn: () => fetchChainNode(key),
    staleTime: 15_000,
    enabled: key !== '',
  });
}

export function chainCandidatesQueryOptions(chainId: number) {
  return queryOptions({
    queryKey: CHAIN_QUERY_KEYS.candidates(chainId),
    queryFn: () => fetchChainCandidates(chainId),
    staleTime: 5_000,
  });
}

const TERMINAL_OPERATION_STATES: ReadonlySet<OperationState> = new Set([
  'succeeded',
  'failed',
  'canceled',
]);

export function operationQueryOptions(operationId: string) {
  return queryOptions({
    queryKey: CHAIN_QUERY_KEYS.operation(operationId),
    queryFn: () => fetchOperation(operationId),
    refetchInterval: (query) => {
      const state = query.state.data?.state;
      return state && TERMINAL_OPERATION_STATES.has(state) ? false : 1000;
    },
    staleTime: 0,
  });
}

/** Quote an opaque revision as required by If-Match. */
function ifMatchValue(revision: string): string {
  const trimmed = revision.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"')) return trimmed;
  return `"${trimmed}"`;
}

function createIdempotencyKey(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') {
    return cryptoApi.randomUUID();
  }
  return `chain-probe-${Date.now()}-${Math.random().toString(36).slice(2)}`;
}

export async function createChain(body: ChainCreate): Promise<Chain> {
  const result = await apiClient.raw.POST('/api/v1/chains', { body });
  return apiClient.unwrap(result);
}

export async function patchChain(
  id: number,
  revision: string,
  body: ChainPatch,
): Promise<Chain> {
  const result = await apiClient.raw.PATCH('/api/v1/chains/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
    body,
  });
  return apiClient.unwrap(result);
}

export async function deleteChain(id: number, revision: string): Promise<void> {
  const result = await apiClient.raw.DELETE('/api/v1/chains/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
  });
  apiClient.unwrap(result);
}

export interface ChainProbeStart {
  operation: Operation;
  location: string | null;
}

export async function probeChain(chainId: number): Promise<ChainProbeStart> {
  const result = await apiClient.raw.POST('/api/v1/chains/{id}/probe', {
    params: {
      path: { id: chainId },
      header: { 'Idempotency-Key': createIdempotencyKey() },
    },
  });
  return {
    operation: apiClient.unwrap(result),
    location: result.response.headers.get('Location'),
  };
}

/** Regenerate candidates without probing them (POST .../candidates/refresh). */
export async function refreshChainCandidates(chainId: number): Promise<ChainProbeStart> {
  const result = await apiClient.raw.POST('/api/v1/chains/{id}/candidates/refresh', {
    params: {
      path: { id: chainId },
      header: { 'Idempotency-Key': createIdempotencyKey() },
    },
  });
  return {
    operation: apiClient.unwrap(result),
    location: result.response.headers.get('Location'),
  };
}

export function isNodeChain(chain: Pick<Chain, 'mode'>): boolean {
  return (chain.mode ?? 'fixed') === 'node';
}

export function isPreconditionFailed(error: unknown): boolean {
  return isApiError(error) && (error.status === 412 || error.code === 'precondition_failed');
}

export function conflictRevision(error: unknown): string | undefined {
  if (!isApiError(error)) return undefined;
  const revision = error.problem?.['revision'];
  return typeof revision === 'string' ? revision : undefined;
}

export function describeError(error: unknown): string {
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

export function preconditionMessage(subject: string, error: unknown): string {
  const revision = conflictRevision(error);
  const current = revision ? `，当前 revision：${revision}` : '';
  return `${subject}已被其他操作修改（412 条件请求失败${current}），已刷新最新数据，请重新打开后重试。`;
}
