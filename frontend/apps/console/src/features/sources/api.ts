import { queryOptions } from '@tanstack/react-query';
import { isApiError } from '@proxy-pool/api-client';
import type { components } from '@proxy-pool/api-client/schema';
import { apiClient } from '../../shared/api/client';

type Schemas = components['schemas'];

export type Source = Schemas['Source'];
export type SourceCreate = Schemas['SourceCreate'];
export type SourcePatch = Schemas['SourcePatch'];
export type SourceList = Schemas['SourceList'];
export type SourceRun = Schemas['SourceRun'];
export type SourceRunList = Schemas['SourceRunList'];
export type SourceRunState = Schemas['SourceRunState'];
export type SourceKind = Schemas['SourceKind'];
export type SourceOptions = Schemas['SourceOptions'];
export type Operation = Schemas['Operation'];
export type OperationState = Schemas['OperationState'];

export interface ListParams {
  limit?: number;
  cursor?: string;
}

export function isPreconditionFailed(error: unknown): boolean {
  return isApiError(error) && error.status === 412;
}

export function describeError(error: unknown): string {
  if (isApiError(error)) {
    return error.detail || error.title || `HTTP ${error.status}`;
  }
  if (error instanceof Error) return error.message;
  return '未知错误';
}

/** Quote an opaque revision for `If-Match: "<revision>"`. */
function quoteRevision(revision: string): string {
  const trimmed = revision.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"')) return trimmed;
  return `"${trimmed}"`;
}

function newIdempotencyKey(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') {
    return cryptoApi.randomUUID();
  }
  return `op-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function toQuery(params?: ListParams): { limit?: number; cursor?: string } | undefined {
  if (!params) return undefined;
  const query: { limit?: number; cursor?: string } = {};
  if (params.limit !== undefined) query.limit = params.limit;
  if (params.cursor !== undefined) query.cursor = params.cursor;
  return query;
}

export async function listSources(params?: ListParams): Promise<SourceList> {
  const query = toQuery(params);
  const result = await apiClient.raw.GET(
    '/api/v1/sources',
    query ? { params: { query } } : undefined,
  );
  return apiClient.unwrap(result);
}

export async function getSource(id: number): Promise<Source> {
  const result = await apiClient.raw.GET('/api/v1/sources/{id}', {
    params: { path: { id } },
  });
  return apiClient.unwrap(result);
}

export async function createSource(body: SourceCreate): Promise<Source> {
  const result = await apiClient.raw.POST('/api/v1/sources', { body });
  return apiClient.unwrap(result);
}

export async function patchSource(args: {
  id: number;
  revision: string;
  patch: SourcePatch;
}): Promise<Source> {
  const result = await apiClient.raw.PATCH('/api/v1/sources/{id}', {
    params: {
      path: { id: args.id },
      header: { 'If-Match': quoteRevision(args.revision) },
    },
    body: args.patch,
  });
  return apiClient.unwrap(result);
}

export async function deleteSource(args: { id: number; revision: string }): Promise<void> {
  const result = await apiClient.raw.DELETE('/api/v1/sources/{id}', {
    params: {
      path: { id: args.id },
      header: { 'If-Match': quoteRevision(args.revision) },
    },
  });
  apiClient.unwrap(result);
}

export async function refreshSource(id: number): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/sources/{id}/refresh', {
    params: {
      path: { id },
      header: { 'Idempotency-Key': newIdempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

export async function listSourceRuns(id: number, params?: ListParams): Promise<SourceRunList> {
  const query = toQuery(params);
  const result = await apiClient.raw.GET('/api/v1/sources/{id}/runs', {
    params: {
      path: { id },
      ...(query ? { query } : {}),
    },
  });
  return apiClient.unwrap(result);
}

export async function getSourceRun(id: number, runId: number): Promise<SourceRun> {
  const result = await apiClient.raw.GET('/api/v1/sources/{id}/runs/{runId}', {
    params: { path: { id, runId } },
  });
  return apiClient.unwrap(result);
}

export async function approveSourceRun(sourceId: number, runId: number): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/sources/{id}/runs/{runId}/approve', {
    params: {
      path: { id: sourceId, runId },
      header: { 'Idempotency-Key': newIdempotencyKey() },
    },
  });
  return apiClient.unwrap(result);
}

export async function getOperation(id: string): Promise<Operation> {
  const result = await apiClient.raw.GET('/api/v1/operations/{id}', {
    params: { path: { id } },
  });
  return apiClient.unwrap(result);
}

export const sourceKeys = {
  all: ['sources'] as const,
  lists: () => [...sourceKeys.all, 'list'] as const,
  list: (params?: ListParams) =>
    [...sourceKeys.lists(), params?.limit ?? null, params?.cursor ?? null] as const,
  details: () => [...sourceKeys.all, 'detail'] as const,
  detail: (id: number) => [...sourceKeys.details(), id] as const,
  runs: (id: number, params?: ListParams) =>
    [...sourceKeys.detail(id), 'runs', params?.limit ?? null, params?.cursor ?? null] as const,
  run: (id: number, runId: number) => [...sourceKeys.detail(id), 'run', runId] as const,
};

export const operationQueryKey = (id: string) => ['operations', 'detail', id] as const;

export function sourcesQueryOptions(params?: ListParams) {
  return queryOptions<SourceList>({
    queryKey: sourceKeys.list(params),
    queryFn: () => listSources(params),
  });
}

export function sourceQueryOptions(id: number) {
  return queryOptions<Source>({
    queryKey: sourceKeys.detail(id),
    queryFn: () => getSource(id),
  });
}

export function sourceRunsQueryOptions(id: number, params?: ListParams) {
  return queryOptions<SourceRunList>({
    queryKey: sourceKeys.runs(id, params),
    queryFn: () => listSourceRuns(id, params),
  });
}

export function sourceRunQueryOptions(id: number, runId: number) {
  return queryOptions<SourceRun>({
    queryKey: sourceKeys.run(id, runId),
    queryFn: () => getSourceRun(id, runId),
  });
}

export function operationQueryOptions(id: string) {
  return queryOptions<Operation>({
    queryKey: operationQueryKey(id),
    queryFn: () => getOperation(id),
    refetchInterval: (query) => {
      const state = query.state.data?.state;
      if (state === 'succeeded' || state === 'failed' || state === 'canceled') return false;
      return 1000;
    },
  });
}
