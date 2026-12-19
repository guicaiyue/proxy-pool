import { queryOptions } from '@tanstack/react-query';
import { apiClient } from '../../shared/api/client';
import type { Diagnostics, EngineStatus, Operation, StatusResponse } from './model';

/** Diagnostics/status/engine refresh cadence; SSE events invalidate sooner. */
export const DIAGNOSTICS_POLL_MS = 10_000;
export const OPERATION_POLL_MS = 1000;

export const diagnosticsKeys = {
  all: ['diagnostics'] as const,
  diagnostics: ['diagnostics', 'data'] as const,
  status: ['diagnostics', 'status'] as const,
  engine: ['diagnostics', 'engine'] as const,
  operation: (id: string | null) => ['diagnostics', 'operation', id ?? 'none'] as const,
};

export async function fetchDiagnostics(): Promise<Diagnostics> {
  const result = await apiClient.raw.GET('/api/v1/diagnostics');
  return apiClient.unwrap(result);
}

export async function fetchStatus(): Promise<StatusResponse> {
  const result = await apiClient.raw.GET('/api/v1/status');
  return apiClient.unwrap(result);
}

export async function fetchEngine(): Promise<EngineStatus> {
  const result = await apiClient.raw.GET('/api/v1/engine');
  return apiClient.unwrap(result);
}

export async function fetchOperation(id: string): Promise<Operation> {
  const result = await apiClient.raw.GET('/api/v1/operations/{id}', {
    params: { path: { id } },
  });
  return apiClient.unwrap(result);
}

function newIdempotencyKey(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') {
    return cryptoApi.randomUUID();
  }
  return `reconcile-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

/** POST /api/v1/engine/reconcile -> 202 Operation. */
export async function requestReconcile(): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/engine/reconcile', {
    headers: { 'Idempotency-Key': newIdempotencyKey() },
  });
  return apiClient.unwrap(result);
}

const pollOptions = {
  refetchInterval: DIAGNOSTICS_POLL_MS,
  refetchIntervalInBackground: false,
  staleTime: 2000,
} as const;

export const diagnosticsQueryOptions = queryOptions<Diagnostics>({
  queryKey: diagnosticsKeys.diagnostics,
  queryFn: fetchDiagnostics,
  ...pollOptions,
});

export const statusQueryOptions = queryOptions<StatusResponse>({
  queryKey: diagnosticsKeys.status,
  queryFn: fetchStatus,
  ...pollOptions,
});

export const engineQueryOptions = queryOptions<EngineStatus>({
  queryKey: diagnosticsKeys.engine,
  queryFn: fetchEngine,
  ...pollOptions,
});

export function operationQueryOptions(id: string | null) {
  return queryOptions<Operation>({
    queryKey: diagnosticsKeys.operation(id),
    queryFn: () => fetchOperation(id ?? ''),
    enabled: id !== null,
    staleTime: 0,
    refetchInterval: (query) => {
      if (!id) return false;
      const state = query.state.data?.state;
      if (state === 'queued' || state === 'running' || state === undefined) {
        return OPERATION_POLL_MS;
      }
      return false;
    },
    refetchIntervalInBackground: false,
  });
}
