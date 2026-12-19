import { queryOptions } from '@tanstack/react-query';
import { ApiError, toProblem, unwrapResult } from '@proxy-pool/api-client';
import { apiClient } from '../../shared/api/client';
import type {
  CatalogSnapshot,
  Diagnostics,
  NodeStatusView,
  Operation,
  ReadinessView,
  StatusResponse,
} from './model';

/** Overview polls every 4s while the page is visible; SSE events invalidate sooner. */
export const OVERVIEW_POLL_MS = 4000;
export const OPERATION_POLL_MS = 1000;
/** Node profiles/coordinates refresh less often than the core status payloads. */
export const NODE_STATUS_POLL_MS = 15000;

export const overviewKeys = {
  all: ['overview'] as const,
  status: ['overview', 'status'] as const,
  readiness: ['overview', 'readiness'] as const,
  snapshot: ['overview', 'snapshot'] as const,
  diagnostics: ['overview', 'diagnostics'] as const,
  nodeStatus: ['overview', 'node-status'] as const,
  operations: ['overview', 'operation'] as const,
  operation: (id: string | null) => ['overview', 'operation', id ?? 'none'] as const,
};

async function fetchStatus(): Promise<StatusResponse> {
  const result = await apiClient.raw.GET('/api/v1/status');
  return unwrapResult(result);
}

async function fetchReadiness(): Promise<ReadinessView> {
  const result = await apiClient.raw.GET('/readyz');
  if (result.response.ok) {
    const data = unwrapResult(result);
    return { ready: data.ready, version: data.version, detail: null };
  }
  if (result.response.status === 503) {
    // 503 is the backend's explicit "not ready" answer, not a transport error.
    const problem = toProblem(result.error);
    return {
      ready: false,
      version: null,
      detail: problem?.detail ?? problem?.title ?? '服务未就绪',
    };
  }
  throw ApiError.fromResponse(result.response, result.error);
}

async function fetchSnapshot(): Promise<CatalogSnapshot> {
  const result = await apiClient.raw.GET('/api/v1/snapshot');
  return unwrapResult(result);
}

async function fetchDiagnostics(): Promise<Diagnostics> {
  const result = await apiClient.raw.GET('/api/v1/diagnostics');
  return unwrapResult(result);
}

async function fetchNodeStatus(): Promise<NodeStatusView> {
  const result = await apiClient.raw.GET('/api/v1/node-status');
  return unwrapResult(result);
}

export async function fetchOperation(id: string): Promise<Operation> {
  const result = await apiClient.raw.GET('/api/v1/operations/{id}', {
    params: { path: { id } },
  });
  return unwrapResult(result);
}

function newIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `reconcile-${Date.now()}-${Math.random().toString(36).slice(2)}`;
}

/** POST /api/v1/engine/reconcile -> 202 Operation. */
export async function requestReconcile(): Promise<Operation> {
  const result = await apiClient.raw.POST('/api/v1/engine/reconcile', {
    headers: { 'Idempotency-Key': newIdempotencyKey() },
  });
  return unwrapResult(result);
}

const pollOptions = {
  refetchInterval: OVERVIEW_POLL_MS,
  refetchIntervalInBackground: false,
  staleTime: 2000,
} as const;

export const statusQueryOptions = queryOptions<StatusResponse>({
  queryKey: overviewKeys.status,
  queryFn: fetchStatus,
  ...pollOptions,
});

export const readinessQueryOptions = queryOptions<ReadinessView>({
  queryKey: overviewKeys.readiness,
  queryFn: fetchReadiness,
  ...pollOptions,
});

export const snapshotQueryOptions = queryOptions<CatalogSnapshot>({
  queryKey: overviewKeys.snapshot,
  queryFn: fetchSnapshot,
  ...pollOptions,
});

export const diagnosticsQueryOptions = queryOptions<Diagnostics>({
  queryKey: overviewKeys.diagnostics,
  queryFn: fetchDiagnostics,
  ...pollOptions,
});

export const nodeStatusQueryOptions = queryOptions<NodeStatusView>({
  queryKey: overviewKeys.nodeStatus,
  queryFn: fetchNodeStatus,
  refetchInterval: NODE_STATUS_POLL_MS,
  refetchIntervalInBackground: false,
  staleTime: 10_000,
});

export function operationQueryOptions(id: string | null) {
  return queryOptions<Operation>({
    queryKey: overviewKeys.operation(id),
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
