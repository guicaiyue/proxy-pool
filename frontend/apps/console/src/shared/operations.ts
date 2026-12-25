import { queryOptions } from '@tanstack/react-query';
import type { components } from '@proxy-pool/api-client';
import { apiClient } from './api/client';

type Operation = components['schemas']['Operation'];
type OperationState = components['schemas']['OperationState'];

/** Poll cadence while a task is queued/running. */
const OPERATION_POLL_MS = 1_000;

/**
 * Detail cache key for ONE operation. Every feature that tracks an operation
 * reads and invalidates this exact key, so two components watching the same
 * id share a single request and a single cache entry.
 */
export function operationQueryKey(id: string) {
  return ['operations', 'detail', id] as const;
}

/**
 * Whether the task has stopped running. `succeeded`, `failed` and `canceled`
 * are the only terminal contract states; queued/running keep polling.
 * Accepts raw event payload strings as well as the generated OperationState.
 */
export function isTerminalOperationState(state: string | null | undefined): boolean {
  return state === 'succeeded' || state === 'failed' || state === 'canceled';
}

/** GET /api/v1/operations/{id}. Kept module-private: features only need the query. */
async function fetchOperation(id: string): Promise<Operation> {
  const result = await apiClient.raw.GET('/api/v1/operations/{id}', {
    params: { path: { id } },
  });
  return apiClient.unwrap(result);
}

/**
 * Shared operation-detail query rule: disabled without an id, poll every
 * second while the task is queued/running, stop once it reaches a terminal
 * state. What to refresh after completion stays in each page.
 */
export function operationQueryOptions(id: string | null | undefined) {
  const operationId = id ?? '';
  return queryOptions<Operation>({
    queryKey: operationQueryKey(operationId),
    queryFn: () => fetchOperation(operationId),
    enabled: operationId !== '',
    staleTime: 0,
    refetchInterval: (query) => {
      const state: OperationState | undefined = query.state.data?.state;
      return isTerminalOperationState(state) ? false : OPERATION_POLL_MS;
    },
  });
}
