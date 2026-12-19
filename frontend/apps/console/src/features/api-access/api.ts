import { queryOptions } from '@tanstack/react-query';
import { isApiError } from '@proxy-pool/api-client';
import type { components } from '@proxy-pool/api-client/schema';
import { apiClient } from '../../shared/api/client';

type Schemas = components['schemas'];

export type Session = Schemas['Session'];
export type StatusResponse = Schemas['StatusResponse'];
export type EngineStatus = Schemas['EngineStatus'];

export function describeError(error: unknown): string {
  if (isApiError(error)) {
    return error.detail || error.title || `HTTP ${error.status}`;
  }
  if (error instanceof Error) return error.message;
  return '未知错误';
}

export async function fetchApiSession(): Promise<Session> {
  const result = await apiClient.raw.GET('/api/v1/auth/session');
  return apiClient.unwrap(result);
}

export async function fetchServiceStatus(): Promise<StatusResponse> {
  const result = await apiClient.raw.GET('/api/v1/status');
  return apiClient.unwrap(result);
}

export async function fetchEngineStatus(): Promise<EngineStatus> {
  const result = await apiClient.raw.GET('/api/v1/engine');
  return apiClient.unwrap(result);
}

export const apiAccessKeys = {
  session: ['api-access', 'session'] as const,
  status: ['api-access', 'status'] as const,
  engine: ['api-access', 'engine'] as const,
};

export function apiSessionQueryOptions() {
  return queryOptions<Session>({
    queryKey: apiAccessKeys.session,
    queryFn: fetchApiSession,
  });
}

export function serviceStatusQueryOptions() {
  return queryOptions<StatusResponse>({
    queryKey: apiAccessKeys.status,
    queryFn: fetchServiceStatus,
  });
}

export function engineStatusQueryOptions() {
  return queryOptions<EngineStatus>({
    queryKey: apiAccessKeys.engine,
    queryFn: fetchEngineStatus,
  });
}
