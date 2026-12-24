import { queryOptions } from '@tanstack/react-query';
import { isApiError } from '@proxy-pool/api-client';
import type { components } from '@proxy-pool/api-client/schema';
import { apiClient } from '../../shared/api/client';

type Schemas = components['schemas'];

export type Settings = Schemas['Settings'];
export type SettingsPatch = Schemas['SettingsPatch'];

export function isPreconditionFailed(error: unknown): boolean {
  return isApiError(error) && error.status === 412;
}

export function describeError(error: unknown): string {
  if (isApiError(error)) {
    const base = error.detail || error.title || `HTTP ${error.status}`;
    // 400 validation problems carry per-field messages in `errors`; surface them
    // when `detail` alone does not already spell them out (e.g. "validation failed").
    const fieldErrors = (error.errors ?? [])
      .map((item) => (item.path ? `${item.path}：${item.message}` : item.message))
      .filter((text) => text !== '' && !base.includes(text));
    return fieldErrors.length > 0 ? `${base}（${fieldErrors.join('；')}）` : base;
  }
  if (error instanceof Error) return error.message;
  return '未知错误';
}

function quoteRevision(revision: string): string {
  const trimmed = revision.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"')) return trimmed;
  return `"${trimmed}"`;
}

export async function getSettings(): Promise<Settings> {
  const result = await apiClient.raw.GET('/api/v1/settings');
  return apiClient.unwrap(result);
}

export async function patchSettings(revision: string, patch: SettingsPatch): Promise<Settings> {
  const result = await apiClient.raw.PATCH('/api/v1/settings', {
    params: { header: { 'If-Match': quoteRevision(revision) } },
    body: patch,
  });
  return apiClient.unwrap(result);
}

export const settingsQueryKey = ['settings'] as const;

export function settingsQueryOptions() {
  return queryOptions<Settings>({
    queryKey: settingsQueryKey,
    queryFn: getSettings,
  });
}
