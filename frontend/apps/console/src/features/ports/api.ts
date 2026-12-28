import { queryOptions } from '@tanstack/react-query';
import { isApiError, type components } from '@proxy-pool/api-client';
import { apiClient } from '../../shared/api/client';

export type Entry = components['schemas']['Entry'];
export type EntryCreate = components['schemas']['EntryCreate'];
export type EntryPatch = components['schemas']['EntryPatch'];
export type EntryMode = components['schemas']['EntryMode'];
export type EntryStrategy = components['schemas']['Strategy'];
export type EntryFilter = components['schemas']['EntryFilter'];
export type EntryFailover = components['schemas']['EntryFailover'];
export type FailoverRank = components['schemas']['FailoverRank'];
export type RequiredService = NonNullable<
  components['schemas']['EntryFilter']['required_services']
>[number];
export type EntryCategory = components['schemas']['EntryCategory'];
export type EntryCandidates = components['schemas']['EntryCandidates'];
export type EntryCandidate = components['schemas']['EntryCandidate'];
export type EntryCandidateService =
  components['schemas']['EntryCandidateService'];
export type EntryFailoverPreview =
  components['schemas']['EntryFailoverPreview'];
export type EntryFailoverPreviewAccount =
  components['schemas']['EntryFailoverPreviewAccount'];
export type EntryCategoryCreate = components['schemas']['EntryCategoryCreate'];
export type EntryCategoryPatch = components['schemas']['EntryCategoryPatch'];
export type ListenerState = components['schemas']['ListenerState'];

export type Account = components['schemas']['Account'];
export type AccountCreate = components['schemas']['AccountCreate'];
export type AccountPatch = components['schemas']['AccountPatch'];
export type AccountFailover = components['schemas']['AccountFailover'];
export type AccountFailoverSwitch =
  components['schemas']['AccountFailoverSwitch'];
export type AccountTarget = components['schemas']['AccountTarget'];
export type AccountSecret = components['schemas']['AccountSecret'];

export type Chain = components['schemas']['Chain'];
export type Zone = components['schemas']['Zone'];
export type NodeBase = components['schemas']['NodeBase'];
/** Full node record: health, exit profile and quality fields. */
export type NodeDetail = components['schemas']['Node'];
export type Operation = components['schemas']['Operation'];
export type OperationState = components['schemas']['OperationState'];
export type CatalogSnapshot = components['schemas']['CatalogSnapshot'];

export const PORT_QUERY_KEYS = {
  entries: ['ports', 'entries'] as const,
  categories: ['ports', 'entry-categories'] as const,
  candidatesRoot: ['ports', 'entry-candidates'] as const,
  candidates: (entryId: number) =>
    ['ports', 'entry-candidates', entryId] as const,
  chains: ['ports', 'chains'] as const,
  zones: ['ports', 'zones'] as const,
  snapshot: ['ports', 'snapshot'] as const,
  accountsRoot: ['ports', 'accounts'] as const,
  accounts: (entryId: number) => ['ports', 'accounts', entryId] as const,
  account: (entryId: number, accountId: number) =>
    ['ports', 'account', entryId, accountId] as const,
  node: (key: string) => ['ports', 'node', key] as const,
  nodeIndex: ['ports', 'node-index'] as const,
};

const PAGE_LIMIT = 200;
const MAX_PAGES = 50;

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted.', 'AbortError');
}

/**
 * Follow cursor pagination until exhausted. The API pages are stable, so
 * repeating cursor values stop the loop defensively. Every page uses the same
 * signal, and an aborted read stops before asking for the next page.
 */
async function fetchAllPages<T>(
  fetchPage: (
    cursor: string | undefined,
  ) => Promise<{ items: T[]; next_cursor: string | null }>,
  signal?: AbortSignal,
): Promise<T[]> {
  const items: T[] = [];
  let cursor: string | undefined;
  for (let page = 0; page < MAX_PAGES; page += 1) {
    if (signal?.aborted) throw abortReason(signal);
    const data = await fetchPage(cursor);
    if (signal?.aborted) throw abortReason(signal);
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

export async function fetchEntries(): Promise<Entry[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/entries', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchEntryCategories(): Promise<EntryCategory[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/entry-categories', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchEntryCandidates(
  entryId: number,
  signal?: AbortSignal,
): Promise<EntryCandidates> {
  const result = await apiClient.raw.GET('/api/v1/entries/{id}/candidates', {
    params: { path: { id: entryId } },
    signal,
  });
  return apiClient.unwrap(result);
}

export async function fetchChains(): Promise<Chain[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/chains', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export async function fetchAccount(
  entryId: number,
  accountId: number,
  signal?: AbortSignal,
): Promise<Account> {
  const result = await apiClient.raw.GET('/api/v1/entries/{id}/accounts/{accountId}', {
    params: { path: { id: entryId, accountId } },
    signal,
  });
  return apiClient.unwrap(result);
}

/**
 * The detail endpoint is allowed to answer with any stored revision. Editing
 * starts from the list row the user clicked, so a detail for another revision
 * is not a usable answer and must not initialize the form. Keeping it as a
 * failed read also leaves the last matching detail in cache, so a later
 * background refresh cannot replace a draft that already started from it.
 */
export class AccountDetailRevisionMismatchError extends Error {
  constructor(
    readonly expectedRevision: string,
    readonly actualRevision: string,
  ) {
    super('账号详情版本与列表不一致');
    this.name = 'AccountDetailRevisionMismatchError';
  }
}

export async function fetchAccounts(
  entryId: number,
  signal?: AbortSignal,
): Promise<Account[]> {
  return fetchAllPages(
    async (cursor) => {
      const result = await apiClient.raw.GET('/api/v1/entries/{id}/accounts', {
        params: { path: { id: entryId }, query: pageQuery(cursor) },
        signal,
      });
      return apiClient.unwrap(result);
    },
    signal,
  );
}

export async function fetchZones(): Promise<Zone[]> {
  const result = await apiClient.raw.GET('/api/v1/zones');
  return apiClient.unwrap(result).items;
}

export async function fetchSnapshot(): Promise<CatalogSnapshot> {
  const result = await apiClient.raw.GET('/api/v1/snapshot');
  return apiClient.unwrap(result);
}

export const entriesQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.entries,
  queryFn: fetchEntries,
  staleTime: 10_000,
});

export const categoriesQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.categories,
  queryFn: fetchEntryCategories,
  staleTime: 30_000,
});

export function candidatesQueryOptions(entryId: number) {
  return queryOptions({
    queryKey: PORT_QUERY_KEYS.candidates(entryId),
    queryFn: ({ signal }) => fetchEntryCandidates(entryId, signal),
    // The answer is computed per request; never serve a cached one.
    staleTime: 0,
    gcTime: 30_000,
  });
}

export const chainsQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.chains,
  queryFn: fetchChains,
  staleTime: 30_000,
});

export const zonesQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.zones,
  queryFn: fetchZones,
  staleTime: 60_000,
});

export const snapshotQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.snapshot,
  queryFn: fetchSnapshot,
  staleTime: 30_000,
});

export async function fetchNodeDetail(key: string): Promise<NodeDetail> {
  const result = await apiClient.raw.GET('/api/v1/nodes/{key}', {
    params: { path: { key } },
  });
  return apiClient.unwrap(result);
}

/**
 * All nodes with health and quality fields, used by the account target picker
 * so every option can show latency/quality without one request per node.
 */
export async function fetchNodeIndex(): Promise<NodeDetail[]> {
  return fetchAllPages(async (cursor) => {
    const result = await apiClient.raw.GET('/api/v1/nodes', {
      params: { query: pageQuery(cursor) },
    });
    return apiClient.unwrap(result);
  });
}

export const nodeIndexQueryOptions = queryOptions({
  queryKey: PORT_QUERY_KEYS.nodeIndex,
  queryFn: fetchNodeIndex,
  staleTime: 30_000,
});

/**
 * Per-node detail for account targets. A 404 is expected when a target node
 * was removed, so failed lookups are not retried; callers render a fallback.
 */
export function nodeDetailQueryOptions(key: string) {
  return queryOptions({
    queryKey: PORT_QUERY_KEYS.node(key),
    queryFn: () => fetchNodeDetail(key),
    staleTime: 10_000,
    retry: false,
  });
}

export function accountsQueryOptions(entryId: number) {
  return queryOptions({
    queryKey: PORT_QUERY_KEYS.accounts(entryId),
    queryFn: ({ signal }) => fetchAccounts(entryId, signal),
    staleTime: 5_000,
    // The failover view is a live server snapshot. Reopening the accounts
    // drawer must not serve a cached pre-switch answer for the rest of the
    // short stale window (for example after navigating away before an event
    // or before the first response arrived).
    refetchOnMount: 'always',
  });
}

export function accountQueryOptions(
  entryId: number,
  accountId: number,
  expectedRevision?: string,
) {
  return queryOptions({
    queryKey: PORT_QUERY_KEYS.account(entryId, accountId),
    queryFn: async ({ signal, client }) => {
      const account = await fetchAccount(entryId, accountId, signal);
      if (
        expectedRevision !== undefined &&
        account.revision !== expectedRevision
      ) {
        // The detail is fresher than the completed list row. Start exactly
        // one list refresh before surfacing the mismatch so the editor can
        // move to the new expected revision instead of retrying forever.
        if (
          client.isFetching({
            queryKey: PORT_QUERY_KEYS.accounts(entryId),
            exact: true,
          }) === 0
        ) {
          void client.refetchQueries({
            queryKey: PORT_QUERY_KEYS.accounts(entryId),
            exact: true,
          });
        }
        throw new AccountDetailRevisionMismatchError(
          expectedRevision,
          account.revision,
        );
      }
      return account;
    },
    staleTime: 0,
  });
}

/** Quote an opaque revision as required by If-Match. */
export function ifMatchValue(revision: string): string {
  return `"${revision}"`;
}

export async function createEntry(body: EntryCreate): Promise<Entry> {
  const result = await apiClient.raw.POST('/api/v1/entries', { body });
  return apiClient.unwrap(result);
}

export async function patchEntry(
  id: number,
  revision: string,
  body: EntryPatch,
): Promise<Entry> {
  const result = await apiClient.raw.PATCH('/api/v1/entries/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
    body,
  });
  return apiClient.unwrap(result);
}

export async function deleteEntry(id: number, revision: string): Promise<void> {
  const result = await apiClient.raw.DELETE('/api/v1/entries/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
  });
  apiClient.unwrap(result);
}

export async function createEntryCategory(
  body: EntryCategoryCreate,
): Promise<EntryCategory> {
  const result = await apiClient.raw.POST('/api/v1/entry-categories', { body });
  return apiClient.unwrap(result);
}

export async function patchEntryCategory(
  id: number,
  revision: string,
  body: EntryCategoryPatch,
): Promise<EntryCategory> {
  const result = await apiClient.raw.PATCH('/api/v1/entry-categories/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
    body,
  });
  return apiClient.unwrap(result);
}

export async function deleteEntryCategory(
  id: number,
  revision: string,
): Promise<void> {
  const result = await apiClient.raw.DELETE('/api/v1/entry-categories/{id}', {
    params: { path: { id }, header: { 'If-Match': ifMatchValue(revision) } },
  });
  apiClient.unwrap(result);
}

export async function createAccount(
  entryId: number,
  body: AccountCreate,
): Promise<Account> {
  const result = await apiClient.raw.POST('/api/v1/entries/{id}/accounts', {
    params: { path: { id: entryId } },
    body,
  });
  return apiClient.unwrap(result);
}

export async function patchAccount(
  entryId: number,
  accountId: number,
  revision: string,
  body: AccountPatch,
): Promise<Account> {
  const result = await apiClient.raw.PATCH('/api/v1/entries/{id}/accounts/{accountId}', {
    params: {
      path: { id: entryId, accountId },
      header: { 'If-Match': ifMatchValue(revision) },
    },
    body,
  });
  return apiClient.unwrap(result);
}

export async function deleteAccount(
  entryId: number,
  accountId: number,
  revision: string,
): Promise<void> {
  const result = await apiClient.raw.DELETE('/api/v1/entries/{id}/accounts/{accountId}', {
    params: {
      path: { id: entryId, accountId },
      header: { 'If-Match': ifMatchValue(revision) },
    },
  });
  apiClient.unwrap(result);
}

export async function revealAccountPassword(
  entryId: number,
  accountId: number,
): Promise<AccountSecret> {
  const result = await apiClient.raw.POST(
    '/api/v1/entries/{id}/accounts/{accountId}/reveal',
    { params: { path: { id: entryId, accountId } } },
  );
  return apiClient.unwrap(result);
}

export async function rotateAccountPassword(
  entryId: number,
  accountId: number,
): Promise<AccountSecret> {
  const result = await apiClient.raw.POST(
    '/api/v1/entries/{id}/accounts/{accountId}/rotate-password',
    { params: { path: { id: entryId, accountId } } },
  );
  return apiClient.unwrap(result);
}

function createIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `probe-${Date.now()}-${Math.random().toString(36).slice(2)}`;
}

export interface ProbeStartResult {
  operation: Operation;
  location: string | null;
}

export async function probeEntry(entryId: number): Promise<ProbeStartResult> {
  const result = await apiClient.raw.POST('/api/v1/entries/{id}/probe', {
    params: {
      path: { id: entryId },
      header: { 'Idempotency-Key': createIdempotencyKey() },
    },
  });
  return {
    operation: apiClient.unwrap(result),
    location: result.response.headers.get('Location'),
  };
}

export function isPreconditionFailure(error: unknown): boolean {
  return isApiError(error) && (error.status === 412 || error.code === 'precondition_failed');
}

export function conflictRevision(error: unknown): string | undefined {
  if (!isApiError(error)) return undefined;
  const revision = error.problem?.['revision'];
  return typeof revision === 'string' ? revision : undefined;
}

export function apiErrorMessage(error: unknown): string {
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

/** Server-supplied explanation for a problem response, when present. */
export function apiErrorDetail(error: unknown): string | undefined {
  return isApiError(error) ? error.detail : undefined;
}

/**
 * 503 `quality_unavailable`: the entry gates its candidates on quality data and
 * no usable snapshot exists. The server refuses to relax the quality condition,
 * so callers must show an explicit error instead of an empty candidate list.
 */
export function isQualityUnavailable(error: unknown): boolean {
  return isApiError(error) && error.code === 'quality_unavailable';
}

export function preconditionMessage(subject: string, error: unknown): string {
  const revision = conflictRevision(error);
  const current = revision ? `，当前 revision：${revision}` : '';
  return `${subject}已被其他操作修改（412 条件请求失败${current}），已刷新最新数据，请重新打开后重试。`;
}
