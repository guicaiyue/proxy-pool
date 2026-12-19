import { createApiClient } from '@proxy-pool/api-client';
import { authStore } from '../auth/auth-store';
import { API_BASE_URL } from './base-url';

/**
 * Singleton API client for the console. Features should import this (never
 * construct their own client) so the bearer middleware and 401 handling are
 * consistent everywhere.
 */
export const apiClient = createApiClient({
  baseUrl: API_BASE_URL,
  getToken: () => authStore.getToken(),
  onUnauthorized: () => authStore.handleUnauthorized(),
  // Resolve fetch lazily so test/MSW interception installed after module
  // evaluation (beforeAll -> server.listen) is still observed by every request.
  fetch: (request) => globalThis.fetch(request),
});

export { API_BASE_URL } from './base-url';
