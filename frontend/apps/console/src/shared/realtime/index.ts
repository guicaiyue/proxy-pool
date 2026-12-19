import { API_BASE_URL } from '../api/base-url';
import { authStore } from '../auth/auth-store';
import { StreamManager } from './stream-manager';

/**
 * Singleton realtime manager bound to the auth store. Start it from the
 * authenticated layout; stop it on logout / 401 (via authStore handler).
 */
export const streamManager = new StreamManager({
  baseUrl: API_BASE_URL,
  getToken: () => authStore.getToken(),
  onUnauthorized: () => authStore.handleUnauthorized(),
});

export { buildStreamUrl, CORE_CHANNELS, LOG_CHANNELS, StreamManager } from './stream-manager';
export { StreamConnection, DEFAULT_BACKOFF } from './stream-connection';
export type { BackoffOptions, ConnectionStatus, SleepFn, StreamConnectionOptions } from './stream-connection';
export { SseParser } from './sse-parser';
export type { SseEvent } from './sse-parser';
