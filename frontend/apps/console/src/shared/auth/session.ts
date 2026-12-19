import { createApiClient, unwrapResult } from '@proxy-pool/api-client';
import { API_BASE_URL } from '../api/client';
import { authStore } from './auth-store';

export interface AuthSession {
  authenticated: boolean;
  kind?: string;
}

/** GET /api/v1/auth/session using the active session token. */
export async function fetchAuthSession(): Promise<AuthSession> {
  const token = authStore.getToken();
  if (!token) {
    throw new Error('no auth token');
  }
  // Use the isolated probe client (no onUnauthorized side effects): the auth
  // route guard owns clearing the token and redirecting to /login.
  return verifyToken(token);
}

/**
 * Validate a pasted token without mutating the store or sending it anywhere
 * but the Authorization header of this single request.
 */
export async function verifyToken(token: string): Promise<AuthSession> {
  const probe = createApiClient({
    baseUrl: API_BASE_URL,
    getToken: () => token,
  });
  const result = await probe.raw.GET('/api/v1/auth/session');
  const session = unwrapResult(result) as unknown as AuthSession;
  if (!session.authenticated) {
    throw new Error('token rejected by GET /api/v1/auth/session');
  }
  return session;
}
