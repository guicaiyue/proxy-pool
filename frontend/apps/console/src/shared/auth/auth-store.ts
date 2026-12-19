/**
 * Bearer-token session store.
 *
 * Contract:
 * - the admin token lives in memory + sessionStorage ONLY
 * - never localStorage, never a cookie, never a URL query/header-in-URL
 * - 401 clears the token and invokes the registered unauthorized handler
 */

export const AUTH_STORAGE_KEY = 'proxy-pool.auth.token';

type Listener = () => void;

function getSessionStorage(): Storage | null {
  try {
    if (typeof sessionStorage === 'undefined') return null;
    return sessionStorage;
  } catch {
    return null;
  }
}

export class AuthStore {
  private token: string | null = null;
  private listeners = new Set<Listener>();
  private unauthorizedHandler: (() => void) | null = null;

  constructor() {
    this.token = this.readPersistedToken();
  }

  /** Stable snapshot getter suitable for useSyncExternalStore. */
  getToken = (): string | null => this.token;

  getSnapshot = (): string | null => this.token;

  subscribe = (listener: Listener): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  setToken(token: string): void {
    const normalized = token.trim();
    if (!normalized) {
      this.clearToken();
      return;
    }
    if (normalized === this.token) return;
    this.token = normalized;
    this.persistToken(normalized);
    this.emit();
  }

  clearToken(): void {
    const hadToken = this.token !== null;
    this.token = null;
    this.removePersistedToken();
    if (hadToken) {
      this.emit();
    }
  }

  /**
   * Register the app-level reaction to a 401 (stop streams, navigate to /login).
   * Returns an unsubscribe function.
   */
  setUnauthorizedHandler(handler: (() => void) | null): () => void {
    this.unauthorizedHandler = handler;
    return () => {
      if (this.unauthorizedHandler === handler) {
        this.unauthorizedHandler = null;
      }
    };
  }

  /** Called by the API client / SSE connection on 401. */
  handleUnauthorized(): void {
    this.clearToken();
    this.unauthorizedHandler?.();
  }

  /** Test helper: forget in-memory listeners/handlers and persisted token. */
  reset(): void {
    this.token = null;
    this.listeners.clear();
    this.unauthorizedHandler = null;
    this.removePersistedToken();
  }

  private emit(): void {
    for (const listener of [...this.listeners]) {
      try {
        listener();
      } catch {
        // A subscriber bug must not break auth state transitions.
      }
    }
  }

  private readPersistedToken(): string | null {
    const storage = getSessionStorage();
    if (!storage) return null;
    try {
      const value = storage.getItem(AUTH_STORAGE_KEY);
      return value && value.length > 0 ? value : null;
    } catch {
      return null;
    }
  }

  private persistToken(token: string): void {
    try {
      getSessionStorage()?.setItem(AUTH_STORAGE_KEY, token);
    } catch {
      // Storage may be unavailable (private mode / quota); memory still works.
    }
  }

  private removePersistedToken(): void {
    try {
      getSessionStorage()?.removeItem(AUTH_STORAGE_KEY);
    } catch {
      // ignore
    }
  }
}

export const authStore = new AuthStore();
