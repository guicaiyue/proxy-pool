import { beforeEach, describe, expect, it, vi } from 'vitest';
import { AUTH_STORAGE_KEY, AuthStore, authStore } from './auth-store';

describe('AuthStore', () => {
  beforeEach(() => {
    authStore.reset();
    sessionStorage.clear();
    localStorage.clear();
  });

  it('keeps the token in memory + sessionStorage only (never localStorage)', () => {
    const listener = vi.fn();
    const unsubscribe = authStore.subscribe(listener);
    authStore.setToken('  abc123  ');

    expect(authStore.getToken()).toBe('abc123');
    expect(authStore.getSnapshot()).toBe('abc123');
    expect(sessionStorage.getItem(AUTH_STORAGE_KEY)).toBe('abc123');
    expect(localStorage.length).toBe(0);
    expect(listener).toHaveBeenCalledTimes(1);

    // Setting the same token is a no-op.
    authStore.setToken('abc123');
    expect(listener).toHaveBeenCalledTimes(1);
    unsubscribe();
  });

  it('clearToken clears memory + sessionStorage and notifies once', () => {
    const listener = vi.fn();
    authStore.setToken('abc123');
    authStore.subscribe(listener);
    authStore.clearToken();
    expect(authStore.getToken()).toBeNull();
    expect(sessionStorage.getItem(AUTH_STORAGE_KEY)).toBeNull();
    expect(listener).toHaveBeenCalledTimes(1);
    authStore.clearToken();
    expect(listener).toHaveBeenCalledTimes(1);
  });

  it('handleUnauthorized clears the token and invokes the registered handler', () => {
    const handler = vi.fn();
    const unsubscribe = authStore.setUnauthorizedHandler(handler);
    authStore.setToken('abc123');

    authStore.handleUnauthorized();
    expect(authStore.getToken()).toBeNull();
    expect(sessionStorage.getItem(AUTH_STORAGE_KEY)).toBeNull();
    expect(handler).toHaveBeenCalledTimes(1);

    unsubscribe();
    authStore.handleUnauthorized();
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('hydrates the token from sessionStorage on construction', () => {
    sessionStorage.setItem(AUTH_STORAGE_KEY, 'persisted-token');
    const store = new AuthStore();
    expect(store.getToken()).toBe('persisted-token');
    store.reset();
  });

  it('ignores blank tokens', () => {
    authStore.setToken('abc');
    authStore.setToken('   ');
    expect(authStore.getToken()).toBeNull();
  });
});
