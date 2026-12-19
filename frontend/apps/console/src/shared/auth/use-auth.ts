import { useSyncExternalStore } from 'react';
import { authStore } from './auth-store';

/** Subscribe to the bearer token (null when signed out). */
export function useAuthToken(): string | null {
  return useSyncExternalStore(authStore.subscribe, authStore.getSnapshot, authStore.getSnapshot);
}
