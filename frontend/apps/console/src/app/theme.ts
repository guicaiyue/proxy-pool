import { useEffect, useSyncExternalStore } from 'react';

/** Three-state appearance preference, persisted in localStorage. */
export type SchemePreference = 'auto' | 'light' | 'dark';
/** Effective theme applied to the document. */
export type ResolvedScheme = 'light' | 'dark';

export interface ColorSchemeState {
  preference: SchemePreference;
  resolved: ResolvedScheme;
}

export const SCHEME_STORAGE_KEY = 'proxy-pool.scheme';
export const SCHEME_PREFERENCES: readonly SchemePreference[] = ['auto', 'light', 'dark'];

function normalizePreference(value: string | null): SchemePreference {
  return value === 'light' || value === 'dark' || value === 'auto' ? value : 'auto';
}

function readStoredPreference(): SchemePreference {
  if (typeof window === 'undefined') return 'auto';
  try {
    return normalizePreference(window.localStorage.getItem(SCHEME_STORAGE_KEY));
  } catch {
    // Storage disabled (private mode / sandboxed iframe): stay on auto.
    return 'auto';
  }
}

function systemPrefersDark(): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return false;
  return window.matchMedia('(prefers-color-scheme: dark)').matches;
}

function resolveScheme(preference: SchemePreference, dark: boolean): ResolvedScheme {
  if (preference === 'auto') return dark ? 'dark' : 'light';
  return preference;
}

let preference: SchemePreference = readStoredPreference();
let systemDark = systemPrefersDark();
let snapshot: ColorSchemeState = {
  preference,
  resolved: resolveScheme(preference, systemDark),
};
const listeners = new Set<() => void>();
let mediaQuery: MediaQueryList | null = null;
let listening = false;

function refreshSnapshot(): void {
  snapshot = { preference, resolved: resolveScheme(preference, systemDark) };
}

function writeDocument(): void {
  if (typeof document === 'undefined') return;
  const root = document.documentElement;
  root.setAttribute('data-theme', snapshot.resolved);
  root.setAttribute('data-theme-pref', snapshot.preference);
}

function emit(): void {
  refreshSnapshot();
  writeDocument();
  for (const listener of listeners) listener();
}

function handleSystemChange(event: MediaQueryListEvent): void {
  systemDark = event.matches;
  if (preference === 'auto') emit();
}

function handleStorage(event: StorageEvent): void {
  if (event.key !== SCHEME_STORAGE_KEY) return;
  preference = normalizePreference(event.newValue);
  emit();
}

function startListening(): void {
  if (listening || typeof window === 'undefined') return;
  listening = true;
  if (typeof window.matchMedia === 'function') {
    mediaQuery = window.matchMedia('(prefers-color-scheme: dark)');
    mediaQuery.addEventListener('change', handleSystemChange);
    // Catch an OS preference change between module load and first subscribe.
    if (mediaQuery.matches !== systemDark) {
      systemDark = mediaQuery.matches;
      refreshSnapshot();
      writeDocument();
    }
  }
  window.addEventListener('storage', handleStorage);
}

function stopListening(): void {
  if (!listening) return;
  listening = false;
  mediaQuery?.removeEventListener('change', handleSystemChange);
  mediaQuery = null;
  if (typeof window !== 'undefined') window.removeEventListener('storage', handleStorage);
}

function subscribe(onStoreChange: () => void): () => void {
  listeners.add(onStoreChange);
  startListening();
  return () => {
    listeners.delete(onStoreChange);
    if (listeners.size === 0) stopListening();
  };
}

function getSnapshot(): ColorSchemeState {
  return snapshot;
}

/** Persist and apply a scheme preference. `auto` resolves via prefers-color-scheme. */
export function setSchemePreference(next: SchemePreference): void {
  preference = next;
  try {
    if (typeof window !== 'undefined') {
      window.localStorage.setItem(SCHEME_STORAGE_KEY, next);
    }
  } catch {
    // Storage disabled: the preference still applies for this page load.
  }
  emit();
}

/** Cycle auto -> light -> dark -> auto (matches the old panel's 切换外观 button). */
export function cycleSchemePreference(): SchemePreference {
  const current = SCHEME_PREFERENCES.indexOf(preference);
  const next = SCHEME_PREFERENCES[(current + 1) % SCHEME_PREFERENCES.length] ?? 'auto';
  setSchemePreference(next);
  return next;
}

/**
 * Subscribe to the resolved appearance. The inline boot script in index.html
 * applies the same preference before first paint to avoid a light flash.
 */
export function useColorScheme(): ColorSchemeState {
  const state = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
  useEffect(() => {
    // Keep the DOM in sync when this module is mounted without the boot script
    // (tests, HMR, or an embedded render).
    writeDocument();
  }, [state]);
  return state;
}
