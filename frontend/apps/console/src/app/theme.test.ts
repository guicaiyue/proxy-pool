import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  SCHEME_STORAGE_KEY,
  cycleSchemePreference,
  setSchemePreference,
  useColorScheme,
} from './theme';

describe('color scheme store', () => {
  beforeEach(() => {
    localStorage.clear();
    setSchemePreference('auto');
  });

  afterEach(() => {
    localStorage.clear();
  });

  it('cycles auto -> light -> dark and persists the preference', () => {
    expect(localStorage.getItem(SCHEME_STORAGE_KEY)).toBe('auto');
    // jsdom has no matchMedia, so auto resolves to light.
    expect(document.documentElement.dataset.theme).toBe('light');
    expect(document.documentElement.dataset.themePref).toBe('auto');

    act(() => {
      cycleSchemePreference();
    });
    expect(localStorage.getItem(SCHEME_STORAGE_KEY)).toBe('light');
    expect(document.documentElement.dataset.theme).toBe('light');

    act(() => {
      cycleSchemePreference();
    });
    expect(localStorage.getItem(SCHEME_STORAGE_KEY)).toBe('dark');
    expect(document.documentElement.dataset.theme).toBe('dark');

    act(() => {
      cycleSchemePreference();
    });
    expect(localStorage.getItem(SCHEME_STORAGE_KEY)).toBe('auto');
    expect(document.documentElement.dataset.theme).toBe('light');
    expect(document.documentElement.dataset.themePref).toBe('auto');
  });

  it('exposes the resolved theme to subscribers', () => {
    const { result } = renderHook(() => useColorScheme());
    expect(result.current).toEqual({ preference: 'auto', resolved: 'light' });

    act(() => {
      setSchemePreference('dark');
    });
    expect(result.current).toEqual({ preference: 'dark', resolved: 'dark' });
    expect(document.documentElement.dataset.theme).toBe('dark');
  });
});
