import { test as base, type Page } from '@playwright/test';
import { MOCK_TOKEN } from './fixtures';
import { MockApi } from './mock-api';

export const AUTH_STORAGE_KEY = 'proxy-pool.auth.token';

/**
 * Mock (UI smoke) mode is the default; E2E_BASE_URL opts into real mode, and
 * E2E_USE_VITE=1 forces mock mode even when E2E_BASE_URL is also present.
 */
export function isMockMode(): boolean {
  return process.env.E2E_USE_VITE === '1' || !process.env.E2E_BASE_URL?.trim();
}

/** Token used by the valid-login test: fixed in mock mode, env-provided in real mode. */
export function adminToken(): string | undefined {
  if (isMockMode()) return MOCK_TOKEN;
  return process.env.E2E_ADMIN_TOKEN?.trim() || undefined;
}

/**
 * Seed the bearer token the same way the app persists it (sessionStorage),
 * before any application script runs. Used by specs that deep-link to an
 * authenticated route instead of going through the login form.
 */
export async function seedSession(page: Page, token: string = MOCK_TOKEN): Promise<void> {
  await page.addInitScript(
    (data: { key: string; value: string }) => {
      try {
        window.sessionStorage.setItem(data.key, data.value);
      } catch {
        // storage unavailable: the request will fail auth and the test fails loudly
      }
    },
    { key: AUTH_STORAGE_KEY, value: token },
  );
}

/**
 * Extended test with the in-memory API fixture. Requesting `mockApi` installs
 * the `page.route` handlers before the test body runs; mock-only specs are
 * skipped in real-backend mode, so the fixture is never used against a live
 * server.
 */
export const test = base.extend<{ mockApi: MockApi }>({
  mockApi: async ({ page }, use) => {
    const api = new MockApi();
    await api.install(page);
    await use(api);
  },
});

export { expect } from '@playwright/test';
