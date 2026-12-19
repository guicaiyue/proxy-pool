import { existsSync } from 'node:fs';
import { chromium, defineConfig, devices } from '@playwright/test';

/**
 * E2E modes (Chromium only; owned by QA):
 *
 * 1. Mock / UI smoke mode (default, no env needed):
 *      pnpm e2e
 *    Playwright starts the Vite dev server for `@proxy-pool/console` on
 *    127.0.0.1:4173 and every spec intercepts `/api/v1/**` with `page.route`
 *    fixtures (see apps/console/e2e/support/mock-api.ts). No backend required.
 *
 *    Use the prebuilt bundle instead of the dev server:
 *      E2E_SERVER=preview pnpm e2e
 *
 * 2. Real backend mode:
 *      E2E_BASE_URL=http://127.0.0.1:8080 E2E_ADMIN_TOKEN=... pnpm e2e
 *    No webServer is started; browser requests go to the live service. Mock
 *    specs are skipped and `real-backend.spec.ts` runs.
 *
 * Env knobs:
 *   E2E_BASE_URL         Point tests at an already running service (real mode).
 *   E2E_USE_VITE=1       Force mock mode with a local Vite server even if
 *                        E2E_BASE_URL is set (mock mode is already the default
 *                        when E2E_BASE_URL is unset).
 *   E2E_ADMIN_TOKEN      Admin bearer token for real-mode authenticated checks.
 *   E2E_SERVER           `dev` (default) | `preview` for mock mode webServer.
 *   E2E_PORT             Port for the mock-mode webServer (default 4173).
 *   E2E_CHROME_PATH      Explicit Chrome/Chromium executable for the browser.
 *
 * Browser resolution: Playwright's bundled Chromium is preferred. When it is
 * not installed, a system Chrome/Chromium is used automatically (e.g.
 * /usr/bin/google-chrome-stable) so `pnpm e2e` works offline. If neither
 * exists, `apps/console/e2e/global-setup.ts` fails with an install hint.
 */

const baseUrlOverride = process.env.E2E_BASE_URL?.trim() || undefined;
const forceViteMock = process.env.E2E_USE_VITE === '1';
/** Mock mode is the default; E2E_BASE_URL opts into the real service. */
const realBackendMode = !forceViteMock && baseUrlOverride !== undefined;
const port = Number(process.env.E2E_PORT ?? 4173);
const localURL = `http://127.0.0.1:${port}`;
const serverKind = process.env.E2E_SERVER === 'preview' ? 'preview' : 'dev';

const SYSTEM_CHROME_CANDIDATES = [
  '/usr/bin/google-chrome-stable',
  '/usr/bin/google-chrome',
  '/usr/bin/chromium',
  '/usr/bin/chromium-browser',
  '/snap/bin/chromium',
  '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
];

function browserExecutable(): string | undefined {
  // Bundled Chromium present => let Playwright resolve it as usual.
  if (existsSync(chromium.executablePath())) return undefined;
  const explicit = process.env.E2E_CHROME_PATH?.trim();
  if (explicit) {
    if (existsSync(explicit)) return explicit;
    console.warn(
      `[e2e] E2E_CHROME_PATH=${explicit} 不存在，回退到系统 Chrome/Chromium 探测。`,
    );
  }
  return SYSTEM_CHROME_CANDIDATES.find((candidate) => existsSync(candidate));
}

const executablePath = browserExecutable();

const webServer = realBackendMode
  ? undefined
  : {
      command:
        serverKind === 'preview'
          ? `pnpm --filter @proxy-pool/console exec vite preview --host 127.0.0.1 --port ${port} --strictPort`
          : `pnpm --filter @proxy-pool/console exec vite --host 127.0.0.1 --port ${port} --strictPort --bypass-lock`,
      url: localURL,
      reuseExistingServer: !process.env.CI,
      timeout: 120_000,
    };

export default defineConfig({
  testDir: './apps/console/e2e',
  globalSetup: './apps/console/e2e/global-setup.ts',
  outputDir: './apps/console/e2e/.artifacts/test-results',
  fullyParallel: true,
  forbidOnly: Boolean(process.env.CI),
  retries: process.env.CI ? 2 : 0,
  timeout: 30_000,
  expect: { timeout: 7_500 },
  reporter: process.env.CI ? 'line' : 'list',
  use: {
    baseURL: realBackendMode ? baseUrlOverride : localURL,
    trace: 'on-first-retry',
    screenshot: 'only-on-failure',
    video: 'off',
  },
  webServer,
  projects: [
    {
      name: 'chromium',
      use: {
        ...devices['Desktop Chrome'],
        launchOptions: executablePath ? { executablePath } : {},
      },
    },
  ],
});
