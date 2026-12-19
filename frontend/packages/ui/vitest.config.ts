import { defineConfig } from 'vitest/config';

// Local Vitest defaults (kept inline instead of importing @proxy-pool/config so
// the package boundary guard ui -> config stays clean). Mirrors the shared
// defaults in packages/config/vitest/base.mjs with a jsdom environment.
export default defineConfig({
  test: {
    name: 'ui',
    environment: 'jsdom',
    include: ['src/**/*.test.{ts,tsx}'],
    setupFiles: ['./src/test/setup.ts'],
    // Some shells export NODE_ENV=production; React's test `act` is missing
    // from the production build, so pin the test environment explicitly.
    env: { NODE_ENV: 'test' },
    clearMocks: true,
    restoreMocks: true,
    mockReset: true,
    testTimeout: 10_000,
  },
});
