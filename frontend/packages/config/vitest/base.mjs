/**
 * Shared Vitest defaults. Kept dependency-free (plain object) so packages can
 * spread it into defineConfig without importing vitest from the config package.
 */
export const baseTestConfig = {
  environment: 'node',
  clearMocks: true,
  restoreMocks: true,
  mockReset: true,
  testTimeout: 10_000,
};

export function createTestConfig(overrides = {}) {
  return { ...baseTestConfig, ...overrides };
}
