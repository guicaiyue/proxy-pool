import { createTestConfig } from '../config/vitest/base.mjs';

export default {
  test: createTestConfig({
    name: 'api-client',
    environment: 'node',
    include: ['src/**/*.test.ts'],
  }),
};
