import { fileURLToPath, URL } from 'node:url';
import { defineConfig } from 'vitest/config';
import { createTestConfig } from '../../packages/config/vitest/base.mjs';

const alias = {
  '@': fileURLToPath(new URL('./src', import.meta.url)),
};

export default defineConfig({
  resolve: { alias },
  test: {
    env: { NODE_ENV: 'test' },
    projects: [
      {
        resolve: { alias },
        test: createTestConfig({
          name: 'console-node',
          environment: 'node',
          include: ['src/shared/realtime/**/*.test.ts', 'src/shared/format/**/*.test.ts'],
          env: { NODE_ENV: 'test' },
        }),
      },
      {
        resolve: { alias },
        test: createTestConfig({
          name: 'console-dom',
          environment: 'jsdom',
          include: ['src/**/*.test.{ts,tsx}'],
          exclude: ['src/shared/realtime/**', 'src/shared/format/**'],
          setupFiles: ['./src/shared/test-utils/setup.ts'],
          env: { NODE_ENV: 'test' },
        }),
      },
    ],
  },
});
