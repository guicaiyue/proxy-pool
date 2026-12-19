// Some shells export NODE_ENV=production; React then resolves its production
// build, which has no React.act, and @testing-library/react cannot render.
// Importing this module first forces the test build before React is loaded.
const env = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process
  ?.env;
if (env) env.NODE_ENV = 'test';
