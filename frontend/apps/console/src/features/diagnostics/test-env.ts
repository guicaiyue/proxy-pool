// Force the React development build before React is loaded, so
// @testing-library/react has React.act even when the shell sets NODE_ENV=production.
const env = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process
  ?.env;
if (env) env.NODE_ENV = 'test';
