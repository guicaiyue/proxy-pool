import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const frontendDir = resolve(packageDir, '../..');
const specPath = resolve(frontendDir, '../backend/api/openapi.yaml');
const committedPath = resolve(packageDir, 'src/schema.d.ts');
const cliPath = resolve(packageDir, 'node_modules/openapi-typescript/bin/cli.js');

if (!existsSync(specPath)) {
  console.warn(
    '[api-client] SKIP gen:check: backend/api/openapi.yaml is not present yet ' +
      '(backend agent A still owns the contract). Placeholder src/schema.d.ts is in use; ' +
      'set REQUIRE_OPENAPI_SPEC=1 to make this check fail instead.',
  );
  if (process.env.REQUIRE_OPENAPI_SPEC === '1') {
    process.exit(1);
  }
  process.exit(0);
}

if (!existsSync(cliPath)) {
  console.error(`[api-client] openapi-typescript CLI not found at ${cliPath}; run pnpm install.`);
  process.exit(1);
}

const tmpDir = mkdtempSync(join(tmpdir(), 'proxy-pool-schema-'));
const freshPath = join(tmpDir, 'schema.d.ts');

try {
  const result = spawnSync(
    process.execPath,
    [cliPath, specPath, '--output', freshPath],
    { cwd: packageDir, stdio: 'inherit' },
  );
  if (result.status !== 0) {
    console.error('[api-client] gen:check failed while regenerating schema.');
    process.exit(result.status ?? 1);
  }
  const committed = readFileSync(committedPath, 'utf8');
  const fresh = readFileSync(freshPath, 'utf8');
  if (committed !== fresh) {
    console.error(
      '[api-client] src/schema.d.ts is stale relative to backend/api/openapi.yaml. ' +
        'Run `pnpm gen` (from frontend/) and re-run checks.',
    );
    process.exit(1);
  }
  console.log('[api-client] schema.d.ts is up to date with backend/api/openapi.yaml.');
} finally {
  rmSync(tmpDir, { recursive: true, force: true });
}
