import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const frontendDir = resolve(packageDir, '../..');
const specPath = resolve(frontendDir, '../backend/api/openapi.yaml');
const outPath = resolve(packageDir, 'src/schema.d.ts');
const cliPath = resolve(packageDir, 'node_modules/openapi-typescript/bin/cli.js');

if (!existsSync(specPath)) {
  console.warn(
    `[api-client] SKIP gen: OpenAPI spec not found at ${specPath}. ` +
      'Keeping placeholder src/schema.d.ts until backend/api/openapi.yaml exists.',
  );
  process.exit(0);
}

if (!existsSync(cliPath)) {
  console.error(`[api-client] openapi-typescript CLI not found at ${cliPath}; run pnpm install.`);
  process.exit(1);
}

const result = spawnSync(
  process.execPath,
  [cliPath, specPath, '--output', outPath],
  { cwd: packageDir, stdio: 'inherit' },
);

if (result.status !== 0) {
  console.error('[api-client] openapi-typescript failed.');
  process.exit(result.status ?? 1);
}

console.log(`[api-client] generated ${outPath} from ${specPath}`);
