import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import boundaries from 'eslint-plugin-boundaries';

const rootPath = fileURLToPath(new URL('../../../', import.meta.url));

const element = (...types) => ({ element: { types } });
const fromType = (type) => ({ element: { type } });

/**
 * Layering enforced inside the frontend workspace:
 *   route -> app | feature | shared | packages
 *   app   -> shared | packages (route tree is generated, ignored by classification)
 *   feature -> own feature + shared + packages (cross-feature is forbidden)
 *   shared -> shared + packages
 *   packages -> packages only
 *
 * Features are entered exclusively via their `index.ts` entry point.
 */
export default [
  {
    files: ['apps/**/*.{ts,tsx}', 'packages/**/*.{ts,tsx}'],
    plugins: { boundaries },
    settings: {
      'boundaries/root-path': rootPath,
      'import/resolver': {
        typescript: {
          alwaysTryTypes: true,
          noWarnOnMultipleProjects: true,
          project: [
            join(rootPath, 'apps/console/tsconfig.json'),
            join(rootPath, 'packages/api-client/tsconfig.json'),
            join(rootPath, 'packages/ui/tsconfig.json'),
          ],
        },
      },
      'boundaries/elements': [
        { type: 'route', pattern: 'apps/console/src/routes' },
        { type: 'app', pattern: 'apps/console/src/app' },
        {
          type: 'feature',
          pattern: 'apps/console/src/features/*',
          capture: ['feature'],
        },
        { type: 'shared', pattern: 'apps/console/src/shared' },
        { type: 'ui', pattern: 'packages/ui' },
        { type: 'api-client', pattern: 'packages/api-client' },
        { type: 'config', pattern: 'packages/config' },
      ],
    },
    rules: {
      'boundaries/dependencies': [
        'error',
        {
          default: 'disallow',
          policies: [
            {
              from: fromType('route'),
              allow: { to: element('feature', 'shared', 'app', 'ui', 'api-client') },
            },
            {
              from: fromType('app'),
              allow: { to: element('shared', 'ui', 'api-client') },
            },
            {
              from: fromType('feature'),
              allow: { to: element('shared', 'ui', 'api-client') },
            },
            {
              from: fromType('shared'),
              allow: { to: element('shared', 'ui', 'api-client') },
            },
            {
              from: fromType('ui'),
              allow: { to: element('ui', 'api-client') },
            },
            {
              from: fromType('api-client'),
              allow: { to: element('api-client', 'config') },
            },
            {
              // Features are entered only through their index.ts entry point.
              // Internal dependencies (same feature) are ignored by default
              // (checkInternals: false), so this only constrains importers from
              // other elements.
              to: { element: { type: 'feature', fileInternalPath: '!index.{ts,tsx}' } },
              disallow: { from: { element: { type: '*' } } },
            },
          ],
        },
      ],
    },
  },
];
