/** @type {import('dependency-cruiser').IConfiguration} */
module.exports = {
  forbidden: [
    {
      name: 'no-circular',
      severity: 'error',
      comment: 'Circular dependencies are forbidden across the workspace.',
      from: {},
      to: { circular: true },
    },
    {
      name: 'packages-not-to-apps',
      severity: 'error',
      comment: 'Shared packages must never depend on applications.',
      from: { path: '^packages/' },
      to: { path: '^apps/' },
    },
    {
      name: 'no-cross-feature',
      severity: 'error',
      comment:
        'Features are isolated: a feature may only import itself, shared/ or workspace packages. Shared UI and API access live in shared/ or packages/.',
      from: { path: '^apps/console/src/features/([^/]+)/' },
      to: {
        path: '^apps/console/src/features/([^/]+)/',
        pathNot: '^apps/console/src/features/$1/',
      },
    },
    {
      name: 'feature-entry-point',
      severity: 'error',
      comment: 'Features must be imported through their index.ts entry point.',
      from: { pathNot: '^apps/console/src/features/' },
      to: {
        path: '^apps/console/src/features/[^/]+/',
        pathNot: '^apps/console/src/features/[^/]+/index\\.ts$',
      },
    },
    {
      name: 'apps-not-to-config',
      severity: 'error',
      comment: 'Applications must not import build-time config helpers.',
      from: { path: '^apps/console/src/' },
      to: { path: '^packages/config/' },
    },
    {
      name: 'no-deprecated-core',
      severity: 'warn',
      from: {},
      to: {
        dependencyTypes: ['core'],
        path: ['^(punycode|querystring|sys)$'],
      },
    },
  ],
  options: {
    doNotFollow: {
      path: ['node_modules', 'dist', 'coverage'],
    },
    exclude: {
      path: [
        '^apps/console/e2e/',
        '\\.test\\.(ts|tsx)$',
        '^apps/console/src/routeTree\\.gen\\.ts$',
        '^packages/api-client/src/schema\\.d\\.ts$',
      ],
    },
    tsPreCompilationDeps: true,
    tsConfig: {
      fileName: 'apps/console/tsconfig.json',
    },
    enhancedResolveOptions: {
      exportsFields: ['exports'],
      conditionNames: ['import', 'require', 'node', 'default', 'types'],
      extensions: ['.ts', '.tsx', '.js', '.jsx', '.mjs', '.cjs', '.json'],
    },
    reporterOptions: {
      text: {
        highlightFocused: true,
      },
    },
  },
};
