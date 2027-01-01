# proxy-pool frontend

React 19 + Vite 8 + TypeScript 6.0.3 + TanStack Router/Query + Tailwind v4.
pnpm workspace (no Nx/Turbo/Bazel). Contract source of truth:
`../backend/api/openapi.yaml` (OpenAPI 3.0.3).

本文件说明前端命令、目录、契约客户端、路由与测试约定；当前实现状态见末尾「Current state」。

## Commands (run from `frontend/`)

| Command | What it does |
| --- | --- |
| `pnpm dev` | Vite dev server for `apps/console` (proxies `/api` → `VITE_PROXY_TARGET`, default `http://127.0.0.1:8080`) |
| `pnpm build:web` | `tsr generate` + `tsc --noEmit` + `vite build` → `apps/console/dist` |
| `pnpm gen` | Regenerate `packages/api-client/src/schema.d.ts` from `../backend/api/openapi.yaml` |
| `pnpm gen:check` | Fail if `schema.d.ts` drifts from the spec |
| `pnpm lint` | ESLint (typescript-eslint + react-hooks + `eslint-plugin-boundaries`) |
| `pnpm lint:deps` | dependency-cruiser (no-circular, packages → apps forbidden, no cross-feature, feature entry point) |
| `pnpm typecheck` | `tsr generate` + `tsc --noEmit` for every workspace package |
| `pnpm test` / `pnpm test:run` | Vitest (root `test` is non-watch, suitable for `make check-web`); console has node + jsdom projects |
| `pnpm check` | gen:check + lint + lint:deps + typecheck + test:run |
| `pnpm e2e` | Playwright suites under `apps/console/e2e/` (mock API by default; real-backend modes in its README). Local only: CI runs the Go end-to-end suite (`make e2e`), not Playwright |

根 `Makefile` / CI 调用上述脚本；CI、镜像与部署说明见 `../docs/deploy.md`。

## Layout & ownership

```text
frontend/
  packages/config/      shared eslint / tsconfig / vitest config helpers
  packages/api-client/  generated schema + openapi-fetch wrapper + MSW mocks
  packages/ui/          theme.css design tokens + cn util (+ UI agent components)
  apps/console/
    src/main.tsx        app entry; installs auth 401 handler
    src/app/            providers, router, query client, authenticated layout, lazyPage
    src/routes/         file-based TanStack Router routes (generated routeTree.gen.ts)
    src/shared/         api client, auth store/session, realtime SSE, format, test-utils, styles
    src/features/*      feature slices（各 feature 的 index.ts 是唯一公开入口）
```

最初的 W0 写入范围见 `docs/REFACTOR.md`（历史）；当前约定仍是 features 通过
`index.ts` 对外，共享逻辑放 `shared/` 或 packages，新增/修改 feature 时尽量缩小范围。

## API client (`@proxy-pool/api-client`)

```ts
import { queryOptions } from '@tanstack/react-query';
import { unwrapResult } from '@proxy-pool/api-client';
import { apiClient } from '@/shared/api/client';

export const sessionQuery = queryOptions({
  queryKey: ['auth', 'session'],
  queryFn: async () => {
    const result = await apiClient.raw.GET('/api/v1/auth/session');
    // unwrapResult returns data for 2xx, throws ApiError (RFC 9457 problem+json) otherwise
    return unwrapResult(result);
  },
});
```

- `createApiClient({ baseUrl, getToken, onUnauthorized, fetch })` adds
  `Authorization: Bearer <token>` per request (token never appears in the URL),
  invokes `onUnauthorized` on any 401, and exposes `raw` (typed openapi-fetch
  client) + `unwrap(result)`.
- When no `fetch` option is supplied (and in the console singleton, which
  passes `(request) => globalThis.fetch(request)`), `fetch` is resolved lazily
  on every request — **do not** pass `globalThis.fetch` by value, because that
  captures the pre-MSW implementation at module-evaluation time.
- `ApiError` (`src/problem.ts`) carries `status`, `title`, `detail`, `code`,
  `traceId`, `errors[{path,message}]`, `retryAfterSeconds`; use `isApiError(e)`.
- `schema.d.ts` is generated from `backend/api/openapi.yaml` (all current
  `/api/v1/...` paths including `/api/v1/auth/session` and `/api/v1/stream`).
  Re-run `pnpm gen` whenever the spec changes; `gen:check` enforces no drift.
- Mocks: `@proxy-pool/api-client/mocks` exports schema-typed `handlers`,
  `unauthenticatedHandlers`, `mockHttp = createOpenApiHttp<paths>()` and
  `fixtures`. Add handlers with `mockHttp.get('/path', ({ response, params, query }) => response(200).json(...))`.
  `@proxy-pool/api-client/schema` is exported for raw `paths`/`components` types.
- openapi-typescript 7.13.0's peer range says TS ^5.x while this repo pins
  TypeScript 6.0.3 (per plan). Generation was smoke-tested with TS 6.0.3 and
  works; `pnpm peers check` only reports that one peer warning.

## Auth / session (`src/shared/auth`)

- `authStore` (`auth-store.ts`): token in memory + `sessionStorage` key
  `proxy-pool.auth.token` (never localStorage / cookie / URL). API:
  `getToken()`, `getSnapshot()`, `subscribe()`, `setToken()`, `clearToken()`,
  `setUnauthorizedHandler(fn)`, `handleUnauthorized()`, `reset()` (tests).
- `useAuthToken()` hook via `useSyncExternalStore`.
- `verifyToken(token)` probes `GET /api/v1/auth/session` with an isolated client
  (no side effects), `fetchAuthSession()` reads the current token the same way.
  `authSessionQueryOptions` is used by the `_auth` route guard
  (`beforeLoad`: no token or failed session → redirect `/login?redirect=...`).
- `src/main.tsx` installs `authStore.setUnauthorizedHandler(...)`:
  `streamManager.stopAll()` → clear token → navigate `/login`.
- Login page: `/login` (feature `auth` exports `LoginPage`: paste token → verify
  → store → honor `?redirect=` internal path). Keep the store/session contract.

## Realtime SSE (`src/shared/realtime`)

- `streamManager` singleton (from `./shared/realtime`): configured with
  `API_BASE_URL`, `authStore.getToken`, `authStore.handleUnauthorized`.
- Core connection: `GET /api/v1/stream?channels=events,operations` via `fetch`
  + `ReadableStream` (Bearer header, `Last-Event-ID` on reconnect, `Accept:
  text/event-stream`, `cache: no-store`, `credentials: omit`). `AuthLayout` calls
  `startCore()` when authenticated and `stopCore()` on unmount/logout.
- Logs connection: `startLogs()` / `stopLogs()` opens a separate
  `?channels=logs` connection. Subscribe with `addLogListener(fn)`; its
  connection state is available through `subscribeLogsStatus(fn)` /
  `getLogsStatus()` (core state uses `subscribeStatus(fn)` / `getStatus()`).
- Domain events: `addEventListener(ev => ...)`; `ev.event` is e.g.
  `engine.rebuilt`, `node.health_changed`, `operation.updated`, `log`.
  `ev.data` is the raw string (JSON.parse for structured payloads).
- `addGapListener(fn)`: invoked on `event: stream.gap`. `AuthLayout` already
  installs a gap listener that invalidates all TanStack Query queries
  (`queryClient.invalidateQueries()`), so snapshot/node-status query owners just
  need normal query keys. Features can add their own gap listeners if needed.
- Connection status: `subscribeStatus(fn)` / `getStatus()` with
  `'idle' | 'connecting' | 'open' | 'reconnecting' | 'stopped'`; shown in
  `AuthLayout` sidebar.
- All `StreamManager` public methods are arrow-function fields bound to the
  instance, so they can be destructured or passed as callbacks (e.g.
  `useSyncExternalStore`). `AuthLayout` additionally wraps them at module
  level (`subscribeStreamStatus`/`getStreamStatus`).
- Reconnect: exponential backoff (base 1000ms, factor 2, cap 30s, ±20% jitter);
  reset only after data is actually received; 401 calls `onUnauthorized` and
  stops; 403 stops; comments (`: ping`) are ignored by `SseParser`.
- `SseParser` handles chunk boundaries, CRLF/LF/CR, BOM, multi-line `data:`,
  persistent `id:` (empty `id:` resets), `retry:`. Unit tests cover these plus
  reconnect/Last-Event-ID/backoff/401/gap.

## Routes (`apps/console/src/routes`, TanStack Router file-based)

`tsr generate` (or Vite plugin during dev/build) writes `src/routeTree.gen.ts`.
All authenticated routes are children of the pathless `_auth` layout (guard +
`AuthLayout` nav/connection indicator/logout). Pages are loaded via
`lazyPage(() => import('../features/<name>'), 'ExportName')` in
`src/app/lazy-page.tsx` (route-level code splitting).

| URL | Route id (for `useParams`/`useSearch`) | Feature module | Export |
| --- | --- | --- | --- |
| `/login` | `/login` | `features/auth` | `LoginPage` |
| `/` | `/_auth/` | `features/overview` | `OverviewPage` |
| `/status` | `/_auth/status` | —（兼容重定向） | 重定向到 `/`；原状态页已并入 `features/overview` |
| `/sources` | `/_auth/sources/` | `features/sources` | `SourcesPage` |
| `/sources/$id` | `/_auth/sources/$id` | `features/sources` | `SourceDetailPage` |
| `/nodes` | `/_auth/nodes` | `features/nodes` | `NodesPage` |
| `/relays` | `/_auth/relays` | `features/relays` | `RelaysPage` |
| `/ports` | `/_auth/ports` | `features/ports` | `PortsPage` |
| `/logs` | `/_auth/logs` | `features/logs` | `LogsPage` |
| `/events` | `/_auth/events` | `features/events` | `EventsPage` |
| `/diagnostics` | `/_auth/diagnostics` | `features/diagnostics` | `DiagnosticsPage` |
| `/settings` | `/_auth/settings` | `features/settings` | `SettingsPage` |
| `/api` | `/_auth/api` | `features/api-access` | `ApiPage` |

Notes for feature agents:

- Each `features/<name>/index.ts` is the only public entry (ESLint + depcruise
  enforce it). Colocate components/hooks/api/queries/tests inside the feature;
  never import another feature directly (cross-feature reuse goes to `shared/`
  or a package).
- `useParams({ from: '/_auth/sources/$id' })` inside `features/sources` (no
  import of the route file needed).
- Filter/pagination/tab state should live in URL search params (Zod
  `validateSearch` on the feature's route file; keep route-file edits scoped).
- Add feature tests under `src/features/<name>/**/*.test.{ts,tsx}` (jsdom
  project; MSW server auto-listens via `shared/test-utils/setup.ts`). Import
  `server` from `shared/test-utils/server` to override handlers with
  `server.use(...)`.

## Testing

- `packages/api-client/vitest.config.ts`: node project (bearer header,
  401 callback, RFC 9457 parsing, non-JSON error, 204, problem helpers).
- `apps/console/vitest.config.ts`: two projects —
  `console-node` (`src/shared/realtime/**`, `src/shared/format/**`) and
  `console-dom` (jsdom + `shared/test-utils/setup.ts`).
  `shared/auth/auth-store.test.ts` runs in jsdom for sessionStorage.
  Both projects pin `env: { NODE_ENV: 'test' }` (needed when the caller's shell
  exports `NODE_ENV=production`, which strips React's `act`) and configure the
  `@` → `apps/console/src` alias (mirrors `vite.config.ts`).
- MSW: `shared/test-utils/server.ts` uses `setupServer(...handlers)` from
  `@proxy-pool/api-client/mocks`; `setup.ts` loads `@testing-library/jest-dom`,
  listens with `onUnhandledFrame: 'bypass'` (MSW v3 option name), clears
  handlers after each test. For component tests render with
  `QueryClientProvider` (`shared/test-utils` has the server; add a `render`
  helper if needed).
- Node test caveat: Node's `Request` rejects relative URLs, so
  `API_BASE_URL` falls back to `http://localhost` when
  `import.meta.env.MODE === 'test'`; MSW handlers without `baseUrl` match any
  origin. In browsers/dev it stays same-origin (`''`).
- `pnpm e2e` runs the Playwright suites in `apps/console/e2e/` (mock API by
  default; real-backend modes are documented in that directory's README).
  Playwright is local only; CI's `e2e` job runs the Go suite (`make e2e`).
- There is no chain page or `/chains` route: chains are system-managed node
  access paths exposed per node via `GET /nodes/{key}/access`.

## Layering guards (validated with temporary probes)

- `eslint-plugin-boundaries` v7 `boundaries/dependencies` + typescript import
  resolver:
  - route → feature / shared / app / ui / api-client
  - app → shared / ui / api-client
  - feature → own files + shared / ui / api-client
  - shared → shared / ui / api-client
  - packages → themselves/allowed packages only (ui/api-client can't reach apps)
  - feature files other than `index.ts(x)` are disallowed as import targets
    (`fileInternalPath: '!index.{ts,tsx}'` policy); same-feature internal
    imports are ignored (`checkInternals: false` default).
- `.dependency-cruiser.cjs`: `no-circular`, `packages-not-to-apps`,
  `no-cross-feature` (with `$1` group), `feature-entry-point`,
  `apps-not-to-config` (src only; root config files may import config).
- `tsconfig.base.json` uses TypeScript 6 strict settings; no `baseUrl`
  (deprecated in TS 6); path alias `@/*` → `apps/console/src/*` is configured in
  both `apps/console/tsconfig.json` and `vite.config.ts`.

## Current state (2026-12-19)

- Feature pages are implemented: `auth`, `overview` (merged former status page
  + 3D node globe), `sources`, `nodes`, `ports`, `logs`, `events`,
  `diagnostics`, `settings`, `api-access`. `features/status` was removed;
  `/status` is a compatibility redirect to `/`.
- `packages/api-client/src/schema.d.ts` is generated from
  `backend/api/openapi.yaml`; MSW handlers/fixtures live in
  `packages/api-client/src/mocks/`. `pnpm gen:check` enforces no drift.
- `packages/ui/theme.css` holds the `--pp-color-*` tokens and component exports
  live in `packages/ui/src/index.ts`. Three-state appearance (`auto`/`light`/
  `dark`, localStorage key `proxy-pool.scheme`) is managed by
  `apps/console/src/app/theme.ts`.
- Playwright suites live in `apps/console/e2e/`; see its README for mock and
  real-backend modes. Local gates: `make check`, `make check-build-config`,
  `make check-skill`, `make e2e`, `make build`; CI/image/skill details are in
  `../docs/deploy.md`.
