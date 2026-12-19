# Console E2E (Playwright, Chromium only)

Owned by QA. Specs live here, config is `frontend/playwright.config.ts`.

## Modes

| Mode | Command | What runs |
| --- | --- | --- |
| Mock / UI smoke (default) | `pnpm e2e` | Playwright starts the `@proxy-pool/console` Vite **dev** server on `127.0.0.1:4173`; specs intercept `**/api/v1/**` and `/readyz` with fixtures from `support/mock-api.ts`. No backend needed. |
| Mock, prebuilt bundle | `E2E_SERVER=preview pnpm e2e` | Same fixtures, served from `apps/console/dist` (`vite preview`). Run `pnpm build:web` first. |
| Real backend | `E2E_BASE_URL=http://127.0.0.1:8080 E2E_ADMIN_TOKEN=... pnpm e2e` | No webServer is started. Mock specs are skipped; `auth.spec.ts` + `real-backend.spec.ts` hit the live service. |

All commands run from `frontend/` (the root `package.json` `e2e` script calls
`playwright test --pass-with-no-tests`).

## Env knobs

- `E2E_BASE_URL` — point the suite at an already-running service (real mode).
- `E2E_USE_VITE=1` — force mock mode with the local Vite server even when
  `E2E_BASE_URL` is set (mock mode is already the default when it is unset).
- `E2E_ADMIN_TOKEN` — admin bearer token for real-mode authenticated tests.
- `E2E_SERVER` — `dev` (default) or `preview` for the mock-mode server.
- `E2E_PORT` — port for the mock-mode server (default `4173`).
- `E2E_CHROME_PATH` — explicit Chrome/Chromium executable.
- `E2E_FULL=1` — opt into the mutating real-backend page flow (`real-pages.spec.ts`); point it at a disposable backend data directory.

## Browser

Playwright's bundled Chromium is used when installed. If it is missing, the
config falls back to a system Chrome/Chromium (`/usr/bin/google-chrome-stable`,
`/usr/bin/chromium`, ...) so the suite runs offline. If neither exists,
`global-setup.ts` fails with an install hint:

```bash
pnpm --filter proxy-pool-frontend exec playwright install chromium
# or
export E2E_CHROME_PATH=/usr/bin/google-chrome-stable
```

## Specs

| File | Mode | Covers |
| --- | --- | --- |
| `auth.spec.ts` | both | unauthenticated `/` → `/login`; invalid token → 401 problem; valid token → overview |
| `overview.spec.ts` | mock | merged overview status/readiness/engine/counts + snapshot listener summary |
| `nodes.spec.ts` | mock | node list, `unknown` shows 未测速, quality tier badges/filter/sort (T1/T2/T3 + 未评估 degradation), detail drawer + profile fetch + 链路优化 section (list/empty deep link/unavailable banner) |
| `ports.spec.ts` | mock | create entry, account reveal (single fetch), enable/disable toggle, quick-create prefill from chain row, mode-grouped chain select + node landing label, specify account chain target grouping |
| `chains.spec.ts` | mock | three mode tabs + `?mode=` deep links, create auto chain, create node chain (landing required/searchable/disabled, transit-only filter, hop/candidate limits, immutable landing on edit), candidate drawer (fixed landing highlight, unmeasured/stale/skipped, refresh endpoint, probe-all Operation, sparkline), edit If-Match + 412 conflict |
| `sources.spec.ts` | mock | refresh 202 → operation progress → done; suspect run hint + approve |
| `settings.spec.ts` | mock | save with If-Match, 412 conflict, reload |
| `real-backend.spec.ts` | real | `/readyz`, `/api/v1/status`, admin login → overview |
| `real-pages.spec.ts` | real (`E2E_FULL=1`) | source refresh → node/port/settings/diagnostics pages against a disposable backend |

## Fixtures

`support/fixtures.ts` builds schema-typed fixtures from
`@proxy-pool/api-client/schema`; `support/mock-api.ts` is a small stateful
in-memory API (auth, nodes with quality tier fields, entries/accounts,
fixed/auto/node chains with candidate refresh/probe, sources/runs, settings,
operations). It validates the bearer token and `If-Match` revisions, filters
chains by `mode`/`landing_node_key`, enforces node-chain landing immutability
and candidate limits, and returns RFC 9457 `application/problem+json` for
errors, so missing auth or stale revisions fail tests instead of passing
silently.

Operations returned by `POST` as `202` move `queued → running → succeeded` on
successive `GET /api/v1/operations/{id}` polls (1s apart in the UI), which is
why source refresh/approve expectations allow ~15s.

`/api/v1/stream` is answered with 403 in mock mode on purpose: the SSE client
stops without clearing the session (a 401 would log the user out), avoiding an
infinite reconnect loop against a fixture that cannot hold a stream open.
