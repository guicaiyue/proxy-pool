---
paths:
  - frontend/apps/console
  - frontend/packages
  - frontend/package.json
  - frontend/playwright.config.ts
---

## 概要

- 中继页 `/relays`：`RelaysPage.tsx`（`features/relays/`）用真实成员、进程累计次数、在用连接与落地列表绘图+详情抽屉；`RelayRulesDialog.tsx` 复用 `shared/api/settings.ts` 的 revision/412 处理，试算不提交。
- pnpm workspace（`frontend/pnpm-workspace.yaml`）：`apps/console` + `packages/{api-client,ui,config}`（`@proxy-pool/*` 源码包、无独立构建、版本走 `catalog:`）。壳与路由在 `apps/console/src/{app,routes,shared,features,styles}`；路由只 `import('../features/<name>')` 落到 feature 的 `index.ts`（`features/nodes/index.ts:1`），`routeTree.gen.ts` 由 tsr 生成并提交。
- 边界两套强制：`eslint-plugin-boundaries`（`packages/config/eslint/boundaries.js:37-88`，分层+feature 只允许 `index.ts` 入口）与 dependency-cruiser（`frontend/.dependency-cruiser.cjs`）。生成物 `api-client/src/schema.d.ts` 由 `pnpm gen` 从 `backend/api/openapi.yaml` 生成，`pnpm gen:check` 在 `pnpm check` 首位。
- 本地：`pnpm dev` 起 Vite（5173），`/api`、`/readyz`、`/healthz` 代理到 `VITE_PROXY_TARGET`（默认 `http://127.0.0.1:8080`，`vite.config.ts:7`）；`pnpm check` = gen:check+lint+lint:deps+typecheck+vitest；`pnpm e2e` = Playwright，默认 mock（4173），真实后端要 `E2E_BASE_URL` + `E2E_ADMIN_TOKEN`（`frontend/playwright.config.ts:39-43`）。Node 由 `.nvmrc`（24）、pnpm 由 `packageManager`（12.16.1）固定。

## 踩坑

- 没有链路页：`frontend/README.md` 路由表已去掉 `/chains`，自动访问由系统按落地维护，面板只在节点详情展示路径。
- 跨 feature 复用上移到 `shared/` 或 `packages/`；feature 间只能从 `index.ts` 进出。

## 关键变更

- 前端随重构从零建立（`4775e9b`），边界规则与生成物检查一开始就在 `pnpm check` 里（`docs/REFACTOR.md:99-106`）。
