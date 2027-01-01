---
paths:
  - frontend/apps/console
  - frontend/packages
  - frontend/package.json
  - frontend/playwright.config.ts
---

## 概要

- 中继节点菜单 `/relays`：`features/relays/RelaysPage.tsx` 用真实成员、进程累计次数、在用连接与落地列表绘图并展示详情抽屉；`RelayRulesDialog.tsx` 复用 `shared/api/settings.ts` 的 revision 与 412 处理，试算不提交。

- pnpm workspace（`frontend/pnpm-workspace.yaml`）：`apps/console` + `packages/{api-client,ui,config}`，包名 `@proxy-pool/*`；packages 是源码包、无独立构建，版本走 `catalog:`。
- 壳与路由：`apps/console/src/{app,routes,shared,features,styles}`；路由文件只 `import('../features/<name>')` 落到 feature 的 `index.ts`（`features/nodes/index.ts:1`）；`routeTree.gen.ts` 由 tsr 生成且已提交。
- 边界两套强制：`eslint-plugin-boundaries`（`packages/config/eslint/boundaries.js:37-88`，分层 + feature 只允许 `index.ts` 作入口）与 dependency-cruiser（`frontend/.dependency-cruiser.cjs`）。
- 生成物：`packages/api-client/src/schema.d.ts` 由 `pnpm gen` 从 `backend/api/openapi.yaml` 生成；`pnpm gen:check` 在 `pnpm check` 首位。
- 本地开发：`pnpm dev` 起 console 的 Vite（端口 5173），`/api`、`/readyz`、`/healthz` 代理到 `VITE_PROXY_TARGET`（默认 `http://127.0.0.1:8080`，`apps/console/vite.config.ts:7`）。
- 测试：`pnpm check` = gen:check + lint + lint:deps + typecheck + vitest；`pnpm e2e` = Playwright，默认 mock 模式（起 Vite、端口 4173），真实后端要 `E2E_BASE_URL` + `E2E_ADMIN_TOKEN`（`frontend/playwright.config.ts:39-43`）。
- 版本：Node 由 `frontend/.nvmrc`（24）、pnpm 由 `packageManager`（12.16.1）固定；`engines.node` 只是下限。

## 踩坑

- 没有链路页：`frontend/README.md` 的路由表已去掉 `/chains`（原先误列），自动访问由系统按落地维护（`node_access_landings` 落地行与内容 tag 路径，无 `chain_id`/`slot`），面板按节点详情展示路径。
- 跨 feature 复用要上移到 `shared/` 或 `packages/`；feature 之间只能从 `index.ts` 进出。

## 关键变更

- 前端随重构从零建立（`4775e9b`），边界规则与生成物检查一开始就纳入 `pnpm check`（`docs/REFACTOR.md:99-106`）。
