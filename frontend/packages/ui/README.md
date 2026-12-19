# @proxy-pool/ui

Lightweight React 19 component library for the proxy-pool console.
Tailwind v4 + existing `--pp-color-*` design tokens + `clsx`/`tailwind-merge`;
no heavy component library and no runtime dependency beyond `clsx`,
`tailwind-merge` and React. Primitives are native accessible React wrappers
(no Radix packages are installed in the workspace lockfile).

## Usage

```tsx
import {
  Button, CopyButton, DataTable, Dialog, FormField, Input, StatusBadge,
} from '@proxy-pool/ui';
```

Everything public is re-exported from `src/index.ts` with TypeScript types.
Import `@proxy-pool/ui/theme.css` once from the app stylesheet (console already
does); Tailwind scans `packages/ui/src` via `@source` there.

## Theme tokens

- `--pp-color-bg`, `--pp-color-surface`, `--pp-color-surface-muted`,
  `--pp-color-border`, `--pp-color-border-strong`, `--pp-color-text`,
  `--pp-color-text-muted`, `--pp-color-primary`, `--pp-color-primary-contrast`,
  `--pp-color-success`, `--pp-color-warning`, `--pp-color-danger`,
  `--pp-color-danger-contrast`, `--pp-color-info`, `--pp-color-overlay`.
- Tailwind utilities: `bg-bg`, `bg-surface`, `bg-surface-muted`, `border-border`,
  `text-text`, `text-text-muted`, `bg-primary`, `text-primary-contrast`,
  `text-success/warning/danger/info`, `bg-danger`, `text-danger-contrast`,
  `bg-overlay`.
- Dark is the default (`:root`). `prefers-color-scheme: light` flips to light;
  `data-theme="light"` / `data-theme="dark"` on `<html>` forces a theme.

## Components

| Group | Exports |
| --- | --- |
| Actions | `Button` (`variant`: primary/secondary/outline/ghost/danger, `size`: sm/md/lg, `loading`, `loadingText`, `fullWidth`), `IconButton` (`label` required), `CopyButton` (clipboard API → hidden textarea/execCommand fallback + success/failure hint), `ConfirmDialog` (async `onConfirm` + loading + error hook) |
| Forms | `Input` / `Textarea` (`invalid`), `Select` (native `<select>`, `options` or children, `placeholder`, `invalid`), `Checkbox` (`label`, `description`, `indeterminate`, `invalid`), `Switch` (`label`, `description`, `onCheckedChange`), `FormField` (`label`, `htmlFor`, `hint`, `error`, `required`) |
| Status | `Badge` (`tone`, `variant`: soft/solid/outline, `dot`), `StatusBadge` (`status`: healthy/degraded/down/unknown or generic `tone`, optional `label`) |
| Overlays | `Dialog` (controlled `open`/`onOpenChange`, `title`, `description`, `footer`, `size`), `AlertDialog` (destructive confirm, cancel focused initially, does not auto-close), `Drawer` (`side`, `size`), `Tooltip` (`content`, `side`, `delayMs`) |
| Navigation | `Tabs` / `TabsList` / `TabsTrigger` / `TabsContent` (controlled or uncontrolled, arrow/Home/End keyboard nav) |
| Layout | `PageHeader`, `Toolbar` / `ToolbarGroup` / `ToolbarSpacer`, `EmptyState`, `Skeleton` (`lines`), `Spinner`, `LoadingState` |
| Data | `DataTable` (columns/rows or raw children, `loading`, `empty`, `onRowClick`, `stickyHeader`, `dense`; sorting/row actions stay with the caller), `VirtualList` (fixed row height windowing), `LogViewer` (plain text, level colors, caller-controlled `autoScroll`/`paused`), `CodeBlock`, `JsonView`, `DiffView` (added/removed coloring) |
| Helpers | `cn`, `copyText`, `legacyCopy`, `computeLineDiff`, `detectLogLevel`, `stripAnsi` |

### Overlay notes

`Dialog`, `AlertDialog` and `Drawer` are controlled components. They render in a
portal, use `role="dialog"`/`role="alertdialog"` + `aria-modal`, trap Tab,
close on Escape, close on overlay click when `closeOnOverlayClick` is true, lock
body scroll (reference-counted) and restore focus to the trigger on close.
`ConfirmDialog` closes itself after its async `onConfirm` resolves and forwards
rejections to `onError` while staying open. `AlertDialog`/`ConfirmDialog` never
close on overlay click by default.

### Data display notes

- `DataTable` does not sort. Pass sort controls in `header` / header click
  handlers owned by the caller, or supply `children` for a fully custom table.
- `VirtualList` assumes a fixed `itemHeight` (px); only the visible window plus
  `overscan` rows are rendered.
- `LogViewer` renders lines as React text (escaped), strips ANSI escapes and
  auto-detects `error|warn|debug|info` when `level` is omitted. It scrolls to the
  bottom only while `autoScroll` is true and `paused` is false.
- `CodeBlock`/`JsonView` are plain `<pre>` blocks (no syntax-highlight bundle);
  all text goes through React escaping. `JsonView` parses JSON strings, handles
  circular/BigInt values and shows `emptyText` for `undefined`.
- `DiffView` accepts pre-computed `lines` or `before`/`after` (LCS in
  `computeLineDiff`; very large inputs degrade to all-removed + all-added).

## Tests

```bash
pnpm --filter @proxy-pool/ui test:run   # 10 files / 58 tests (Vitest + RTL/jsdom)
pnpm --filter @proxy-pool/ui typecheck  # tsc --noEmit
pnpm exec eslint packages/ui            # workspace ESLint rules
```

`vitest.config.ts` is self-contained (jsdom, `src/test/setup.ts` with
`@testing-library/jest-dom`, `clearMocks/restoreMocks/mockReset`) and pins
`NODE_ENV=test` because some shells export `NODE_ENV=production`, which strips
`React.act` from React's production build.
