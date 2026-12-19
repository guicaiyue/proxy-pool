import { lazy, Suspense, type ComponentType, type ReactElement } from 'react';

/**
 * Route-level code splitting helper: lazily loads a named export from a feature
 * `index.ts` and renders a suspense fallback while the chunk loads.
 */
export function lazyPage(
  loader: () => Promise<object>,
  exportName: string,
): () => ReactElement {
  const LazyComponent = lazy(async () => {
    const module = (await loader()) as Record<string, unknown>;
    const component = module[exportName];
    if (typeof component !== 'function') {
      throw new Error(`lazyPage: module has no component export "${exportName}"`);
    }
    return { default: component as ComponentType };
  });

  return function LazyRoutePage(): ReactElement {
    return (
      <Suspense
        fallback={
          <div role="status" className="p-6 text-sm text-text-muted">
            加载中…
          </div>
        }
      >
        <LazyComponent />
      </Suspense>
    );
  };
}
