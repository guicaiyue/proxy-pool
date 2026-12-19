import type { QueryClient } from '@tanstack/react-query';

/** Router context injected by app/router.tsx; route files use `context.queryClient`. */
export interface RouterContext {
  queryClient: QueryClient;
}
