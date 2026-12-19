import { QueryClient } from '@tanstack/react-query';
import { isApiError } from '@proxy-pool/api-client';

/**
 * Server state lives in TanStack Query. Query keys/mutations are owned by each
 * feature; this instance only sets shared defaults.
 */
export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 5_000,
      refetchOnWindowFocus: false,
      retry: (failureCount, error) => {
        if (isApiError(error) && error.status < 500) return false;
        return failureCount < 1;
      },
    },
    mutations: {
      retry: false,
    },
  },
});
