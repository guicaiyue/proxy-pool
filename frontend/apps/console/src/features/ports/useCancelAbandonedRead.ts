import { useEffect } from 'react';
import { useQueryClient } from '@tanstack/react-query';

/**
 * Cancel an in-flight read once this observer unmounts and no other observer
 * is left listening to the same query.
 *
 * A first read has no cached data yet, so TanStack Query would make a later
 * mount join the old in-flight request instead of starting a new one. If the
 * page was left (unobserved) while the server state changed, that old response
 * would land last and win. Cancelling it aborts the HTTP request through the
 * query signal and reverts the query to idle; the next mount then reads fresh
 * data.
 *
 * The microtask runs after TanStack Query has detached this observer, so a
 * shared query that still has another active observer (for example candidates
 * observed by both the accounts and candidates drawers) keeps its request.
 */
export function useCancelAbandonedRead(queryKey: readonly unknown[]): void {
  const queryClient = useQueryClient();
  // Serialize so a freshly allocated key array with the same entries does not
  // re-run the cleanup on every render; a real key change still cancels the
  // previous key's abandoned read.
  const serializedKey = JSON.stringify(queryKey);

  useEffect(() => {
    const key = JSON.parse(serializedKey) as readonly unknown[];
    return () => {
      queueMicrotask(() => {
        const query = queryClient
          .getQueryCache()
          .find({ queryKey: key, exact: true });
        if (!query || query.getObserversCount() > 0) return;
        if (query.state.fetchStatus !== 'fetching') return;
        void queryClient.cancelQueries({ queryKey: key, exact: true });
        void queryClient.invalidateQueries({
          queryKey: key,
          exact: true,
          refetchType: 'none',
        });
      });
    };
  }, [queryClient, serializedKey]);
}
