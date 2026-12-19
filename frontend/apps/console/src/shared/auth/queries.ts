import { queryOptions } from '@tanstack/react-query';
import { fetchAuthSession, type AuthSession } from './session';

export const authSessionQueryKey = ['auth', 'session'] as const;

export const authSessionQueryOptions = queryOptions<AuthSession>({
  queryKey: authSessionQueryKey,
  queryFn: fetchAuthSession,
  staleTime: 30_000,
  retry: false,
});
