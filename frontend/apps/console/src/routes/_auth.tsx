import { createFileRoute, redirect } from '@tanstack/react-router';
import { AuthLayout } from '../app/layout';
import { authStore } from '../shared/auth/auth-store';
import { authSessionQueryOptions } from '../shared/auth/queries';

export const Route = createFileRoute('/_auth')({
  beforeLoad: async ({ context, location }) => {
    if (!authStore.getToken()) {
      throw redirect({ to: '/login', search: { redirect: location.href } });
    }
    try {
      // Bearer session check: GET /api/v1/auth/session
      await context.queryClient.ensureQueryData(authSessionQueryOptions);
    } catch {
      authStore.clearToken();
      throw redirect({ to: '/login', search: { redirect: location.href } });
    }
  },
  component: AuthLayout,
});
