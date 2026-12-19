import { createFileRoute, redirect } from '@tanstack/react-router';

// The former status page is merged into the overview; keep the route as a
// compatibility redirect so old links bookmarks/deep links keep working.
export const Route = createFileRoute('/_auth/status')({
  beforeLoad: () => {
    throw redirect({ to: '/', replace: true });
  },
});
