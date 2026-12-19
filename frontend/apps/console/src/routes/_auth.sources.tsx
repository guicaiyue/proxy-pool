import { Outlet, createFileRoute } from '@tanstack/react-router';

/** Layout route for /sources and /sources/$id: renders the matched child page. */
export const Route = createFileRoute('/_auth/sources')({
  component: SourcesRouteLayout,
});

function SourcesRouteLayout() {
  return <Outlet />;
}
