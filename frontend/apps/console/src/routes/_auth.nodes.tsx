import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const NodesPage = lazyPage(() => import('../features/nodes'), 'NodesPage');

export const Route = createFileRoute('/_auth/nodes')({
  component: NodesPage,
});
