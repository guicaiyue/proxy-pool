import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const PortsPage = lazyPage(() => import('../features/ports'), 'PortsPage');

export const Route = createFileRoute('/_auth/ports')({
  component: PortsPage,
});
