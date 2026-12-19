import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const OverviewPage = lazyPage(() => import('../features/overview'), 'OverviewPage');

export const Route = createFileRoute('/_auth/')({
  component: OverviewPage,
});
