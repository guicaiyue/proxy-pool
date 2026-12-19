import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const SourcesPage = lazyPage(() => import('../features/sources'), 'SourcesPage');

export const Route = createFileRoute('/_auth/sources/')({
  component: SourcesPage,
});
