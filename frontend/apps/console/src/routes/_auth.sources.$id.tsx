import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const SourceDetailPage = lazyPage(() => import('../features/sources'), 'SourceDetailPage');

export const Route = createFileRoute('/_auth/sources/$id')({
  component: SourceDetailPage,
});
