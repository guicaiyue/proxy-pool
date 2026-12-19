import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const ApiPage = lazyPage(() => import('../features/api-access'), 'ApiPage');

export const Route = createFileRoute('/_auth/api')({
  component: ApiPage,
});
