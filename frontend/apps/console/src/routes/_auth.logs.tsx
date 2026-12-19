import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const LogsPage = lazyPage(() => import('../features/logs'), 'LogsPage');

export const Route = createFileRoute('/_auth/logs')({
  component: LogsPage,
});
