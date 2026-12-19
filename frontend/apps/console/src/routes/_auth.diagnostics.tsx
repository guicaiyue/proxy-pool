import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const DiagnosticsPage = lazyPage(() => import('../features/diagnostics'), 'DiagnosticsPage');

export const Route = createFileRoute('/_auth/diagnostics')({
  component: DiagnosticsPage,
});
