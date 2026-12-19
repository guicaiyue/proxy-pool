import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const ChainsPage = lazyPage(() => import('../features/chains'), 'ChainsPage');

export const Route = createFileRoute('/_auth/chains')({
  component: ChainsPage,
});
