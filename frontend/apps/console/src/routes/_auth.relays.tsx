import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const RelaysPage = lazyPage(() => import('../features/relays'), 'RelaysPage');

export const Route = createFileRoute('/_auth/relays')({
  component: RelaysPage,
});
