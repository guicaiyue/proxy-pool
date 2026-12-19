import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const EventsPage = lazyPage(() => import('../features/events'), 'EventsPage');

export const Route = createFileRoute('/_auth/events')({
  component: EventsPage,
});
