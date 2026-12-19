import { createFileRoute } from '@tanstack/react-router';
import { lazyPage } from '../app/lazy-page';

const SettingsPage = lazyPage(() => import('../features/settings'), 'SettingsPage');

export const Route = createFileRoute('/_auth/settings')({
  component: SettingsPage,
});
