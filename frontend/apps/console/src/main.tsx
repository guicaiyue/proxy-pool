import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { Providers } from './app/providers';
import { router } from './app/router';
import { authStore } from './shared/auth/auth-store';
import { streamManager } from './shared/realtime';
import './styles/index.css';

// Unauthorized (401 from API or SSE): stop streams, drop token, go to /login.
authStore.setUnauthorizedHandler(() => {
  streamManager.stopAll();
  if (router.state.location.pathname !== '/login') {
    void router.navigate({ to: '/login' });
  }
});

const container = document.getElementById('root');
if (!container) {
  throw new Error('#root element not found');
}

createRoot(container).render(
  <StrictMode>
    <Providers />
  </StrictMode>,
);
