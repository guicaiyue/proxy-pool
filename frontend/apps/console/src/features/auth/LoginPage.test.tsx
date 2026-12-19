import './test-env';
import { fixtures, mockHttp } from '@proxy-pool/api-client/mocks';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AUTH_STORAGE_KEY, authStore } from '../../shared/auth/auth-store';
import { server } from '../../shared/test-utils/server';
import { LoginForm } from './LoginPage';
import { safeRedirectTarget } from './redirect';

describe('LoginForm', () => {
  beforeEach(() => {
    authStore.reset();
    sessionStorage.clear();
    localStorage.clear();
  });

  afterEach(() => {
    cleanup();
  });

  it('shows the RFC 9457 problem and keeps no token when the session probe returns 401', async () => {
    server.use(
      mockHttp.get('/api/v1/auth/session', ({ response }) =>
        response(401).json(fixtures.problem),
      ),
    );
    const user = userEvent.setup();
    render(<LoginForm redirect="/" onAuthenticated={vi.fn()} />);

    await user.type(screen.getByLabelText('管理员 token'), 'wrong-token');
    await user.click(screen.getByRole('button', { name: '登录' }));

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Unauthenticated');
    expect(alert).toHaveTextContent('missing or invalid bearer token');
    expect(alert).toHaveTextContent('unauthenticated');
    expect(alert).toHaveTextContent('mock-trace-0001');
    expect(authStore.getToken()).toBeNull();
    expect(sessionStorage.getItem(AUTH_STORAGE_KEY)).toBeNull();
  });

  it('verifies the token, stores it in memory + sessionStorage and redirects to an internal path', async () => {
    const onAuthenticated = vi.fn();
    const user = userEvent.setup();
    render(<LoginForm redirect="/status?section=engine" onAuthenticated={onAuthenticated} />);

    const input = screen.getByLabelText('管理员 token');
    expect(input).toHaveAttribute('type', 'password');
    await user.type(input, '  secret-admin-token  ');
    await user.click(screen.getByRole('button', { name: '登录' }));

    await waitFor(() => {
      expect(onAuthenticated).toHaveBeenCalledWith('/status?section=engine');
    });
    expect(authStore.getToken()).toBe('secret-admin-token');
    expect(sessionStorage.getItem(AUTH_STORAGE_KEY)).toBe('secret-admin-token');
    expect(localStorage.length).toBe(0);
  });
});

describe('safeRedirectTarget', () => {
  it('accepts only internal console paths', () => {
    expect(safeRedirectTarget(undefined)).toBe('/');
    expect(safeRedirectTarget('/status?tab=engine')).toBe('/status?tab=engine');
    expect(safeRedirectTarget('//evil.example')).toBe('/');
    expect(safeRedirectTarget('https://evil.example')).toBe('/');
    expect(safeRedirectTarget('/\\evil.example')).toBe('/');
    expect(safeRedirectTarget('/login?redirect=/x')).toBe('/');
    expect(safeRedirectTarget('/\nstatus')).toBe('/');
  });
});
