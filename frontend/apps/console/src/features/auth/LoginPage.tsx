import { isApiError } from '@proxy-pool/api-client';
import { Button, Input } from '@proxy-pool/ui';
import { useSearch } from '@tanstack/react-router';
import { useState, type FormEvent } from 'react';
import { authStore } from '../../shared/auth/auth-store';
import { verifyToken } from '../../shared/auth/session';
import { safeRedirectTarget } from './redirect';

function BrandMark() {
  return (
    <span
      aria-hidden="true"
      className="relative inline-block size-[18px] shrink-0 rounded-[8px] bg-primary"
    >
      <span className="absolute inset-[5px] rounded-full bg-primary-contrast" />
    </span>
  );
}

function ProblemAlert({ error }: { error: unknown }) {
  if (isApiError(error)) {
    const meta = [
      `HTTP ${error.status}`,
      error.code ? `code: ${error.code}` : null,
      error.traceId ? `trace_id: ${error.traceId}` : null,
      error.problem?.instance ? `instance: ${error.problem.instance}` : null,
    ].filter((item): item is string => Boolean(item));
    return (
      <div
        role="alert"
        className="mt-4 rounded-[10px] border border-danger/40 bg-danger/10 p-3 text-xs"
      >
        <p className="font-medium text-danger-text">{error.title}</p>
        {error.detail ? <p className="mt-1 text-text">{error.detail}</p> : null}
        {error.errors && error.errors.length > 0 ? (
          <ul className="mt-1 list-disc space-y-0.5 pl-5 text-xs text-text">
            {error.errors.map((field, index) => (
              <li key={`${field.path ?? 'field'}-${index}`}>
                {field.path ? <span className="font-mono">{field.path}：</span> : null}
                {field.message}
              </li>
            ))}
          </ul>
        ) : null}
        {meta.length > 0 ? (
          <p className="mt-1 break-all font-mono text-[11px] text-text-muted">
            {meta.join(' · ')}
          </p>
        ) : null}
      </div>
    );
  }
  return (
    <div
      role="alert"
      className="mt-4 rounded-[10px] border border-danger/40 bg-danger/10 p-3 text-xs text-danger-text"
    >
      {error instanceof Error ? error.message : '校验失败'}
    </div>
  );
}

export interface LoginFormProps {
  /** Already-sanitized internal path to navigate to after the token verifies. */
  redirect: string;
  /** Test/integration hook; defaults to a full-page replace to `redirect`. */
  onAuthenticated?: (target: string) => void;
}

/**
 * Login flow: paste admin token -> GET /api/v1/auth/session -> store in memory
 * + sessionStorage -> navigate. The token is never written to the URL,
 * localStorage, cookies or console output.
 */
export function LoginForm({ redirect, onAuthenticated }: LoginFormProps) {
  const [token, setToken] = useState('');
  const [fieldError, setFieldError] = useState<string | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [submitting, setSubmitting] = useState(false);

  async function handleSubmit(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    const value = token.trim();
    if (!value) {
      setFieldError('请粘贴管理员 token');
      setError(null);
      return;
    }
    setSubmitting(true);
    setFieldError(null);
    setError(null);
    try {
      await verifyToken(value);
      authStore.setToken(value);
      setToken('');
      const target = safeRedirectTarget(redirect);
      if (onAuthenticated) {
        onAuthenticated(target);
      } else {
        window.location.replace(target);
      }
    } catch (err) {
      // RFC 9457 problem from the session endpoint; the token is not retained.
      setError(err);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="flex min-h-screen items-center justify-center bg-bg p-6 text-text">
      <div className="w-full max-w-[380px]">
        <div className="rounded-[14px] border border-border-strong bg-surface-muted p-6 shadow-[var(--pp-shadow-pop)]">
          <div className="flex items-center gap-2">
            <BrandMark />
            <span className="text-sm font-semibold tracking-tight">proxy-pool</span>
            <span className="ml-auto text-[11px] text-text-muted">control console</span>
          </div>
          <h1
            id="login-title"
            className="mt-4 text-[22px] font-semibold leading-tight tracking-[-0.02em]"
          >
            登录控制台
          </h1>
          <p className="mt-1 text-xs text-text-muted">输入管理员 token 进入控制面</p>
          <form
            noValidate
            onSubmit={(event) => void handleSubmit(event)}
            className="mt-5"
          >
            <label htmlFor="admin-token" className="block text-xs font-medium text-text-muted">
              管理员 token
            </label>
            <Input
              id="admin-token"
              name="token"
              type="password"
              autoComplete="off"
              autoCapitalize="off"
              autoCorrect="off"
              spellCheck={false}
              aria-describedby="admin-token-hint"
              aria-invalid={fieldError ? true : undefined}
              value={token}
              onChange={(event) => setToken(event.target.value)}
              disabled={submitting}
              className="mt-1.5 w-full font-mono text-xs"
              placeholder="粘贴 POOL_ADMIN_TOKEN"
            />
            <p id="admin-token-hint" className="mt-1.5 text-[11px] leading-relaxed text-text-muted">
              token 仅保存在内存与 sessionStorage，不写入 URL 或 localStorage。
            </p>
            {fieldError ? (
              <p role="alert" className="mt-3 text-xs text-danger-text">
                {fieldError}
              </p>
            ) : null}
            {error ? <ProblemAlert error={error} /> : null}
            <Button
              type="submit"
              fullWidth
              loading={submitting}
              loadingText="校验中…"
              className="mt-4"
            >
              登录
            </Button>
          </form>
          <p className="mt-3 text-[11px] leading-relaxed text-text-muted">
            无 cookie 或 CSRF 会话；每次请求使用 Authorization: Bearer。
          </p>
        </div>
      </div>
    </main>
  );
}

/**
 * /login route component. Reads `?redirect=` (an internal path only, never a
 * token) and hands it to the form after sanitizing.
 */
export function LoginPage() {
  const search = useSearch({ strict: false }) as { redirect?: string };
  return <LoginForm redirect={safeRedirectTarget(search.redirect)} />;
}
