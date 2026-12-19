import type { ReactNode } from 'react';
import { isApiError } from '@proxy-pool/api-client';
import { Button, cn } from '@proxy-pool/ui';

export function Card({
  title,
  actions,
  children,
  className,
}: {
  title: string;
  actions?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={cn('rounded-lg border border-border bg-surface p-4 shadow-sm', className)}>
      <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
        <h2 className="text-sm font-semibold text-text">{title}</h2>
        {actions}
      </div>
      {children}
    </section>
  );
}

export function KeyValue({
  label,
  children,
  mono = false,
}: {
  label: string;
  children: ReactNode;
  mono?: boolean;
}) {
  return (
    <div className="grid grid-cols-[minmax(6rem,auto)_1fr] gap-x-3 gap-y-1.5 text-sm">
      <dt className="text-text-muted">{label}</dt>
      <dd className={cn('min-w-0 break-words text-text', mono && 'font-mono text-xs leading-5')}>
        {children}
      </dd>
    </div>
  );
}

export function ErrorAlert({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}) {
  if (!isApiError(error)) {
    return (
      <div
        role="alert"
        className="rounded-md border border-danger/40 bg-danger/5 p-3 text-sm text-danger"
      >
        <div className="flex items-start justify-between gap-3">
          <p>{error instanceof Error ? error.message : '请求失败'}</p>
          {onRetry ? (
            <Button size="sm" variant="outline" onClick={onRetry}>
              重试
            </Button>
          ) : null}
        </div>
      </div>
    );
  }
  const meta = [
    `HTTP ${error.status}`,
    `code: ${error.code}`,
    error.traceId ? `trace_id: ${error.traceId}` : null,
    error.problem?.instance ? `instance: ${error.problem.instance}` : null,
  ].filter((item): item is string => Boolean(item));
  return (
    <div role="alert" className="rounded-md border border-danger/40 bg-danger/5 p-3 text-sm">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <p className="font-medium text-danger">{error.title}</p>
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
        {onRetry ? (
          <Button size="sm" variant="outline" onClick={onRetry}>
            重试
          </Button>
        ) : null}
      </div>
    </div>
  );
}
