import { isApiError } from '@proxy-pool/api-client';
import { cn } from '@proxy-pool/ui';
import type { ReactNode } from 'react';
import type { Tone } from './model';

const TONE_CLASSES: Record<Tone, string> = {
  neutral: 'border-border bg-surface-muted text-text-muted',
  success: 'border-success/30 bg-success/10 text-success',
  warning: 'border-warning/30 bg-warning/10 text-warning',
  danger: 'border-danger/30 bg-danger/10 text-danger',
  info: 'border-info/30 bg-info/10 text-info',
};

export function Badge({ tone = 'neutral', children }: { tone?: Tone; children: ReactNode }) {
  return (
    <span
      className={cn(
        'inline-flex items-center rounded-sm border px-1.5 py-0.5 text-xs font-medium',
        TONE_CLASSES[tone],
      )}
    >
      {children}
    </span>
  );
}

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
    <section
      className={cn('rounded-lg border border-border bg-surface p-4 shadow-sm', className)}
    >
      <div className="mb-3 flex items-center justify-between gap-3">
        <h2 className="text-sm font-semibold text-text">{title}</h2>
        {actions}
      </div>
      {children}
    </section>
  );
}

export function LoadingLine({ label = '加载中…' }: { label?: string }) {
  return (
    <p role="status" className="text-sm text-text-muted">
      {label}
    </p>
  );
}

export function EmptyLine({ children }: { children: ReactNode }) {
  return <p className="text-sm text-text-muted">{children}</p>;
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
    <div className="grid grid-cols-[minmax(5.5rem,auto)_1fr] gap-x-3 gap-y-1.5 text-sm">
      <dt className="text-text-muted">{label}</dt>
      <dd className={cn('min-w-0 break-words text-text', mono && 'font-mono text-xs leading-5')}>
        {children}
      </dd>
    </div>
  );
}

export function ProblemAlert({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}) {
  if (isApiError(error)) {
    const meta = [
      `HTTP ${error.status}`,
      error.code ? `code: ${error.code}` : null,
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
            <button
              type="button"
              onClick={onRetry}
              className="shrink-0 rounded-md border border-border bg-surface px-2.5 py-1 text-xs text-text hover:bg-surface-muted"
            >
              重试
            </button>
          ) : null}
        </div>
      </div>
    );
  }
  return (
    <div role="alert" className="rounded-md border border-danger/40 bg-danger/5 p-3 text-sm text-danger">
      {error instanceof Error ? error.message : '请求失败'}
    </div>
  );
}
