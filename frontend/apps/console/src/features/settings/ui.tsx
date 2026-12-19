import type { ButtonHTMLAttributes, ReactNode } from 'react';
import { cn } from '@proxy-pool/ui';

export const INPUT_CLASS =
  'w-full rounded-md border border-border bg-bg px-2.5 py-1.5 text-sm text-text placeholder:text-text-muted focus:border-primary focus:outline-none disabled:cursor-not-allowed disabled:opacity-50';

type ButtonVariant = 'primary' | 'secondary' | 'ghost';

const BUTTON_VARIANT: Record<ButtonVariant, string> = {
  primary: 'border-primary bg-primary text-primary-contrast hover:opacity-90',
  secondary: 'border-border bg-surface text-text hover:bg-surface-muted',
  ghost: 'border-transparent bg-transparent text-text-muted hover:bg-surface-muted hover:text-text',
};

export function Button({
  variant = 'secondary',
  type = 'button',
  className,
  ...rest
}: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: ButtonVariant }) {
  return (
    <button
      type={type}
      className={cn(
        'inline-flex items-center justify-center gap-1 rounded-md border px-3 py-1.5 text-sm font-medium transition-colors disabled:cursor-not-allowed disabled:opacity-50',
        BUTTON_VARIANT[variant],
        className,
      )}
      {...rest}
    />
  );
}

export function Banner({
  tone = 'info',
  children,
  actions,
}: {
  tone?: 'info' | 'success' | 'warning' | 'danger';
  children: ReactNode;
  actions?: ReactNode;
}) {
  const toneClass = {
    info: 'border-info/40 bg-info/10 text-info',
    success: 'border-success/40 bg-success/10 text-success',
    warning: 'border-warning/40 bg-warning/10 text-warning',
    danger: 'border-danger/40 bg-danger/10 text-danger',
  }[tone];
  return (
    <div
      role={tone === 'danger' ? 'alert' : 'status'}
      className={cn(
        'flex flex-wrap items-center justify-between gap-3 rounded-md border px-3 py-2 text-sm',
        toneClass,
      )}
    >
      <div className="min-w-0 flex-1">{children}</div>
      {actions ? <div className="flex shrink-0 items-center gap-2">{actions}</div> : null}
    </div>
  );
}
