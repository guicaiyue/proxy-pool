import type { ButtonHTMLAttributes, ReactNode } from 'react';
import { cn } from '@proxy-pool/ui';

const BUTTON_VARIANTS = {
  primary: 'border-transparent bg-primary text-primary-contrast hover:opacity-90',
  secondary: 'border-border bg-surface text-text hover:bg-surface-muted',
  danger: 'border-danger/50 bg-surface text-danger hover:bg-danger/10',
  ghost: 'border-transparent text-text-muted hover:bg-surface-muted hover:text-text',
} as const;

export type ButtonVariant = keyof typeof BUTTON_VARIANTS;

export function Button({
  variant = 'secondary',
  className,
  type = 'button',
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: ButtonVariant }) {
  return (
    <button
      type={type}
      className={cn(
        'inline-flex items-center justify-center gap-1 rounded-md border px-2.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-primary disabled:cursor-not-allowed disabled:opacity-50',
        BUTTON_VARIANTS[variant],
        className,
      )}
      {...props}
    />
  );
}

const BADGE_TONES = {
  neutral: 'border-border bg-surface-muted text-text-muted',
  success: 'border-success/30 bg-success/10 text-success',
  warning: 'border-warning/30 bg-warning/10 text-warning',
  danger: 'border-danger/30 bg-danger/10 text-danger',
  info: 'border-info/30 bg-info/10 text-info',
} as const;

export type BadgeTone = keyof typeof BADGE_TONES;

export function Badge({
  tone = 'neutral',
  className,
  children,
}: {
  tone?: BadgeTone;
  className?: string;
  children: ReactNode;
}) {
  return (
    <span
      className={cn(
        'inline-flex items-center rounded-full border px-2 py-0.5 text-xs font-medium',
        BADGE_TONES[tone],
        className,
      )}
    >
      {children}
    </span>
  );
}

export function ErrorBanner({
  message,
  onDismiss,
  className,
}: {
  message: string | null;
  onDismiss?: () => void;
  className?: string;
}) {
  if (!message) return null;
  return (
    <div
      role="alert"
      className={cn(
        'flex items-start justify-between gap-3 rounded-md border border-danger/40 bg-danger/10 px-3 py-2 text-sm text-danger',
        className,
      )}
    >
      <span className="min-w-0 break-words">{message}</span>
      {onDismiss ? (
        <button
          type="button"
          onClick={onDismiss}
          aria-label="关闭错误提示"
          className="shrink-0 rounded px-1 text-xs font-medium underline underline-offset-2 hover:opacity-80"
        >
          关闭
        </button>
      ) : null}
    </div>
  );
}
