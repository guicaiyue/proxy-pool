import { cn } from '../lib/cn';

export type SpinnerSize = 'sm' | 'md' | 'lg';

const SIZE_CLASSES: Record<SpinnerSize, string> = {
  sm: 'size-3.5',
  md: 'size-4',
  lg: 'size-6',
};

export interface SpinnerProps {
  size?: SpinnerSize;
  /** Decorative by default; consumers (Button/LoadingState) expose status text. */
  className?: string;
}

export function Spinner({ size = 'md', className }: SpinnerProps) {
  return (
    <svg
      aria-hidden="true"
      viewBox="0 0 24 24"
      fill="none"
      className={cn('animate-spin shrink-0', SIZE_CLASSES[size], className)}
    >
      <circle cx="12" cy="12" r="9" stroke="currentColor" strokeOpacity="0.25" strokeWidth="3" />
      <path d="M21 12a9 9 0 0 0-9-9" stroke="currentColor" strokeWidth="3" strokeLinecap="round" />
    </svg>
  );
}

export interface LoadingStateProps {
  label?: string;
  className?: string;
  /** Center vertically in roughly a viewport-half area (for route-level loading). */
  fullPage?: boolean;
}

export function LoadingState({ label = '加载中…', className, fullPage = false }: LoadingStateProps) {
  return (
    <div
      role="status"
      className={cn(
        'flex items-center justify-center gap-2 p-6 text-sm text-text-muted',
        fullPage && 'min-h-[50vh]',
        className,
      )}
    >
      <Spinner />
      <span>{label}</span>
    </div>
  );
}
