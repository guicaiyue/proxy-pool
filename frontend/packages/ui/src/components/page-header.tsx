import type { ReactNode } from 'react';
import { cn } from '../lib/cn';

export interface PageHeaderProps {
  title: ReactNode;
  description?: ReactNode;
  /** Right-aligned primary actions. */
  actions?: ReactNode;
  /** Small line above the title (breadcrumb / back link). */
  meta?: ReactNode;
  className?: string;
}

export function PageHeader({ title, description, actions, meta, className }: PageHeaderProps) {
  return (
    <header
      className={cn(
        'mb-5 flex flex-wrap items-start justify-between gap-3',
        className,
      )}
    >
      <div className="min-w-0">
        {meta && <div className="mb-1 text-xs text-text-muted">{meta}</div>}
        <h1 className="text-[26px] font-semibold leading-[1.2] tracking-[-0.02em] text-text">
          {title}
        </h1>
        {description && (
          <p className="mt-1 max-w-2xl text-[13px] text-text-muted">{description}</p>
        )}
      </div>
      {actions && <div className="flex shrink-0 flex-wrap items-center gap-2">{actions}</div>}
    </header>
  );
}
