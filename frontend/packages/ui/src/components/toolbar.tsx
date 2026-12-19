import type { HTMLAttributes, ReactNode } from 'react';
import { cn } from '../lib/cn';

export interface ToolbarProps extends HTMLAttributes<HTMLDivElement> {
  /** Accessible name for the toolbar landmark (role="toolbar"). */
  label?: string;
  children: ReactNode;
}

export function Toolbar({ label, className, children, ...rest }: ToolbarProps) {
  return (
    <div
      role="toolbar"
      aria-label={label}
      className={cn('flex flex-wrap items-center gap-2', className)}
      {...rest}
    >
      {children}
    </div>
  );
}

export interface ToolbarGroupProps extends HTMLAttributes<HTMLDivElement> {
  children: ReactNode;
}

export function ToolbarGroup({ className, children, ...rest }: ToolbarGroupProps) {
  return (
    <div className={cn('flex flex-wrap items-center gap-2', className)} {...rest}>
      {children}
    </div>
  );
}

/** Pushes subsequent toolbar items to the far end. */
export function ToolbarSpacer() {
  return <div aria-hidden="true" className="flex-1" />;
}
