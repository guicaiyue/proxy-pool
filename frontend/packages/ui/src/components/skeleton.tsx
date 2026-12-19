import type { HTMLAttributes } from 'react';
import { cn } from '../lib/cn';

export interface SkeletonProps extends HTMLAttributes<HTMLDivElement> {
  /** Render N stacked text-like bars instead of a single block. */
  lines?: number;
}

export function Skeleton({ lines = 1, className, ...rest }: SkeletonProps) {
  if (lines <= 1) {
    return <div aria-hidden="true" className={cn('animate-pulse rounded-md bg-surface-muted', className)} {...rest} />;
  }
  return (
    <div aria-hidden="true" className={cn('flex flex-col gap-2', className)} {...rest}>
      {Array.from({ length: lines }, (_, index) => (
        <div
          key={index}
          className={cn('h-3 animate-pulse rounded bg-surface-muted', index === lines - 1 && 'w-3/4')}
        />
      ))}
    </div>
  );
}
