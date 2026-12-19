import type { ReactNode } from 'react';
import { cn } from '../lib/cn';
import { formatJsonValue } from '../lib/json';
import { CopyButton } from './copy-button';

export interface JsonViewProps {
  /** Value to pretty-print; a JSON string is parsed and formatted, other strings stay verbatim. */
  value: unknown;
  maxHeight?: number | string;
  copyable?: boolean;
  /** Rendered instead of the JSON when `value` is undefined. */
  emptyText?: ReactNode;
  wrap?: boolean;
  className?: string;
  'aria-label'?: string;
}

/** Escaped JSON pretty-printer (no syntax highlighting dependency). */
export function JsonView({
  value,
  maxHeight,
  copyable = false,
  emptyText = '—',
  wrap = false,
  className,
  'aria-label': ariaLabel = 'JSON',
}: JsonViewProps) {
  if (value === undefined) {
    return <div className={cn('text-sm text-text-muted', className)}>{emptyText}</div>;
  }
  const text = formatJsonValue(value);
  return (
    <div className={cn('group relative', className)}>
      <pre
        aria-label={ariaLabel}
        style={maxHeight !== undefined ? { maxHeight } : undefined}
        className="m-0 overflow-auto rounded-md border border-border bg-surface p-3 font-mono text-xs leading-5 text-text"
      >
        <code className={wrap ? 'whitespace-pre-wrap break-words' : 'whitespace-pre'}>{text}</code>
      </pre>
      {copyable && (
        <CopyButton value={text} className="absolute right-1.5 top-1.5 bg-surface/80 backdrop-blur-sm" />
      )}
    </div>
  );
}
