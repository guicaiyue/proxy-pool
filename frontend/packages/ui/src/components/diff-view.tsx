import type { ReactNode } from 'react';
import { cn } from '../lib/cn';
import { computeLineDiff, type DiffLine, type DiffLineType } from '../lib/diff';

export type { DiffLine, DiffLineType };

const TYPE_CLASSES: Record<DiffLineType, string> = {
  added: 'bg-success/10 text-success',
  removed: 'bg-danger/10 text-danger',
  context: 'text-text-muted',
  meta: 'text-info',
};

const TYPE_PREFIX: Record<DiffLineType, string> = {
  added: '+',
  removed: '-',
  context: ' ',
  meta: '',
};

export interface DiffViewProps {
  /** Pre-computed diff lines; takes precedence over before/after. */
  lines?: DiffLine[];
  before?: string;
  after?: string;
  className?: string;
  maxHeight?: number | string;
  emptyState?: ReactNode;
  'aria-label'?: string;
}

/**
 * Line diff view with added/removed row coloring. Either pass `lines`
 * (already classified) or `before`/`after` text and let `computeLineDiff`
 * produce the rows; no external diff dependency.
 */
export function DiffView({
  lines,
  before,
  after,
  className,
  maxHeight,
  emptyState = '无差异',
  'aria-label': ariaLabel = '差异',
}: DiffViewProps) {
  const rows = lines ?? computeLineDiff(before ?? '', after ?? '');
  return (
    <div
      role="group"
      aria-label={ariaLabel}
      style={maxHeight !== undefined ? { maxHeight } : undefined}
      className={cn(
        'overflow-auto rounded-md border border-border bg-surface py-1 font-mono text-xs leading-5',
        className,
      )}
    >
      {rows.length === 0 ? (
        <div className="px-3 py-2 text-text-muted">{emptyState}</div>
      ) : (
        rows.map((line, index) => (
          <div
            key={`${line.type}-${line.oldLine ?? ''}-${line.newLine ?? ''}-${index}`}
            data-diff-type={line.type}
            className={cn('flex items-start gap-2 whitespace-pre px-3 py-0.5', TYPE_CLASSES[line.type])}
          >
            <span aria-hidden="true" className="w-3 shrink-0 select-none text-center opacity-80">
              {TYPE_PREFIX[line.type]}
            </span>
            <span>{line.text}</span>
          </div>
        ))
      )}
    </div>
  );
}
