import { useState, type Key, type ReactNode, type UIEvent } from 'react';
import { cn } from '../lib/cn';

export interface VirtualListProps<T> {
  items: readonly T[];
  /** Fixed row height in px (variable-height rows are not supported). */
  itemHeight: number;
  /** Viewport height in px. */
  height?: number;
  renderItem: (item: T, index: number) => ReactNode;
  getKey?: (item: T, index: number) => Key;
  overscan?: number;
  className?: string;
  itemClassName?: string;
  empty?: ReactNode;
  'aria-label'?: string;
}

/**
 * Fixed-row-height windowing list (no external virtualizer dependency).
 * Only rows intersecting the viewport (+overscan) are rendered.
 */
export function VirtualList<T>({
  items,
  itemHeight,
  height = 400,
  renderItem,
  getKey,
  overscan = 4,
  className,
  itemClassName,
  empty,
  'aria-label': ariaLabel,
}: VirtualListProps<T>) {
  const [scrollTop, setScrollTop] = useState(0);

  if (items.length === 0) {
    return (
      <div
        className={cn('overflow-auto', className)}
        style={{ height }}
        aria-label={ariaLabel}
        tabIndex={ariaLabel ? 0 : undefined}
      >
        {empty ?? null}
      </div>
    );
  }

  const totalHeight = items.length * itemHeight;
  const start = Math.max(0, Math.floor(scrollTop / itemHeight) - overscan);
  const visibleCount = Math.ceil(height / itemHeight) + overscan * 2;
  const end = Math.min(items.length, start + visibleCount);
  const visible = items.slice(start, end);

  function handleScroll(event: UIEvent<HTMLDivElement>): void {
    setScrollTop(event.currentTarget.scrollTop);
  }

  return (
    <div
      className={cn('overflow-auto', className)}
      style={{ height }}
      onScroll={handleScroll}
      aria-label={ariaLabel}
      tabIndex={ariaLabel ? 0 : undefined}
    >
      <div style={{ height: totalHeight, position: 'relative' }}>
        <div style={{ position: 'absolute', top: start * itemHeight, left: 0, right: 0 }}>
          {visible.map((item, offset) => {
            const index = start + offset;
            return (
              <div
                key={getKey ? getKey(item, index) : index}
                className={itemClassName}
                style={{ height: itemHeight }}
              >
                {renderItem(item, index)}
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
