import type { HTMLAttributes, Key, ReactNode } from 'react';
import { cn } from '../lib/cn';
import { Skeleton } from './skeleton';

type Align = 'left' | 'center' | 'right';

const ALIGN_CLASSES: Record<Align, string> = {
  left: 'text-left',
  center: 'text-center',
  right: 'text-right',
};

export interface DataTableColumn<T> {
  key: string;
  header: ReactNode;
  /** Render a cell; defaults to reading `row[key]` when omitted. */
  cell?: (row: T, rowIndex: number) => ReactNode;
  className?: string;
  headerClassName?: string;
  align?: Align;
  width?: string | number;
}

export interface DataTableProps<T> extends Omit<HTMLAttributes<HTMLDivElement>, 'children'> {
  columns?: DataTableColumn<T>[];
  rows?: T[];
  getRowKey?: (row: T, index: number) => Key;
  caption?: ReactNode;
  /** Shown when there are no rows (default: 暂无数据). */
  empty?: ReactNode;
  loading?: boolean;
  loadingRows?: number;
  /** Row actions/sorting stay with the caller: headers can be any ReactNode. */
  onRowClick?: (row: T, index: number) => void;
  rowClassName?: (row: T, index: number) => string | undefined;
  stickyHeader?: boolean;
  dense?: boolean;
  /** Extra class names for the inner <table>. */
  tableClassName?: string;
  /** Escape hatch: provide raw <thead>/<tbody> instead of columns/rows. */
  children?: ReactNode;
  'aria-label'?: string;
}

/**
 * Headless-leaning table shell: styling, loading skeleton, empty row and
 * optional row-click; sorting/row actions are rendered by the caller (e.g. in
 * header/cell render props or via children).
 */
export function DataTable<T>({
  columns,
  rows,
  getRowKey,
  caption,
  empty,
  loading = false,
  loadingRows = 5,
  onRowClick,
  rowClassName,
  stickyHeader = false,
  dense = false,
  children,
  className,
  tableClassName,
  ...rest
}: DataTableProps<T>) {
  const cellPadding = dense ? 'px-3 py-1.5' : 'px-3 py-3';
  const headerPadding = dense ? 'px-3 py-1.5' : 'h-10 px-3';

  if (children !== undefined) {
    return (
      <div className={cn('overflow-auto rounded-lg border border-border bg-surface', className)} {...rest}>
        <table className={cn('w-full border-collapse text-[13px]', tableClassName)}>
          {caption && <caption className="px-3 py-2 text-left text-xs text-text-muted">{caption}</caption>}
          {children}
        </table>
      </div>
    );
  }

  const cols = columns ?? [];
  const data = rows ?? [];

  return (
    <div className={cn('overflow-auto rounded-lg border border-border bg-surface', className)} {...rest}>
      <table className={cn('w-full border-collapse text-[13px]', tableClassName)}>
        {caption && <caption className="px-3 py-2 text-left text-xs text-text-muted">{caption}</caption>}
        <thead className={cn('bg-surface-muted text-xs text-text-muted', stickyHeader && 'sticky top-0 z-10')}>
          <tr>
            {cols.map((column) => (
              <th
                key={column.key}
                scope="col"
                style={column.width !== undefined ? { width: column.width } : undefined}
                className={cn(
                  headerPadding,
                  'font-medium',
                  ALIGN_CLASSES[column.align ?? 'left'],
                  column.headerClassName,
                )}
              >
                {column.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {loading
            ? Array.from({ length: loadingRows }, (_, rowIndex) => (
                <tr key={`skeleton-${rowIndex}`} className="border-t border-border">
                  {cols.map((column) => (
                    <td key={column.key} className={cn(cellPadding, ALIGN_CLASSES[column.align ?? 'left'])}>
                      <Skeleton className="h-4 w-full" />
                    </td>
                  ))}
                </tr>
              ))
            : data.length === 0
              ? (
                  <tr className="border-t border-border">
                    <td
                      colSpan={Math.max(cols.length, 1)}
                      className="px-3 py-10 text-center text-sm text-text-muted"
                    >
                      {empty ?? '暂无数据'}
                    </td>
                  </tr>
                )
              : data.map((row, rowIndex) => (
                  <tr
                    key={getRowKey ? getRowKey(row, rowIndex) : rowIndex}
                    className={cn(
                      'border-t border-border align-middle text-text',
                      onRowClick && 'cursor-pointer hover:bg-hover',
                      rowClassName?.(row, rowIndex),
                    )}
                    onClick={onRowClick ? () => onRowClick(row, rowIndex) : undefined}
                    onKeyDown={
                      onRowClick
                        ? (event) => {
                            if (event.key === 'Enter' || event.key === ' ') {
                              event.preventDefault();
                              onRowClick(row, rowIndex);
                            }
                          }
                        : undefined
                    }
                    tabIndex={onRowClick ? 0 : undefined}
                  >
                    {cols.map((column) => {
                      const value = column.cell
                        ? column.cell(row, rowIndex)
                        : ((row as Record<string, unknown>)[column.key] as ReactNode);
                      return (
                        <td
                          key={column.key}
                          className={cn(cellPadding, ALIGN_CLASSES[column.align ?? 'left'], column.className)}
                        >
                          {value}
                        </td>
                      );
                    })}
                  </tr>
                ))}
        </tbody>
      </table>
    </div>
  );
}
