import { useCallback, useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { createPortal } from 'react-dom';
import { cn } from '../lib/cn';

export type TooltipSide = 'top' | 'bottom' | 'left' | 'right';

export interface TooltipProps {
  content: ReactNode;
  children: ReactNode;
  side?: TooltipSide;
  /** Hover/focus delay before opening; 0 opens synchronously. */
  delayMs?: number;
  className?: string;
}

interface Coords {
  left: number;
  top: number;
  transform: string;
}

function place(rect: DOMRect, side: TooltipSide): Coords {
  switch (side) {
    case 'top':
      return { left: rect.left + rect.width / 2, top: rect.top - 6, transform: 'translate(-50%, -100%)' };
    case 'bottom':
      return { left: rect.left + rect.width / 2, top: rect.bottom + 6, transform: 'translate(-50%, 0)' };
    case 'left':
      return { left: rect.left - 6, top: rect.top + rect.height / 2, transform: 'translate(-100%, -50%)' };
    case 'right':
    default:
      return { left: rect.right + 6, top: rect.top + rect.height / 2, transform: 'translate(0, -50%)' };
  }
}

/**
 * Lightweight hover/focus tooltip rendered in a portal with fixed positioning.
 * `children` are wrapped in an inline span that owns the hover/focus events.
 */
export function Tooltip({ content, children, side = 'top', delayMs = 150, className }: TooltipProps) {
  const tooltipId = useId();
  const triggerRef = useRef<HTMLSpanElement | null>(null);
  const timerRef = useRef<number | undefined>(undefined);
  const [open, setOpen] = useState(false);
  const [coords, setCoords] = useState<Coords>({ left: 0, top: 0, transform: '' });

  const clearTimer = useCallback(() => {
    if (timerRef.current !== undefined) {
      window.clearTimeout(timerRef.current);
      timerRef.current = undefined;
    }
  }, []);

  const show = useCallback(() => {
    clearTimer();
    const reveal = () => {
      const node = triggerRef.current;
      if (node) setCoords(place(node.getBoundingClientRect(), side));
      setOpen(true);
    };
    if (delayMs <= 0) reveal();
    else {
      timerRef.current = window.setTimeout(reveal, delayMs);
    }
  }, [clearTimer, delayMs, side]);

  const hide = useCallback(() => {
    clearTimer();
    setOpen(false);
  }, [clearTimer]);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setOpen(false);
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [open]);

  useEffect(() => clearTimer, [clearTimer]);

  return (
    <>
      <span
        ref={triggerRef}
        className={cn('inline-flex', className)}
        aria-describedby={open ? tooltipId : undefined}
        onMouseEnter={show}
        onMouseLeave={hide}
        onFocus={show}
        onBlur={(event) => {
          if (!event.currentTarget.contains(event.relatedTarget as Node | null)) hide();
        }}
      >
        {children}
      </span>
      {open &&
        typeof document !== 'undefined' &&
        createPortal(
          <div
            id={tooltipId}
            role="tooltip"
            className="pointer-events-none fixed z-50 max-w-xs rounded-md border border-border-strong bg-surface-muted px-2 py-1 text-xs text-text shadow-[var(--pp-shadow-pop)]"
            style={{ left: coords.left, top: coords.top, transform: coords.transform }}
          >
            {content}
          </div>,
          document.body,
        )}
    </>
  );
}
