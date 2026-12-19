import { useId, type ReactNode } from 'react';
import { cn } from '../lib/cn';
import { IconButton } from './button';
import { ModalShell } from './modal-shell';

export type DrawerSide = 'left' | 'right';
export type DrawerSize = 'sm' | 'md' | 'lg' | 'xl' | 'full';

const SIZE_CLASSES: Record<DrawerSize, string> = {
  sm: 'w-80',
  md: 'w-[28rem]',
  lg: 'w-[36rem]',
  xl: 'w-[48rem]',
  full: 'w-full',
};

function CloseIcon() {
  return (
    <svg aria-hidden="true" viewBox="0 0 20 20" fill="none" className="size-4">
      <path d="M5 5l10 10M15 5L5 15" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
    </svg>
  );
}

export interface DrawerProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: ReactNode;
  description?: ReactNode;
  children?: ReactNode;
  footer?: ReactNode;
  side?: DrawerSide;
  size?: DrawerSize;
  closeOnOverlayClick?: boolean;
  hideCloseButton?: boolean;
  className?: string;
}

/**
 * Side panel for node/port/account detail drawers. Slides in from the edge,
 * full height, with the same focus/escape/overlay behavior as Dialog.
 */
export function Drawer({
  open,
  onOpenChange,
  title,
  description,
  children,
  footer,
  side = 'right',
  size = 'md',
  closeOnOverlayClick = true,
  hideCloseButton = false,
  className,
}: DrawerProps) {
  const baseId = useId();
  const titleId = `${baseId}-title`;
  const descriptionId = `${baseId}-description`;

  return (
    <ModalShell
      open={open}
      onClose={() => onOpenChange(false)}
      role="dialog"
      labelledBy={titleId}
      describedBy={description ? descriptionId : undefined}
      closeOnOverlayClick={closeOnOverlayClick}
      containerClassName={cn('flex', side === 'right' ? 'justify-end' : 'justify-start')}
      panelClassName={cn(
        'h-full max-w-full overflow-hidden bg-surface text-text shadow-xl',
        side === 'right' ? 'border-l border-border' : 'border-r border-border',
        SIZE_CLASSES[size],
        className,
      )}
    >
      <div className="flex items-start justify-between gap-4 border-b border-border px-5 py-4">
        <div className="min-w-0">
          <h2 id={titleId} className="text-base font-semibold text-text">
            {title}
          </h2>
          {description && (
            <p id={descriptionId} className="mt-1 text-sm text-text-muted">
              {description}
            </p>
          )}
        </div>
        {!hideCloseButton && (
          <IconButton label="关闭" size="sm" onClick={() => onOpenChange(false)}>
            <CloseIcon />
          </IconButton>
        )}
      </div>
      <div className="min-h-0 flex-1 overflow-y-auto px-5 py-4 text-sm">{children}</div>
      {footer && (
        <div className="flex flex-wrap items-center justify-end gap-2 border-t border-border px-5 py-3">
          {footer}
        </div>
      )}
    </ModalShell>
  );
}
