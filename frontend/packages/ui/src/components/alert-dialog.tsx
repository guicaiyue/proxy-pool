import { useId, useRef, type ReactNode } from 'react';
import { cn } from '../lib/cn';
import { Button } from './button';
import { ModalShell } from './modal-shell';

export type AlertDialogVariant = 'default' | 'danger';

export interface AlertDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: ReactNode;
  description?: ReactNode;
  children?: ReactNode;
  confirmLabel?: ReactNode;
  cancelLabel?: ReactNode;
  onConfirm: () => void;
  onCancel?: () => void;
  variant?: AlertDialogVariant;
  loading?: boolean;
  /** Destructive dialogs default to false to avoid accidental dismissal. */
  closeOnOverlayClick?: boolean;
  className?: string;
}

/**
 * Modal confirmation prompt (role="alertdialog"). It does not close itself:
 * the caller's onConfirm/onCancel decide when to call onOpenChange(false),
 * which makes async work + `loading` straightforward.
 */
export function AlertDialog({
  open,
  onOpenChange,
  title,
  description,
  children,
  confirmLabel = '确认',
  cancelLabel = '取消',
  onConfirm,
  onCancel,
  variant = 'default',
  loading = false,
  closeOnOverlayClick = false,
  className,
}: AlertDialogProps) {
  const baseId = useId();
  const titleId = `${baseId}-title`;
  const descriptionId = `${baseId}-description`;
  const cancelRef = useRef<HTMLButtonElement | null>(null);

  function handleCancel(): void {
    if (loading) return;
    onCancel?.();
    onOpenChange(false);
  }

  return (
    <ModalShell
      open={open}
      onClose={() => {
        if (!loading) handleCancel();
      }}
      role="alertdialog"
      labelledBy={titleId}
      describedBy={description ? descriptionId : undefined}
      closeOnOverlayClick={closeOnOverlayClick}
      initialFocusRef={cancelRef}
      containerClassName="flex items-center justify-center p-4"
      panelClassName={cn(
        'w-full max-w-md overflow-hidden rounded-lg border border-border-strong bg-surface-muted text-text shadow-[var(--pp-shadow-pop)]',
        className,
      )}
    >
      <div className="px-5 py-4">
        <h2 id={titleId} className="text-base font-semibold text-text">
          {title}
        </h2>
        {description && (
          <p id={descriptionId} className="mt-2 text-sm text-text-muted">
            {description}
          </p>
        )}
        {children && <div className="mt-3 text-sm">{children}</div>}
      </div>
      <div className="flex flex-wrap items-center justify-end gap-2 border-t border-border px-5 py-3">
        <Button ref={cancelRef} variant="outline" onClick={handleCancel} disabled={loading}>
          {cancelLabel}
        </Button>
        <Button
          variant={variant === 'danger' ? 'danger' : 'primary'}
          onClick={onConfirm}
          loading={loading}
        >
          {confirmLabel}
        </Button>
      </div>
    </ModalShell>
  );
}
