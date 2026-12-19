import { useState, type ReactNode } from 'react';
import { AlertDialog, type AlertDialogVariant } from './alert-dialog';

export interface ConfirmDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: ReactNode;
  description?: ReactNode;
  children?: ReactNode;
  confirmLabel?: ReactNode;
  cancelLabel?: ReactNode;
  /** May be async: the dialog shows a spinner and closes when it resolves. */
  onConfirm: () => void | Promise<void>;
  onCancel?: () => void;
  onError?: (error: unknown) => void;
  variant?: AlertDialogVariant;
  closeOnOverlayClick?: boolean;
  className?: string;
}

/**
 * ConfirmDialog = AlertDialog + async confirm handling. It closes itself once
 * `onConfirm` resolves; a rejection keeps the dialog open and forwards the
 * error to `onError` (or console.error).
 */
export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  description,
  children,
  confirmLabel = '确认',
  cancelLabel = '取消',
  onConfirm,
  onCancel,
  onError,
  variant = 'default',
  closeOnOverlayClick = false,
  className,
}: ConfirmDialogProps) {
  const [busy, setBusy] = useState(false);

  async function handleConfirm(): Promise<void> {
    if (busy) return;
    setBusy(true);
    try {
      await onConfirm();
      onOpenChange(false);
    } catch (error) {
      if (onError) onError(error);
      else console.error(error);
    } finally {
      setBusy(false);
    }
  }

  return (
    <AlertDialog
      open={open}
      onOpenChange={onOpenChange}
      title={title}
      description={description}
      confirmLabel={confirmLabel}
      cancelLabel={cancelLabel}
      onConfirm={() => {
        void handleConfirm();
      }}
      onCancel={onCancel}
      variant={variant}
      loading={busy}
      closeOnOverlayClick={closeOnOverlayClick}
      className={className}
    >
      {children}
    </AlertDialog>
  );
}
