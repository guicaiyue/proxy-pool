import { useRef, type ReactNode, type RefObject } from 'react';
import { createPortal } from 'react-dom';
import { cn } from '../lib/cn';
import { useModalBehavior } from '../lib/use-modal';

export interface ModalShellProps {
  open: boolean;
  onClose: () => void;
  role: 'dialog' | 'alertdialog';
  labelledBy: string;
  describedBy?: string;
  closeOnOverlayClick?: boolean;
  containerClassName?: string;
  panelClassName?: string;
  initialFocusRef?: RefObject<HTMLElement | null>;
  children: ReactNode;
}

/**
 * Portal + overlay + panel shell shared by Dialog, AlertDialog and Drawer.
 * Owns `role`, `aria-modal`, focus trap and overlay click handling.
 */
export function ModalShell({
  open,
  onClose,
  role,
  labelledBy,
  describedBy,
  closeOnOverlayClick = true,
  containerClassName,
  panelClassName,
  initialFocusRef,
  children,
}: ModalShellProps) {
  const panelRef = useRef<HTMLDivElement | null>(null);

  useModalBehavior({ open, panelRef, onClose, initialFocusRef });

  if (!open || typeof document === 'undefined') return null;

  return createPortal(
    <div className={cn('fixed inset-0 z-50', containerClassName)}>
      <div
        aria-hidden="true"
        data-modal-overlay="true"
        className="absolute inset-0 bg-overlay"
        onMouseDown={() => {
          if (closeOnOverlayClick) onClose();
        }}
      />
      <div
        ref={panelRef}
        role={role}
        aria-modal="true"
        aria-labelledby={labelledBy}
        aria-describedby={describedBy}
        tabIndex={-1}
        className={cn('relative z-10 flex flex-col outline-none', panelClassName)}
      >
        {children}
      </div>
    </div>,
    document.body,
  );
}
