import { useId, type ReactNode } from 'react';
import { Button } from './ui';
import { useEscapeKey } from './useEscapeKey';

export function ConfirmDialog({
  title,
  description,
  confirmLabel,
  pending,
  onConfirm,
  onCancel,
}: {
  title: string;
  description: ReactNode;
  confirmLabel: string;
  pending: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  const titleId = useId();
  useEscapeKey(onCancel, !pending);

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-text/30 p-4">
      <div
        className="absolute inset-0"
        aria-hidden="true"
        onClick={() => {
          if (!pending) onCancel();
        }}
      />
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="relative z-10 w-full max-w-md rounded-lg border border-border bg-surface p-5 shadow-xl"
      >
        <h2 id={titleId} className="text-lg font-semibold">
          {title}
        </h2>
        <div className="mt-2 text-sm text-text-muted">{description}</div>
        <div className="mt-5 flex justify-end gap-2">
          <Button onClick={onCancel} disabled={pending}>
            取消
          </Button>
          <Button variant="danger" onClick={onConfirm} disabled={pending}>
            {pending ? '处理中…' : confirmLabel}
          </Button>
        </div>
      </div>
    </div>
  );
}
