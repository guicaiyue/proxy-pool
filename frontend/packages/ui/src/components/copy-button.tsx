import { useEffect, useRef, useState } from 'react';
import { buttonClasses, iconButtonClasses, type ButtonVariant } from '../lib/button';
import { copyText } from '../lib/clipboard';
import { cn } from '../lib/cn';

type CopyStatus = 'idle' | 'copied' | 'failed';

export interface CopyButtonProps {
  value: string;
  /** Accessible label and title; visible text when showLabel is true. */
  label?: string;
  showLabel?: boolean;
  size?: 'sm' | 'md';
  variant?: ButtonVariant;
  className?: string;
  disabled?: boolean;
  /** How long the copied/failed hint stays visible (ms). */
  resetMs?: number;
  onCopied?: (ok: boolean) => void;
}

function CopyIcon() {
  return (
    <svg aria-hidden="true" viewBox="0 0 20 20" fill="none" className="size-4">
      <rect x="7" y="7" width="9" height="9" rx="1.5" stroke="currentColor" strokeWidth="1.5" />
      <path d="M5 13V5.5A1.5 1.5 0 0 1 6.5 4H13" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
    </svg>
  );
}

function CheckIcon() {
  return (
    <svg aria-hidden="true" viewBox="0 0 20 20" fill="none" className="size-4">
      <path d="M4.5 10.5l3.5 3.5 7.5-8" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

function AlertIcon() {
  return (
    <svg aria-hidden="true" viewBox="0 0 20 20" fill="none" className="size-4">
      <path d="M10 4v7M10 14.5v.01" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" />
    </svg>
  );
}

/**
 * Copy-to-clipboard button. Uses `navigator.clipboard` when available and
 * falls back to a hidden textarea + `execCommand('copy')` on plain-HTTP
 * intranets; failure is shown to the user instead of failing silently.
 */
export function CopyButton({
  value,
  label = '复制',
  showLabel = false,
  size = 'sm',
  variant = 'ghost',
  className,
  disabled = false,
  resetMs = 2000,
  onCopied,
}: CopyButtonProps) {
  const [status, setStatus] = useState<CopyStatus>('idle');
  const timerRef = useRef<number | undefined>(undefined);

  useEffect(
    () => () => {
      if (timerRef.current !== undefined) window.clearTimeout(timerRef.current);
    },
    [],
  );

  async function handleClick(): Promise<void> {
    const ok = await copyText(value);
    setStatus(ok ? 'copied' : 'failed');
    onCopied?.(ok);
    if (timerRef.current !== undefined) window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(() => setStatus('idle'), resetMs);
  }

  const text = status === 'copied' ? '已复制' : status === 'failed' ? '复制失败' : label;
  const icon = status === 'copied' ? <CheckIcon /> : status === 'failed' ? <AlertIcon /> : <CopyIcon />;
  const classes = showLabel
    ? buttonClasses({ variant, size })
    : iconButtonClasses({ variant, size });

  return (
    <span className="inline-flex items-center gap-1">
      <button
        type="button"
        aria-label={status === 'copied' ? `${label}成功` : status === 'failed' ? `${label}失败` : label}
        title={status === 'failed' ? '浏览器不支持自动复制，请手动复制' : text}
        className={cn(classes, status === 'failed' && 'text-danger', className)}
        data-copy-status={status}
        disabled={disabled}
        onClick={() => void handleClick()}
      >
        {icon}
        {showLabel && <span>{text}</span>}
      </button>
      <span role="status" aria-live="polite" className="sr-only">
        {status === 'copied' ? '已复制' : status === 'failed' ? '复制失败，请手动复制' : ''}
      </span>
    </span>
  );
}
