import { forwardRef, useId, useState, type InputHTMLAttributes, type ReactNode } from 'react';
import { cn } from '../lib/cn';

export interface SwitchProps
  extends Omit<InputHTMLAttributes<HTMLInputElement>, 'type' | 'role' | 'onChange' | 'children'> {
  onCheckedChange?: (checked: boolean) => void;
  label?: ReactNode;
  description?: ReactNode;
}

/**
 * Accessible switch built on a hidden native checkbox (`role="switch"`), so it
 * integrates with <form>, labels (htmlFor), keyboard and screen readers.
 */
export const Switch = forwardRef<HTMLInputElement, SwitchProps>(function Switch(
  { checked, defaultChecked = false, onCheckedChange, label, description, id, className, disabled, ...rest },
  ref,
) {
  const generatedId = useId();
  const inputId = id ?? generatedId;
  const [uncontrolled, setUncontrolled] = useState(defaultChecked);
  const isControlled = checked !== undefined;
  const isChecked = isControlled ? checked : uncontrolled;

  const track = (
    <span className="relative inline-flex shrink-0 items-center">
      <input
        ref={ref}
        id={inputId}
        type="checkbox"
        role="switch"
        checked={isChecked}
        disabled={disabled}
        onChange={(event) => {
          const next = event.target.checked;
          if (!isControlled) setUncontrolled(next);
          onCheckedChange?.(next);
        }}
        className="peer sr-only"
        {...rest}
      />
      <span
        aria-hidden="true"
        className={cn(
          'block h-5 w-9 rounded-full bg-border-strong transition-colors',
          'peer-checked:bg-primary peer-focus-visible:ring-2 peer-focus-visible:ring-primary peer-focus-visible:ring-offset-2 peer-focus-visible:ring-offset-bg',
          'peer-disabled:opacity-50',
        )}
      />
      <span
        aria-hidden="true"
        className={cn(
          'pointer-events-none absolute left-0.5 top-0.5 size-4 rounded-full bg-surface shadow transition-transform',
          isChecked && 'translate-x-4',
        )}
      />
    </span>
  );

  if (!label && !description) {
    return (
      <label
        htmlFor={inputId}
        className={cn('inline-flex cursor-pointer', disabled && 'cursor-not-allowed opacity-50', className)}
      >
        {track}
      </label>
    );
  }

  return (
    <label
      htmlFor={inputId}
      className={cn(
        'inline-flex items-start gap-2 text-sm text-text',
        disabled ? 'cursor-not-allowed opacity-60' : 'cursor-pointer',
        className,
      )}
    >
      <span className="pt-0.5">{track}</span>
      <span className="flex flex-col gap-0.5">
        {label && <span className="leading-5">{label}</span>}
        {description && <span className="text-xs text-text-muted">{description}</span>}
      </span>
    </label>
  );
});
