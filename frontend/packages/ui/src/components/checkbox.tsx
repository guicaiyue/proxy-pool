import { forwardRef, useEffect, useId, useRef, type InputHTMLAttributes, type ReactNode } from 'react';
import { cn } from '../lib/cn';

export interface CheckboxProps extends Omit<InputHTMLAttributes<HTMLInputElement>, 'type'> {
  label?: ReactNode;
  description?: ReactNode;
  /** Sets the native indeterminate state (mixed selection). */
  indeterminate?: boolean;
  invalid?: boolean;
}

export const Checkbox = forwardRef<HTMLInputElement, CheckboxProps>(function Checkbox(
  { label, description, indeterminate = false, invalid = false, id, className, disabled, ...rest },
  ref,
) {
  const generatedId = useId();
  const inputId = id ?? (label || description ? generatedId : undefined);
  const innerRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    if (innerRef.current) innerRef.current.indeterminate = indeterminate;
  }, [indeterminate]);

  const input = (
    <input
      ref={(node) => {
        innerRef.current = node;
        if (typeof ref === 'function') ref(node);
        else if (ref) ref.current = node;
      }}
      id={inputId}
      type="checkbox"
      disabled={disabled}
      aria-invalid={invalid || undefined}
      className={cn(
        'size-4 shrink-0 cursor-pointer rounded border-border accent-primary disabled:cursor-not-allowed disabled:opacity-50',
        invalid && 'outline outline-1 outline-danger',
        !label && !description && className,
      )}
      {...rest}
    />
  );

  if (!label && !description) return input;

  return (
    <label
      htmlFor={inputId}
      className={cn(
        'inline-flex items-start gap-2 text-sm text-text',
        disabled ? 'cursor-not-allowed opacity-60' : 'cursor-pointer',
        className,
      )}
    >
      {input}
      <span className="flex flex-col gap-0.5">
        {label && <span className="leading-5">{label}</span>}
        {description && <span className="text-xs text-text-muted">{description}</span>}
      </span>
    </label>
  );
});
