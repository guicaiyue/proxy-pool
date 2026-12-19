import type { ReactNode } from 'react';
import { cn } from '../lib/cn';

export interface FormFieldProps {
  label?: ReactNode;
  /** id of the input control this label points at. */
  htmlFor?: string;
  hint?: ReactNode;
  error?: ReactNode;
  required?: boolean;
  className?: string;
  children: ReactNode;
}

/**
 * Label + control + hint/error block. Error takes precedence over hint and is
 * announced via role="alert". Pass `invalid` to the control as well so its
 * border/aria-invalid state follows the field.
 */
export function FormField({ label, htmlFor, hint, error, required, className, children }: FormFieldProps) {
  const hasError = error !== undefined && error !== null && error !== false && error !== '';
  return (
    <div className={cn('flex flex-col gap-1.5', className)}>
      {label !== undefined && label !== null && (
        <label htmlFor={htmlFor} className="text-sm font-medium text-text">
          {label}
          {required && (
            <span className="ml-0.5 text-danger" aria-hidden="true">
              *
            </span>
          )}
        </label>
      )}
      {children}
      {hasError ? (
        <p role="alert" className="text-xs text-danger">
          {error}
        </p>
      ) : hint ? (
        <p className="text-xs text-text-muted">{hint}</p>
      ) : null}
    </div>
  );
}
