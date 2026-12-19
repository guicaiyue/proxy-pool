import { forwardRef, type SelectHTMLAttributes } from 'react';
import { cn } from '../lib/cn';
import { fieldBase, fieldInvalid, fieldSize, type FieldSize } from '../lib/field';

export interface SelectOption {
  value: string;
  label: string;
  disabled?: boolean;
}

export interface SelectProps extends Omit<SelectHTMLAttributes<HTMLSelectElement>, 'size'> {
  /** Convenience option list; alternatively pass <option> children. */
  options?: SelectOption[];
  placeholder?: string;
  invalid?: boolean;
  selectSize?: FieldSize;
}

/**
 * Styled native <select>. Native select keeps full keyboard/screen-reader
 * support and works inside plain-HTTP intranets without extra dependencies.
 */
export const Select = forwardRef<HTMLSelectElement, SelectProps>(function Select(
  {
    options,
    placeholder,
    invalid = false,
    selectSize = 'md',
    className,
    children,
    'aria-invalid': ariaInvalid,
    ...rest
  },
  ref,
) {
  const isInvalid = invalid || ariaInvalid === true || ariaInvalid === 'true';
  return (
    <div className={cn('relative w-full', className)}>
      <select
        ref={ref}
        aria-invalid={isInvalid || undefined}
        className={cn(
          fieldBase,
          fieldSize[selectSize],
          'appearance-none pr-9',
          isInvalid && fieldInvalid,
        )}
        {...rest}
      >
        {placeholder !== undefined && (
          <option value="" disabled>
            {placeholder}
          </option>
        )}
        {options?.map((option) => (
          <option key={option.value} value={option.value} disabled={option.disabled}>
            {option.label}
          </option>
        ))}
        {children}
      </select>
      <svg
        aria-hidden="true"
        viewBox="0 0 20 20"
        fill="none"
        className="pointer-events-none absolute right-2.5 top-1/2 size-4 -translate-y-1/2 text-text-muted"
      >
        <path d="M6 8l4 4 4-4" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" />
      </svg>
    </div>
  );
});
