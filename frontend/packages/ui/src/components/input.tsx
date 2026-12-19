import { forwardRef, type InputHTMLAttributes, type TextareaHTMLAttributes } from 'react';
import { cn } from '../lib/cn';
import { fieldBase, fieldInvalid, fieldSize, type FieldSize } from '../lib/field';

export interface InputProps extends Omit<InputHTMLAttributes<HTMLInputElement>, 'size'> {
  /** Sets aria-invalid and the error border/ring styling. */
  invalid?: boolean;
  inputSize?: FieldSize;
}

export const Input = forwardRef<HTMLInputElement, InputProps>(function Input(
  { invalid = false, inputSize = 'md', className, 'aria-invalid': ariaInvalid, ...rest },
  ref,
) {
  const isInvalid = invalid || ariaInvalid === true || ariaInvalid === 'true';
  return (
    <input
      ref={ref}
      aria-invalid={isInvalid || undefined}
      className={cn(fieldBase, fieldSize[inputSize], isInvalid && fieldInvalid, className)}
      {...rest}
    />
  );
});

export interface TextareaProps extends TextareaHTMLAttributes<HTMLTextAreaElement> {
  invalid?: boolean;
}

export const Textarea = forwardRef<HTMLTextAreaElement, TextareaProps>(function Textarea(
  { invalid = false, rows = 3, className, 'aria-invalid': ariaInvalid, ...rest },
  ref,
) {
  const isInvalid = invalid || ariaInvalid === true || ariaInvalid === 'true';
  return (
    <textarea
      ref={ref}
      rows={rows}
      aria-invalid={isInvalid || undefined}
      className={cn(
        fieldBase,
        'min-h-20 resize-y px-3 py-2 text-sm',
        isInvalid && fieldInvalid,
        className,
      )}
      {...rest}
    />
  );
});
