import { cn } from './cn';
import { focusRing } from './styles';

// Old panel form controls: surface-2 fill, hairline border, 8px radius.
export const fieldBase = cn(
  'w-full rounded-md border border-border bg-surface-muted text-text transition-colors',
  'placeholder:text-placeholder',
  'hover:border-border-strong',
  focusRing,
  'disabled:cursor-not-allowed disabled:opacity-50',
  'aria-invalid:border-danger aria-invalid:focus-visible:ring-danger',
);

export const fieldInvalid = 'border-danger focus-visible:ring-danger';

export const fieldSize = {
  sm: 'h-7 px-2 text-xs',
  md: 'h-8 px-3 text-[13px]',
} as const;

export type FieldSize = keyof typeof fieldSize;
