import { cn } from './cn';
import { createVariants } from './variants';
import { disabledClasses, focusRing } from './styles';

export type ButtonVariant = 'primary' | 'secondary' | 'outline' | 'ghost' | 'danger';
export type ButtonSize = 'sm' | 'md' | 'lg';
export type IconButtonSize = 'sm' | 'md' | 'lg';

const base = cn(
  'inline-flex shrink-0 select-none items-center justify-center whitespace-nowrap rounded-md border font-medium transition-colors',
  focusRing,
  disabledClasses,
);

// Mirrors the old panel's button family: primary = brand fill, secondary/outline
// = hairline border with transparent fill, ghost = plain text button.
const variantClasses = {
  primary: 'border-transparent bg-primary font-semibold text-primary-contrast hover:bg-primary-hover',
  secondary: 'border-border-strong bg-transparent text-text hover:bg-hover',
  outline: 'border-border-strong bg-transparent text-text hover:bg-hover',
  ghost: 'border-transparent bg-transparent text-text hover:bg-hover',
  danger: 'border-transparent bg-danger text-danger-contrast hover:bg-danger/90',
} as const;

export const buttonClasses = createVariants(base, {
  variants: {
    variant: variantClasses,
    size: {
      sm: 'h-7 gap-1.5 px-2 text-xs',
      md: 'h-8 gap-2 px-3.5 text-[13px]',
      lg: 'h-10 gap-2 px-5 text-sm',
    },
  },
  defaultVariants: { variant: 'primary', size: 'md' },
});

export const iconButtonClasses = createVariants(base, {
  variants: {
    variant: variantClasses,
    size: {
      sm: 'size-7 p-0 text-sm',
      md: 'size-8 p-0 text-sm',
      lg: 'size-10 p-0 text-base',
    },
  },
  defaultVariants: { variant: 'ghost', size: 'md' },
});
