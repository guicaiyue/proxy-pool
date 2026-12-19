import { createVariants } from './variants';

export type BadgeTone = 'neutral' | 'primary' | 'success' | 'warning' | 'danger' | 'info';
export type BadgeVariant = 'soft' | 'solid' | 'outline';

// Old panel chips: 20px tall, 11px/500, pill radius, 10% soft fill.
export const badgeClasses = createVariants(
  'inline-flex h-5 shrink-0 items-center gap-1 whitespace-nowrap rounded-full border px-2 text-[11px] font-medium leading-none',
  {
    variants: {
      tone: {
        neutral: '',
        primary: '',
        success: '',
        warning: '',
        danger: '',
        info: '',
      },
      variant: {
        soft: '',
        solid: '',
        outline: 'bg-transparent',
      },
    },
    defaultVariants: { tone: 'neutral', variant: 'soft' },
  },
);

const SOFT: Record<BadgeTone, string> = {
  neutral: 'bg-surface-3 text-text-muted border-transparent',
  primary: 'bg-primary/10 text-primary border-transparent',
  success: 'bg-success/10 text-success border-transparent',
  warning: 'bg-warning/10 text-warning border-transparent',
  danger: 'bg-danger/10 text-danger border-transparent',
  info: 'bg-info/10 text-info border-transparent',
};

const SOLID: Record<BadgeTone, string> = {
  neutral: 'bg-surface-3 text-text border-transparent',
  primary: 'bg-primary text-primary-contrast border-transparent',
  success: 'bg-success text-bg border-transparent',
  warning: 'bg-warning text-bg border-transparent',
  danger: 'bg-danger text-danger-contrast border-transparent',
  info: 'bg-info text-bg border-transparent',
};

const OUTLINE: Record<BadgeTone, string> = {
  neutral: 'text-text-muted border-border',
  primary: 'text-primary border-primary/50',
  success: 'text-success border-success/50',
  warning: 'text-warning border-warning/50',
  danger: 'text-danger border-danger/50',
  info: 'text-info border-info/50',
};

export function resolveBadgeTone(tone: BadgeTone, variant: BadgeVariant): string {
  const table = variant === 'solid' ? SOLID : variant === 'outline' ? OUTLINE : SOFT;
  return table[tone];
}
