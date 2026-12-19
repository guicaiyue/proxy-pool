import type { HTMLAttributes, ReactNode } from 'react';
import { badgeClasses, resolveBadgeTone, type BadgeTone, type BadgeVariant } from '../lib/badge';
import { cn } from '../lib/cn';

export type { BadgeTone, BadgeVariant };

export interface BadgeProps extends HTMLAttributes<HTMLSpanElement> {
  tone?: BadgeTone;
  variant?: BadgeVariant;
  /** Leading status dot using the badge's text color. */
  dot?: boolean;
}

export function Badge({
  tone = 'neutral',
  variant = 'soft',
  dot = false,
  className,
  children,
  ...rest
}: BadgeProps) {
  return (
    <span className={cn(badgeClasses({ tone, variant }), resolveBadgeTone(tone, variant), className)} {...rest}>
      {dot && <span aria-hidden="true" className="inline-block size-1.5 rounded-full bg-current" />}
      {children}
    </span>
  );
}

/** Health states owned by the backend health machine. */
export type HealthStatus = 'healthy' | 'degraded' | 'down' | 'unknown';

const HEALTH_TONE: Record<HealthStatus, BadgeTone> = {
  healthy: 'success',
  degraded: 'warning',
  down: 'danger',
  unknown: 'neutral',
};

const HEALTH_LABEL: Record<HealthStatus, string> = {
  healthy: '健康',
  degraded: '降级',
  down: '不可用',
  unknown: '未知',
};

export interface StatusBadgeProps extends Omit<HTMLAttributes<HTMLSpanElement>, 'children'> {
  /** Node/chain health state. Maps to success/warning/danger/neutral tones. */
  status?: HealthStatus;
  /** Explicit tone for non-health statuses; overrides the status-derived tone. */
  tone?: BadgeTone;
  /** Override the default Chinese label (健康/降级/不可用/未知). */
  label?: ReactNode;
  variant?: BadgeVariant;
  dot?: boolean;
}

export function StatusBadge({
  status,
  tone,
  label,
  variant = 'soft',
  dot = true,
  className,
  ...rest
}: StatusBadgeProps) {
  const resolvedTone = tone ?? (status ? HEALTH_TONE[status] : 'neutral');
  const text = label ?? (status ? HEALTH_LABEL[status] : null);
  return (
    <Badge tone={resolvedTone} variant={variant} dot={dot} className={className} data-status={status} {...rest}>
      {text}
    </Badge>
  );
}
