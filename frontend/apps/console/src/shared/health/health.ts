import { formatTime } from '../format/format';

/**
 * Node health is persisted as five raw fields; the display state is derived at
 * read time (mirrors the backend `domain.Health.StateAt`):
 *
 * - `disabled_until > now` -> down (abnormally disabled by consecutive failures)
 * - else `fail_streak > 0` -> degraded
 * - else a latency or check timestamp exists -> healthy
 * - else -> unknown (never measured)
 *
 * Nothing here may be persisted or sent back; callers only render it.
 */
export interface NodeHealthSnapshot {
  latency_ms: number | null;
  checked_at: string | null;
  fail_streak: number;
  last_error?: string;
  disabled_until: string | null;
}

export type DerivedHealthState = 'unknown' | 'healthy' | 'degraded' | 'down';

/**
 * Default node-disable probe ladder (seconds). Two consecutive failures disable
 * a node for `ladder[0]`; every failed recovery probe advances one step.
 * Used only when the settings response is unavailable.
 */
export const DEFAULT_NODE_PROBE_LADDER_S: readonly number[] = [5, 20, 60, 600, 3600];

/** Settings ladder fallback: an empty/invalid list uses the default ladder. */
export function normalizeProbeLadder(
  value: readonly number[] | null | undefined,
): readonly number[] {
  if (!value || value.length === 0) return DEFAULT_NODE_PROBE_LADDER_S;
  return value;
}

/** Milliseconds until the abnormal-disable window ends, null when usable. */
export function healthDisabledUntilMs(
  health: Pick<NodeHealthSnapshot, 'disabled_until'>,
  nowMs: number = Date.now(),
): number | null {
  if (!health.disabled_until) return null;
  const until = new Date(health.disabled_until).getTime();
  if (Number.isNaN(until) || until <= nowMs) return null;
  return until;
}

export function healthStateAt(
  health: NodeHealthSnapshot,
  nowMs: number = Date.now(),
): DerivedHealthState {
  if (healthDisabledUntilMs(health, nowMs) !== null) return 'down';
  if (health.fail_streak > 0) return 'degraded';
  if (health.latency_ms !== null && health.latency_ms !== undefined) return 'healthy';
  if (health.checked_at) return 'healthy';
  return 'unknown';
}

/**
 * 1-based ladder tier for a node that is (or has been) abnormally disabled.
 * Backend index is `clamp(fail_streak - 2, 0, len - 1)`, so the first disable
 * (fail_streak = 2) is tier 1. Null before any disable.
 */
export function probeLadderTier(
  failStreak: number,
  ladder: readonly number[] = DEFAULT_NODE_PROBE_LADDER_S,
): number | null {
  if (!Number.isFinite(failStreak) || failStreak < 2) return null;
  const list = normalizeProbeLadder(ladder);
  const index = Math.min(Math.max(0, Math.floor(failStreak) - 2), list.length - 1);
  return index + 1;
}

/**
 * Visible abnormal-disable notice, e.g. `异常禁用中，下次探测 14:03:05（第 2 档）`.
 * Null when the node is not inside a disabled_until window.
 */
export function abnormalDisableText(
  health: NodeHealthSnapshot,
  ladder: readonly number[] = DEFAULT_NODE_PROBE_LADDER_S,
  nowMs: number = Date.now(),
): string | null {
  const until = healthDisabledUntilMs(health, nowMs);
  if (until === null) return null;
  const time = formatTime(health.disabled_until);
  const tier = probeLadderTier(health.fail_streak, ladder);
  return tier === null
    ? `异常禁用中，下次探测 ${time}`
    : `异常禁用中，下次探测 ${time}（第 ${tier} 档）`;
}
