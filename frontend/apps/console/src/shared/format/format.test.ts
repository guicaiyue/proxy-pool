import { describe, expect, it } from 'vitest';
import {
  formatBytes,
  formatDurationMs,
  formatRelativeTime,
  formatTimestamp,
} from './format';

describe('format helpers', () => {
  it('formats timestamps and falls back for unknown values', () => {
    expect(formatTimestamp(null)).toBe('—');
    expect(formatTimestamp('not-a-date')).toBe('not-a-date');
    expect(formatTimestamp('2026-01-02T03:04:05Z', 'en-US')).toContain('2026');
  });

  it('formats relative time', () => {
    const now = Date.parse('2026-01-01T00:00:00Z');
    expect(formatRelativeTime('2025-12-31T23:59:30Z', now)).toBe('30 秒前');
    expect(formatRelativeTime('2026-01-01T00:05:00Z', now)).toBe('5 分钟后');
    expect(formatRelativeTime('2026-01-02T00:00:00Z', now)).toBe('1 天后');
    expect(formatRelativeTime(null, now)).toBe('—');
  });

  it('formats durations', () => {
    expect(formatDurationMs(null)).toBe('—');
    expect(formatDurationMs(120)).toBe('120 ms');
    expect(formatDurationMs(1500)).toBe('1.50 s');
    expect(formatDurationMs(125_000)).toBe('2m 5s');
  });

  it('formats bytes', () => {
    expect(formatBytes(undefined)).toBe('—');
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(2048)).toBe('2.0 KiB');
    expect(formatBytes(5 * 1024 * 1024)).toBe('5.0 MiB');
  });
});
