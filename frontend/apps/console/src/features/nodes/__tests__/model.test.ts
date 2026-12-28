import { describe, expect, it } from 'vitest';
import type { Health, HealthState, Node } from '../api';
import {
  countryFlag,
  DEFAULT_NODE_SORT,
  effectiveLatency,
  formatCoordinates,
  networkTypeLabel,
  normalizeNetworkType,
  optionalBoolText,
  sortNodes,
  type NodeProfile,
  type NodeRow,
} from '../model';

const TIMESTAMP = '2026-12-18T05:00:00.000Z';

function makeHealth(
  state: HealthState,
  latency_ms: number | null,
): Health {
  return {
    state,
    latency_ms,
    checked_at: null,
    success_streak: 0,
    fail_streak: 0,
    last_error: '',
    stale: false,
    source: '',
    cooldown_until: null,
  };
}

function makeNode(
  key: string,
  name: string,
  state: HealthState,
  latency: number | null,
  profile: NodeProfile | null = null,
): NodeRow {
  const node: Node = {
    key,
    name,
    protocol: 'vmess',
    server: 'example.com',
    port: 443,
    transport: { type: 'ws', path: '/ws', host: '', service_name: '' },
    security: { type: 'tls', sni: 'example.com' },
    sources: [{ source_id: 1, present: true }],
    country: 'JP',
    country_source: 'geoip',
    disabled: false,
    tags: [],
    note: '',
    first_seen_at: TIMESTAMP,
    last_seen_at: TIMESTAMP,
    revision: 'rev-1',
    health: makeHealth(state, latency),
    profile,
  };
  return { ...node, access: null };
}

describe('node sorting', () => {
  it('defaults to latency ascending', () => {
    expect(DEFAULT_NODE_SORT).toEqual({ field: 'latency', dir: 'asc' });
  });

  it('puts missing, unknown and down nodes last in both directions, with stable ties', () => {
    const nodes = [
      makeNode('nk_down_stale', 'Down Stale', 'down', 5),
      makeNode('nk_unknown', 'Unknown', 'unknown', null),
      makeNode('nk_slow', 'Slow', 'healthy', 480),
      makeNode('nk_fast_b', 'Fast B', 'healthy', 120),
      makeNode('nk_fast_a', 'Fast A', 'healthy', 120),
      makeNode('nk_nan', 'NaN', 'healthy', Number.NaN),
    ];

    expect(sortNodes(nodes, { field: 'latency', dir: 'asc' }).map((n) => n.key)).toEqual([
      'nk_fast_a',
      'nk_fast_b',
      'nk_slow',
      'nk_down_stale',
      'nk_nan',
      'nk_unknown',
    ]);

    expect(sortNodes(nodes, { field: 'latency', dir: 'desc' }).map((n) => n.key)).toEqual([
      'nk_slow',
      'nk_fast_a',
      'nk_fast_b',
      'nk_down_stale',
      'nk_nan',
      'nk_unknown',
    ]);
  });

  it('sorts by effective path latency and treats a missing fresh effective sample as missing', () => {
    const withAccess = (
      node: NodeRow,
      access: NodeRow['access'],
    ): NodeRow => ({ ...node, access });
    const nodes = [
      // Direct baseline is fastest (50) but its effective transit path is 200.
      withAccess(makeNode('nk_transit', 'Transit', 'healthy', 50), {
        path_type: 'transit',
        effective_latency_ms: 200,
        latency_fresh: true,
        usable: true,
        managed: true,
        checked_at: TIMESTAMP,
      }),
      // Direct baseline is slow (480) but the effective path is 40.
      withAccess(makeNode('nk_effective', 'Effective', 'healthy', 480), {
        path_type: 'direct',
        effective_latency_ms: 40,
        latency_fresh: true,
        usable: true,
        managed: false,
        checked_at: TIMESTAMP,
      }),
      // A stale effective sample is unknown even though health has a value.
      withAccess(makeNode('nk_stale', 'Stale', 'healthy', 10), {
        path_type: 'direct',
        effective_latency_ms: 10,
        latency_fresh: false,
        usable: false,
        managed: false,
        checked_at: TIMESTAMP,
      }),
      makeNode('nk_legacy', 'Legacy', 'healthy', 120),
    ];

    expect(effectiveLatency(nodes[0]!)).toBe(200);
    expect(effectiveLatency(nodes[2]!)).toBeNull();
    expect(effectiveLatency(nodes[3]!)).toBeNull();
    expect(sortNodes(nodes, { field: 'latency', dir: 'asc' }).map((node) => node.key)).toEqual([
      'nk_effective',
      'nk_legacy',
      'nk_transit',
      'nk_stale',
    ]);
  });

  it('breaks equal names by key so the order is deterministic', () => {
    const nodes = [
      makeNode('nk_b', 'Same', 'healthy', 100),
      makeNode('nk_a', 'Same', 'healthy', 100),
    ];
    expect(sortNodes(nodes, { field: 'latency', dir: 'asc' }).map((n) => n.key)).toEqual([
      'nk_a',
      'nk_b',
    ]);
    expect(sortNodes(nodes, { field: 'name', dir: 'desc' }).map((n) => n.key)).toEqual([
      'nk_a',
      'nk_b',
    ]);
  });
});

describe('node profile display helpers', () => {
  it('formats coordinates or falls back to a dash', () => {
    expect(formatCoordinates(31.2304, 121.4737)).toBe('31.23, 121.47');
    expect(formatCoordinates(undefined, 121.47)).toBe('—');
    expect(formatCoordinates(31.23, null)).toBe('—');
    expect(formatCoordinates(Number.NaN, 121.47)).toBe('—');
  });

  it('normalizes network_type labels without guessing', () => {
    expect(networkTypeLabel('residential')).toBe('家宽');
    expect(networkTypeLabel('datacenter')).toBe('机房');
    expect(networkTypeLabel('mobile')).toBe('移动');
    expect(networkTypeLabel('proxy')).toBe('代理');
    expect(networkTypeLabel('unknown')).toBe('未知');
    expect(networkTypeLabel(undefined)).toBe('未知');
    expect(networkTypeLabel('satellite')).toBe('未知');
    expect(normalizeNetworkType('satellite')).toBe('unknown');
  });

  it('renders ISO flags and optional booleans', () => {
    expect(countryFlag('JP')).toBe('🇯🇵');
    expect(countryFlag(' hk ')).toBe('🇭🇰');
    expect(countryFlag('')).toBe('');
    expect(countryFlag('JPN')).toBe('');
    expect(optionalBoolText(true)).toBe('是');
    expect(optionalBoolText(false)).toBe('否');
    expect(optionalBoolText(undefined)).toBe('—');
  });
});
