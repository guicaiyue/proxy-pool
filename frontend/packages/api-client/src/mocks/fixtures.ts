import type { components, paths } from '../schema';

/**
 * Basic fixtures typed from the generated schema. When the real OpenAPI spec
 * replaces the W0 placeholder, `pnpm gen` updates these types automatically.
 */
type SessionOk =
  paths['/api/v1/auth/session']['get']['responses'][200]['content']['application/json'];

export const sessionFixture: SessionOk = {
  authenticated: true,
  kind: 'bootstrap',
};

export const problemFixture: components['schemas']['Problem'] = {
  type: 'https://proxy-pool.local/problems/unauthenticated',
  title: 'Unauthenticated',
  status: 401,
  code: 'unauthenticated',
  detail: 'missing or invalid bearer token',
  instance: '/api/v1/auth/session',
  trace_id: 'mock-trace-0001',
};

export const chainHealthFixture: components['schemas']['Health'] = {
  state: 'healthy',
  latency_ms: 120,
  checked_at: '2026-12-19T00:00:00Z',
  success_streak: 2,
  fail_streak: 0,
  last_error: '',
  stale: false,
  source: 'probe',
  cooldown_until: null,
};

export const chainFixture: components['schemas']['Chain'] = {
  id: 1,
  name: '示例固定链路',
  enabled: true,
  hops: ['nk_demo_a', 'nk_demo_b'],
  mode: 'fixed',
  min_hops: 1,
  max_hops: 2,
  candidate_limit: 8,
  revision: 'chain-1',
  health: chainHealthFixture,
};

export const chainCandidateFixture: components['schemas']['ChainCandidate'] = {
  id: 1,
  chain_id: 2,
  slot: 0,
  hops: ['nk_demo_a', 'nk_demo_b'],
  path_key: 'demo-path-key',
  active: true,
  health: {
    state: 'healthy',
    latency_ms: 180,
    ewma_ms: 185.5,
    p95_ms: 210,
    jitter_ms: 12,
    success_count: 4,
    failure_count: 0,
    consecutive_failures: 0,
    sample_count: 4,
    last_error: '',
    checked_at: '2026-12-19T00:00:00Z',
    stale: false,
    source: 'probe',
    cooldown_until: null,
    updated_at: '2026-12-19T00:00:00Z',
  },
};

export const chainCandidateListFixture: components['schemas']['ChainCandidateList'] = {
  items: [chainCandidateFixture],
  next_cursor: null,
};

export const fixtures = {
  session: sessionFixture,
  problem: problemFixture,
  chain: chainFixture,
  chainCandidate: chainCandidateFixture,
  chainCandidateList: chainCandidateListFixture,
} as const;
