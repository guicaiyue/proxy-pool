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
  managed: false,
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

/**
 * Default node-access view: the node is not demanded yet, so it stays on
 * direct access and nothing has been measured. Tests that open a node detail
 * drawer without overriding this handler still get a valid, non-error view.
 */
export const nodeAccessFixture: components['schemas']['NodeAccessView'] = {
  node_key: 'nk_demo_a',
  state: 'unmeasured',
  reason_code: 'not_demanded',
  detail: '该节点尚未被普通端口或指定端口使用，保持直连',
  demand: false,
  managed: false,
  chain_id: null,
  chain_enabled: false,
  candidates_updated_at: null,
  current: null,
  direct: null,
  gain_ms: null,
  gain_percent: null,
  candidates: [],
  measured_at: null,
  stale: false,
  waiting_reason: null,
  waiting_detail: '',
  last_attempt_at: null,
  queued_count: 0,
  untested_count: 0,
  transit_best_ms: null,
  transit_measured: 0,
};

export const entryCandidateServiceFixture: components['schemas']['EntryCandidateService'] =
  {
    service: 'openai',
    status: 'pass',
    checked_at: '2026-12-21T00:00:00Z',
    fresh: true,
    stale: false,
    stale_reason: '',
  };

export const entryCandidateFixture: components['schemas']['EntryCandidate'] = {
  node_key: 'nk_demo_a',
  name: 'Demo A',
  protocol: 'vless',
  country: 'JP',
  ip_family: 'v4',
  quality_tier: 1,
  latency_ms: 120,
  path_type: 'direct',
  health_state: 'healthy',
  checked_at: '2026-12-21T00:00:00Z',
  exit_ip: '203.0.113.10',
  exit_country: 'jp',
  occupancy: 1,
  services: [entryCandidateServiceFixture],
  source_missing: false,
};

export const failoverPreviewAccountFixture: components['schemas']['EntryFailoverPreviewAccount'] =
  {
    account_id: 1,
    username: 'alice',
    current_node_key: 'nk_demo_a',
    status: 'keep',
    reason: '',
    detail: '实际路径延迟 120 ms，在保留范围内',
  };

export const failoverPreviewFixture: components['schemas']['EntryFailoverPreview'] =
  {
    enabled: true,
    rank_by: 'latency',
    minimize_reuse: true,
    total_accounts: 1,
    keep_accounts: 1,
    degraded_accounts: 0,
    switch_accounts: 0,
    waiting_accounts: 0,
    unavailable_accounts: 0,
    accounts: [failoverPreviewAccountFixture],
  };

export const accountFailoverFixture: components['schemas']['AccountFailover'] = {
  enabled: true,
  status: 'keep',
  reason: '',
  detail: '实际路径延迟 120 ms，在保留范围内',
  needs_retest: false,
  missing_evidence: [],
  rank_by: 'latency',
  minimize_reuse: true,
  admission_latency_ms: 300,
  trigger_latency_ms: 600,
  effective_latency_ms: 120,
  exit_ip: '203.0.113.10',
  exit_country: 'jp',
  occupancy: 1,
  source_missing: false,
  services: [entryCandidateServiceFixture],
  last_switch: null,
};

/**
 * Empty candidates payload with every required count. Tests override the
 * counts/items they care about; the default handler keeps unrelated tests
 * from hitting an unhandled `/entries/{id}/candidates` request.
 */
export const entryCandidatesFixture: components['schemas']['EntryCandidates'] = {
  entry_id: 1,
  mode: 'random',
  items: [],
  missing_outbound: [],
  engine_checked: true,
  view_source: 'runtime',
  quality_state: 'ok',
  quality_source: 'runtime',
  quality_updated_at: '2026-12-21T00:00:00Z',
  generated_at: '2026-12-21T00:00:00Z',
  candidate_count: 0,
  known_exit_count: 0,
  unknown_exit_count: 0,
  eligible_count: 0,
  to_explore_count: 0,
  over_limit_count: 0,
  failover_preview: null,
};

export const nodeAccessMeasureOperationFixture: components['schemas']['Operation'] =
  {
    id: 'op-node-access-measure',
    kind: 'node.access_measure',
    state: 'queued',
    progress: { done: 0, total: 1 },
    result: null,
    error: null,
    created_at: '2026-12-21T00:00:00Z',
    started_at: null,
    finished_at: null,
  };

export const fixtures = {
  session: sessionFixture,
  problem: problemFixture,
  chain: chainFixture,
  chainCandidate: chainCandidateFixture,
  chainCandidateList: chainCandidateListFixture,
  nodeAccess: nodeAccessFixture,
  nodeAccessMeasureOperation: nodeAccessMeasureOperationFixture,
  entryCandidate: entryCandidateFixture,
  entryCandidateService: entryCandidateServiceFixture,
  entryCandidates: entryCandidatesFixture,
  failoverPreview: failoverPreviewFixture,
  failoverPreviewAccount: failoverPreviewAccountFixture,
  accountFailover: accountFailoverFixture,
} as const;
