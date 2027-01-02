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

/**
 * Default node-access view: the node is awaiting its first comparison
 * and nothing has been measured. Tests that open a node detail
 * drawer without overriding this handler still get a valid, non-error view.
 */
export const nodeAccessFixture: components['schemas']['NodeAccessView'] = {
  node_key: 'nk_demo_a',
  state: 'unmeasured',
  reason_code: 'no_candidates',
  detail: '尚未生成可用的自动优化候选路径',
  demand: false,
  managed: false,
  paths_updated_at: null,
  current: null,
  direct: null,
  gain_ms: null,
  gain_percent: null,
  candidates: [],
  measured_at: null,
  stale: false,
  waiting_reason: null,
  waiting_detail: '',
  transit_best_ms: null,
  transit_measured: 0,
};

/**
 * Default control-plane settings. Pages that only need a settings-derived
 * decoration (e.g. the node probe ladder) read this without overriding it.
 */
export const settingsFixture: components['schemas']['Settings'] = {
  revision: 'set-mock-1',
  probe_latency_url: 'https://www.gstatic.com/generate_204',
  probe_latency_urls: ['https://www.gstatic.com/generate_204'],
  probe_ip_url: 'https://api.ipify.org?format=json',
  probe_ip_urls: ['https://api.ipify.org?format=json'],
  probe_timeout_ms: 8000,
  probe_concurrency: 16,
  node_probe_ladder_s: [5, 20, 60, 600, 3600],
  probe_round_suspect_ratio: 0.8,
  engine_drain_timeout_s: 30,
  default_source_user_agent: 'proxy-pool/mock',
  default_source_timeout_ms: 20000,
  default_source_max_bytes: 4194304,
  default_source_suspect_ratio: 0.6,
  dns_servers: [],
  dns_strategy: 'prefer_ipv4',
  dns_disable_cache: false,
  dns_timeout_ms: 3000,
  probe_geo_url: '',
  probe_geo_fallback_url: '',
  probe_geo_ttl_s: 21600,
  log_level: 'info',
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
  unmeasured_count: 0,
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
  settings: settingsFixture,
  nodeAccess: nodeAccessFixture,
  nodeAccessMeasureOperation: nodeAccessMeasureOperationFixture,
  entryCandidate: entryCandidateFixture,
  entryCandidateService: entryCandidateServiceFixture,
  entryCandidates: entryCandidatesFixture,
  failoverPreview: failoverPreviewFixture,
  failoverPreviewAccount: failoverPreviewAccountFixture,
  accountFailover: accountFailoverFixture,
} as const;
