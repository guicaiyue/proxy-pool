import type { components } from '@proxy-pool/api-client/schema';

export type Schemas = components['schemas'];

/** Valid bearer token accepted by the mock API (mock mode only). */
export const MOCK_TOKEN = 'e2e-mock-token';

/** Stable timestamp for every fixture so UI formatting stays deterministic. */
export const FIXTURE_TIME = '2026-12-18T05:00:00Z';

export const NODE_KEYS = {
  unknown: 'nk_unknown',
  healthy: 'nk_healthy',
  t3: 'nk_t3',
  disabled: 'nk_disabled',
} as const;

export function health(overrides: Partial<Schemas['Health']> = {}): Schemas['Health'] {
  return {
    state: 'unknown',
    latency_ms: null,
    checked_at: null,
    success_streak: 0,
    fail_streak: 0,
    last_error: '',
    stale: false,
    source: '',
    cooldown_until: null,
    ...overrides,
  };
}

export function healthyHealth(latencyMs = 88): Schemas['Health'] {
  return health({
    state: 'healthy',
    latency_ms: latencyMs,
    checked_at: FIXTURE_TIME,
    success_streak: 3,
    source: 'probe',
  });
}

export function profileFixture(overrides: Partial<Schemas['NodeProfile']> = {}): Schemas['NodeProfile'] {
  return {
    exit_ip: '203.0.113.10',
    country: 'HK',
    city: 'Hong Kong',
    asn: 64500,
    org: 'Example Transit',
    purity: {
      score: 87,
      label: 'clean',
      factors: [{ rule: 'datacenter', label: '数据中心 ASN', delta: -5, detail: 'hosting=true' }],
      rules_version: 'v1',
    },
    updated_at: FIXTURE_TIME,
    ...overrides,
  };
}

export function nodeBases(): Schemas['NodeBase'][] {
  return [
    {
      key: NODE_KEYS.unknown,
      name: '节点-未测速',
      protocol: 'vmess',
      server: 'a.example.invalid',
      port: 443,
      transport: { type: 'tcp', path: '', host: '', service_name: '' },
      security: { type: 'tls', sni: 'a.example.invalid' },
      sources: [{ source_id: 1, present: true }],
      country: 'JP',
      country_source: 'node',
      disabled: false,
      tags: ['jp'],
      note: '',
      first_seen_at: FIXTURE_TIME,
      last_seen_at: FIXTURE_TIME,
      revision: 'n1',
    },
    {
      key: NODE_KEYS.healthy,
      name: '节点-健康',
      protocol: 'trojan',
      server: 'b.example.invalid',
      port: 443,
      transport: { type: 'ws', path: '/ws', host: 'b.example.invalid', service_name: '' },
      security: { type: 'tls', sni: 'b.example.invalid' },
      sources: [{ source_id: 1, present: true }],
      country: 'HK',
      country_source: 'node',
      disabled: false,
      tags: ['hk'],
      note: '',
      first_seen_at: FIXTURE_TIME,
      last_seen_at: FIXTURE_TIME,
      revision: 'n2',
    },
    {
      key: NODE_KEYS.t3,
      name: '节点-不可用',
      protocol: 'vmess',
      server: 'c.example.invalid',
      port: 443,
      transport: { type: 'tcp', path: '', host: '', service_name: '' },
      security: { type: 'tls', sni: 'c.example.invalid' },
      sources: [{ source_id: 1, present: true }],
      country: 'US',
      country_source: 'node',
      disabled: false,
      tags: ['us'],
      note: '',
      first_seen_at: FIXTURE_TIME,
      last_seen_at: FIXTURE_TIME,
      revision: 'n3',
    },
    {
      key: NODE_KEYS.disabled,
      name: '节点-已停用',
      protocol: 'vmess',
      server: 'd.example.invalid',
      port: 443,
      transport: { type: 'tcp', path: '', host: '', service_name: '' },
      security: { type: 'tls', sni: 'd.example.invalid' },
      sources: [{ source_id: 1, present: true }],
      country: 'SG',
      country_source: 'node',
      disabled: true,
      tags: ['sg'],
      note: '',
      first_seen_at: FIXTURE_TIME,
      last_seen_at: FIXTURE_TIME,
      revision: 'n4',
    },
  ];
}

export type NodeQualityFields = Pick<
  Schemas['Node'],
  | 'quality_tier'
  | 'quality_score'
  | 'quality_reason'
  | 'quality_updated_at'
  | 'next_probe_at'
>;

export function nodeQualityFixtures(): Record<string, NodeQualityFields> {
  return {
    [NODE_KEYS.healthy]: {
      quality_tier: 1,
      quality_score: 92.5,
      quality_reason: '纯度高、稳定性好',
      quality_updated_at: FIXTURE_TIME,
      next_probe_at: '2026-12-18T05:01:00Z',
    },
    [NODE_KEYS.unknown]: {
      quality_tier: 2,
      quality_score: 68.2,
      quality_reason: '新节点试运行',
      quality_updated_at: FIXTURE_TIME,
      next_probe_at: '2026-12-18T05:05:00Z',
    },
    [NODE_KEYS.t3]: {
      quality_tier: 3,
      quality_score: 12,
      quality_reason: '连续失败，仅做恢复探测',
      quality_updated_at: FIXTURE_TIME,
      next_probe_at: '2026-12-18T05:15:00Z',
    },
  };
}

export function nodeStatusView(): Schemas['NodeStatusView'] {
  return {
    revision: 'ns-1',
    items: [
      {
        node_key: NODE_KEYS.healthy,
        health: healthyHealth(88),
        profile: profileFixture(),
        access: {
          path_type: 'transit',
          effective_latency_ms: 40,
          latency_fresh: true,
          usable: true,
          managed: true,
          checked_at: FIXTURE_TIME,
        },
      },
      {
        node_key: NODE_KEYS.t3,
        health: health({
          state: 'down',
          latency_ms: null,
          checked_at: FIXTURE_TIME,
          fail_streak: 3,
          last_error: 'dial timeout',
        }),
        profile: null,
        access: {
          path_type: 'unknown',
          effective_latency_ms: null,
          latency_fresh: false,
          usable: false,
          managed: false,
          checked_at: null,
        },
      },
    ],
  };
}

export function entriesFixture(): Schemas['Entry'][] {
  return [
    {
      id: 1,
      name: '香港入口',
      listen_host: '127.0.0.1',
      port: 18080,
      enabled: true,
      mode: 'random',
      strategy: 'rotate',
      filter: { countries: [], protocols: [], source_ids: [], tags: [] },
      system_slot: '',
      category_id: null,
      chain_id: null,
      listener: { state: 'running', error: '', since: FIXTURE_TIME },
      revision: 'e1',
      created_at: FIXTURE_TIME,
      updated_at: FIXTURE_TIME,
    },
  ];
}

export const CHAIN_IDS = {
  fixed: 1,
  auto: 2,
  node: 3,
  managed: 4,
} as const;

export type ChainCandidateSample = Schemas['ChainCandidateSample'];
export type ChainCandidateHealthWithSamples = Schemas['ChainCandidateHealth'];
export type ChainCandidateRecord = Schemas['ChainCandidate'];

export function unmeasuredCandidateHealth(
  overrides: Partial<ChainCandidateHealthWithSamples> = {},
): ChainCandidateHealthWithSamples {
  return {
    state: 'unknown',
    latency_ms: null,
    ewma_ms: 0,
    p95_ms: 0,
    jitter_ms: 0,
    success_count: 0,
    failure_count: 0,
    consecutive_failures: 0,
    sample_count: 0,
    last_error: '',
    checked_at: null,
    stale: false,
    source: '',
    cooldown_until: null,
    updated_at: FIXTURE_TIME,
    recent_samples: [],
    ...overrides,
  };
}

export function chainCandidateFixture(
  overrides: Partial<Omit<ChainCandidateRecord, 'health'>> & {
    health?: Partial<ChainCandidateHealthWithSamples>;
  } = {},
): ChainCandidateRecord {
  const { health: healthOverrides, ...rest } = overrides;
  return {
    id: 21,
    chain_id: CHAIN_IDS.auto,
    slot: 0,
    hops: [NODE_KEYS.healthy],
    path_key: 'hk-direct',
    active: true,
    ...rest,
    health: {
      state: 'healthy',
      latency_ms: 180,
      ewma_ms: 185.5,
      p95_ms: 210,
      jitter_ms: 12,
      success_count: 3,
      failure_count: 1,
      consecutive_failures: 0,
      sample_count: 4,
      last_error: '',
      checked_at: FIXTURE_TIME,
      stale: false,
      source: 'probe',
      cooldown_until: null,
      updated_at: FIXTURE_TIME,
      recent_samples: [
        { at: '2026-12-18T04:40:00Z', latency_ms: 168, ok: true },
        { at: '2026-12-18T04:45:00Z', latency_ms: 176, ok: true },
        { at: '2026-12-18T04:50:00Z', latency_ms: 0, ok: false },
        { at: '2026-12-18T04:55:00Z', latency_ms: 180, ok: true },
      ],
      ...healthOverrides,
    },
  };
}

export function chainsFixture(): Schemas['Chain'][] {
  return [
    {
      id: CHAIN_IDS.fixed,
      name: '双跳链',
      enabled: true,
      hops: [NODE_KEYS.healthy],
      mode: 'fixed',
      managed: false,
      min_hops: 1,
      max_hops: 2,
      candidate_limit: 8,
      revision: 'c1',
      health: healthyHealth(120),
    },
    {
      id: CHAIN_IDS.auto,
      name: '自动香港链路',
      enabled: true,
      hops: [NODE_KEYS.healthy],
      mode: 'auto',
      managed: false,
      filter: { countries: ['HK'], protocols: [], source_ids: [], tags: [] },
      min_hops: 1,
      max_hops: 2,
      candidate_limit: 8,
      probe_url: 'https://probe.example.invalid/204',
      revision: 'c2',
      health: healthyHealth(150),
    },
    {
      id: CHAIN_IDS.node,
      name: '节点优化链路',
      enabled: true,
      hops: [],
      mode: 'node',
      landing_node_key: NODE_KEYS.healthy,
      managed: false,
      filter: { countries: [], protocols: [], source_ids: [], tags: [] },
      min_hops: 1,
      max_hops: 2,
      candidate_limit: 8,
      candidates_updated_at: FIXTURE_TIME,
      revision: 'c3',
      health: healthyHealth(160),
    },
    {
      // Managed chain: owned by the automatic path optimization, hidden from
      // the default chain list (`include_managed=false`), shown only by the
      // node detail access view.
      id: CHAIN_IDS.managed,
      name: 'node-access:nk_healthy',
      enabled: true,
      hops: [],
      mode: 'node',
      landing_node_key: NODE_KEYS.healthy,
      managed: true,
      filter: { countries: [], protocols: [], source_ids: [], tags: [] },
      min_hops: 1,
      max_hops: 2,
      candidate_limit: 4,
      candidates_updated_at: FIXTURE_TIME,
      revision: 'c4',
      health: healthyHealth(40),
    },
  ];
}

export function chainCandidatesFixture(): Map<number, ChainCandidateRecord[]> {
  return new Map([
    [CHAIN_IDS.fixed, []],
    [
      CHAIN_IDS.auto,
      [
        chainCandidateFixture(),
        chainCandidateFixture({
          id: 22,
          slot: 1,
          hops: [NODE_KEYS.unknown],
          path_key: 'jp-direct',
          health: unmeasuredCandidateHealth(),
        }),
        chainCandidateFixture({
          id: 23,
          slot: 2,
          hops: ['nk_stale_a', 'nk_stale_b'],
          path_key: 'stale-two-hop',
          health: {
            state: 'degraded',
            latency_ms: 420,
            ewma_ms: 410,
            p95_ms: 480,
            jitter_ms: 40,
            success_count: 5,
            failure_count: 1,
            consecutive_failures: 1,
            sample_count: 6,
            last_error: 'timeout',
            checked_at: FIXTURE_TIME,
            stale: true,
            source: 'probe',
            cooldown_until: null,
            updated_at: FIXTURE_TIME,
            recent_samples: [
              { at: '2026-12-18T04:30:00Z', latency_ms: 390, ok: true },
              { at: '2026-12-18T04:40:00Z', latency_ms: 0, ok: false },
              { at: '2026-12-18T04:50:00Z', latency_ms: 420, ok: true },
            ],
          },
        }),
      ],
    ],
    [
      CHAIN_IDS.node,
      [
        chainCandidateFixture({
          id: 31,
          chain_id: CHAIN_IDS.node,
          slot: 0,
          hops: [NODE_KEYS.unknown, NODE_KEYS.healthy],
          path_key: `node-${CHAIN_IDS.node}-0`,
          health: {
            state: 'healthy',
            latency_ms: 190,
            ewma_ms: 195,
            p95_ms: 215,
            jitter_ms: 8,
            success_count: 4,
            failure_count: 0,
            consecutive_failures: 0,
            sample_count: 4,
            last_error: '',
            checked_at: FIXTURE_TIME,
            stale: false,
            source: 'probe',
            cooldown_until: null,
            updated_at: FIXTURE_TIME,
            recent_samples: [
              { at: '2026-12-18T04:45:00Z', latency_ms: 188, ok: true },
              { at: '2026-12-18T04:50:00Z', latency_ms: 196, ok: true },
              { at: '2026-12-18T04:55:00Z', latency_ms: 190, ok: true },
              { at: '2026-12-18T05:00:00Z', latency_ms: 190, ok: true },
            ],
          },
        }),
        chainCandidateFixture({
          id: 32,
          chain_id: CHAIN_IDS.node,
          slot: 1,
          hops: [NODE_KEYS.healthy],
          path_key: `node-${CHAIN_IDS.node}-1`,
          health: unmeasuredCandidateHealth(),
        }),
        chainCandidateFixture({
          id: 33,
          chain_id: CHAIN_IDS.node,
          slot: 2,
          hops: [NODE_KEYS.t3, NODE_KEYS.healthy],
          path_key: `node-${CHAIN_IDS.node}-2`,
          health: {
            state: 'degraded',
            latency_ms: 420,
            ewma_ms: 410,
            p95_ms: 480,
            jitter_ms: 40,
            success_count: 5,
            failure_count: 1,
            consecutive_failures: 1,
            sample_count: 6,
            last_error: 'timeout',
            checked_at: FIXTURE_TIME,
            stale: true,
            source: 'probe',
            cooldown_until: null,
            updated_at: FIXTURE_TIME,
            recent_samples: [
              { at: '2026-12-18T04:40:00Z', latency_ms: 400, ok: true },
              { at: '2026-12-18T04:50:00Z', latency_ms: 420, ok: true },
            ],
          },
        }),
        chainCandidateFixture({
          id: 34,
          chain_id: CHAIN_IDS.node,
          slot: 3,
          hops: [NODE_KEYS.unknown, NODE_KEYS.t3, NODE_KEYS.healthy],
          path_key: `node-${CHAIN_IDS.node}-3`,
          health: {
            state: 'unknown',
            latency_ms: null,
            ewma_ms: 0,
            p95_ms: 0,
            jitter_ms: 0,
            success_count: 0,
            failure_count: 0,
            consecutive_failures: 0,
            sample_count: 0,
            last_error: 'engine rebuilding',
            checked_at: null,
            stale: false,
            source: '',
            cooldown_until: null,
            updated_at: FIXTURE_TIME,
            recent_samples: [],
          },
        }),
      ],
    ],
  ]);
}

export function zonesFixture(): Schemas['Zone'][] {
  return [{ country: 'JP', zone: 'Asia/Tokyo', updated_at: FIXTURE_TIME }];
}

export function accountsFixture(): Schemas['Account'][] {
  // The contract never includes the password in Account resources.
  return [
    {
      id: 1,
      entry_id: 1,
      username: 'alice',
      enabled: true,
      target: null,
      revision: 'a1',
    },
  ];
}

export function accountFailoverFixture(
  overrides: Partial<Schemas['AccountFailover']> = {},
): Schemas['AccountFailover'] {
  return {
    enabled: true,
    status: 'keep',
    reason: '',
    detail: '实际路径延迟在保留范围内',
    needs_retest: false,
    missing_evidence: [],
    rank_by: 'latency',
    minimize_reuse: true,
    admission_latency_ms: 300,
    trigger_latency_ms: 600,
    effective_latency_ms: 88,
    exit_ip: '203.0.113.10',
    exit_country: 'hk',
    occupancy: 1,
    source_missing: false,
    services: [],
    last_switch: null,
    ...overrides,
  };
}

/** Password returned only by POST .../reveal (once, no-store). */
export const ACCOUNT_SECRET: Schemas['AccountSecret'] = {
  username: 'alice',
  password: 's3cret-once',
};

export function sourceFixture(overrides: Partial<Schemas['Source']> = {}): Schemas['Source'] {
  return {
    id: 1,
    name: 'Mock 订阅',
    url: 'https://example.invalid/sub.yaml',
    kind: 'url',
    enabled: true,
    schedule: { interval_seconds: 3600 },
    priority: 0,
    options: {
      user_agent: 'proxy-pool-e2e/1.0',
      timeout_ms: 20_000,
      max_bytes: 4_194_304,
      header_names: [],
      suspect_min_ratio: 0.6,
    },
    state: {
      etag: 'etag-1',
      last_modified: '',
      last_run_id: 11,
      last_sha256: 'a'.repeat(64),
      last_ok_at: FIXTURE_TIME,
      node_count: 2,
      next_attempt_at: null,
    },
    revision: 's1',
    ...overrides,
  };
}

export function sourcesFixture(): Schemas['Source'][] {
  return [
    sourceFixture(),
    sourceFixture({
      id: 2,
      name: 'Suspect 订阅',
      url: 'https://example.invalid/suspect.yaml',
      state: {
        etag: 'etag-2',
        last_modified: '',
        last_run_id: 21,
        last_sha256: 'b'.repeat(64),
        last_ok_at: FIXTURE_TIME,
        node_count: 1,
        next_attempt_at: null,
      },
      revision: 's2',
    }),
  ];
}

function nodeRef(name: string, key: string): Schemas['NodeRef'] {
  return { key, name, protocol: 'vmess', server: `${key}.example.invalid`, port: 443 };
}

export function sourceRunsFixture(): Record<number, Schemas['SourceRun']> {
  return {
    11: {
      id: 11,
      source_id: 1,
      state: 'applied',
      trigger: 'manual',
      started_at: FIXTURE_TIME,
      finished_at: FIXTURE_TIME,
      fetched_bytes: 1024,
      sha256: 'a'.repeat(64),
      node_count: 2,
      prev_node_count: 2,
      diff: {
        added: [],
        removed: [],
        changed: [],
        unchanged: [nodeRef('节点-未测速', NODE_KEYS.unknown), nodeRef('节点-健康', NODE_KEYS.healthy)],
      },
      skipped: [],
      error: '',
      not_modified: false,
    },
    21: {
      id: 21,
      source_id: 2,
      state: 'suspect',
      trigger: 'schedule',
      started_at: FIXTURE_TIME,
      finished_at: FIXTURE_TIME,
      fetched_bytes: 512,
      sha256: 'b'.repeat(64),
      node_count: 1,
      prev_node_count: 5,
      diff: {
        added: [nodeRef('幸存节点', 'nk_kept')],
        removed: [
          nodeRef('消失节点-1', 'nk_gone_1'),
          nodeRef('消失节点-2', 'nk_gone_2'),
          nodeRef('消失节点-3', 'nk_gone_3'),
          nodeRef('消失节点-4', 'nk_gone_4'),
        ],
        changed: [],
        unchanged: [],
      },
      skipped: [],
      error: '',
      not_modified: false,
    },
  };
}

export function settingsFixture(): Schemas['Settings'] {
  return {
    revision: 'rev-1',
    probe_latency_url: 'https://www.gstatic.com/generate_204',
    probe_latency_urls: ['https://www.gstatic.com/generate_204'],
    probe_ip_url: 'https://api.example.invalid/ip',
    probe_ip_urls: ['https://api.example.invalid/ip'],
    probe_timeout_ms: 5000,
    probe_concurrency: 8,
    probe_interval_s: 900,
    probe_down_after: 3,
    probe_round_suspect_ratio: 0.8,
    engine_drain_timeout_s: 30,
    default_source_user_agent: 'proxy-pool-e2e/1.0',
    default_source_timeout_ms: 20_000,
    default_source_max_bytes: 4_194_304,
    default_source_suspect_ratio: 0.6,
    dns_servers: [],
    dns_strategy: 'prefer_ipv4',
    dns_disable_cache: true,
    dns_timeout_ms: 3000,
    probe_geo_url:
      'http://ip-api.com/batch?fields=status,message,query,countryCode,city,lat,lon,timezone,isp,org,as,asname,proxy,hosting,mobile',
    probe_geo_fallback_url: 'https://ipwho.is/{ip}',
    probe_geo_ttl_s: 21600,
    auto_chain_tolerance_ms: 50,
    auto_chain_probe_interval_s: 0,
    log_level: 'info',
  };
}

export function statusFixture(
  counts: Schemas['CatalogCounts'],
  engine: Schemas['EngineStatus'],
): Schemas['StatusResponse'] {
  return {
    ok: true,
    version: '1.2.3-e2e',
    commit: 'deadbeef',
    go_version: 'go1.27.4',
    uptime_s: 125,
    engine,
    counts,
    health: { total: 2, healthy: 1, degraded: 0, down: 0, unknown: 1, stale: 0 },
  };
}

export function engineFixture(): Schemas['EngineStatus'] {
  return {
    hash: 'engine-hash-e2e',
    state: 'ready',
    generation: 3,
    outbounds: 5,
    since: FIXTURE_TIME,
    last_error: '',
  };
}

export function operationFixture(overrides: Partial<Schemas['Operation']> = {}): Schemas['Operation'] {
  return {
    id: 'op-seed',
    kind: 'source.refresh',
    state: 'queued',
    progress: { done: 0, total: 1 },
    result: null,
    error: null,
    created_at: FIXTURE_TIME,
    started_at: null,
    finished_at: null,
    ...overrides,
  };
}

export function nodeAccessHealthFixture(
  overrides: Partial<Schemas['ChainCandidateHealth']> = {},
): Schemas['ChainCandidateHealth'] {
  return {
    state: 'healthy',
    latency_ms: 40,
    ewma_ms: 40,
    p95_ms: 44,
    jitter_ms: 2,
    success_count: 5,
    failure_count: 0,
    consecutive_failures: 0,
    sample_count: 5,
    last_error: '',
    checked_at: FIXTURE_TIME,
    stale: false,
    source: 'probe',
    cooldown_until: null,
    updated_at: FIXTURE_TIME,
    recent_samples: [],
    ...overrides,
  };
}

export function unmeasuredNodeAccessHealth(): Schemas['ChainCandidateHealth'] {
  return nodeAccessHealthFixture({
    state: 'unknown',
    latency_ms: null,
    ewma_ms: 0,
    p95_ms: 0,
    jitter_ms: 0,
    success_count: 0,
    failure_count: 0,
    consecutive_failures: 0,
    sample_count: 0,
    last_error: '',
    checked_at: null,
  });
}

export function nodeAccessPathFixture(
  overrides: Partial<Schemas['NodeAccessPath']> = {},
): Schemas['NodeAccessPath'] {
  return {
    path_key: 'node-4-1',
    hops: [NODE_KEYS.unknown, NODE_KEYS.healthy],
    prefix: [NODE_KEYS.unknown],
    direct: false,
    selected: false,
    latency_ms: 40,
    ewma_ms: 40,
    p95_ms: 44,
    state: 'healthy',
    sample_count: 5,
    success_count: 5,
    failure_count: 0,
    stale: false,
    checked_at: FIXTURE_TIME,
    source: 'probe',
    ...overrides,
  };
}

export function nodeAccessCandidateFixture(
  overrides: Partial<Schemas['NodeAccessCandidate']> = {},
): Schemas['NodeAccessCandidate'] {
  return {
    path_key: 'node-4-1',
    hops: [NODE_KEYS.unknown, NODE_KEYS.healthy],
    prefix: [NODE_KEYS.unknown],
    slot: 1,
    active: true,
    selected: false,
    health: nodeAccessHealthFixture(),
    ...overrides,
  };
}

export function nodeAccessFixture(
  overrides: Partial<Schemas['NodeAccessView']> = {},
): Schemas['NodeAccessView'] {
  return {
    node_key: NODE_KEYS.healthy,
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
    ...overrides,
  };
}

/**
 * Node-access views for the four fixture nodes, covering the visible states:
 * optimized transit, direct with unmeasured transit, unavailable landing and
 * disabled. `pending_engine` and the other reason codes are exercised by the
 * component tests and by overriding one entry in a Playwright test.
 */
export function nodeAccessFixtures(): Record<string, Schemas['NodeAccessView']> {
  const healthyDirectPath = nodeAccessPathFixture({
    path_key: 'node-4-0',
    hops: [NODE_KEYS.healthy],
    prefix: [],
    direct: true,
    selected: false,
    latency_ms: 280,
    ewma_ms: 280,
    p95_ms: 300,
    sample_count: 4,
    success_count: 4,
  });
  const healthyTransitPath = nodeAccessPathFixture({
    path_key: 'node-4-1',
    hops: [NODE_KEYS.unknown, NODE_KEYS.healthy],
    prefix: [NODE_KEYS.unknown],
    direct: false,
    selected: true,
    latency_ms: 40,
    ewma_ms: 40,
    p95_ms: 44,
    sample_count: 5,
    success_count: 5,
  });
  const unknownDirectPath = nodeAccessPathFixture({
    path_key: 'node-5-0',
    hops: [NODE_KEYS.unknown],
    prefix: [],
    direct: true,
    selected: true,
    latency_ms: 180,
    ewma_ms: 180,
    p95_ms: 200,
    sample_count: 3,
    success_count: 3,
  });
  const t3DirectPath = nodeAccessPathFixture({
    path_key: 'node-6-0',
    hops: [NODE_KEYS.t3],
    prefix: [],
    direct: true,
    selected: false,
    latency_ms: null,
    ewma_ms: 0,
    p95_ms: 0,
    state: 'down',
    sample_count: 3,
    success_count: 0,
    failure_count: 3,
  });

  return {
    [NODE_KEYS.healthy]: nodeAccessFixture({
      node_key: NODE_KEYS.healthy,
      state: 'optimized',
      reason_code: 'transit_faster',
      detail: '中转快于直连，当前经 nk_unknown 中转',
      demand: true,
      managed: true,
      chain_id: CHAIN_IDS.managed,
      chain_enabled: true,
      candidates_updated_at: FIXTURE_TIME,
      current: healthyTransitPath,
      direct: healthyDirectPath,
      gain_ms: 240,
      gain_percent: 85.7,
      measured_at: FIXTURE_TIME,
      candidates: [
        nodeAccessCandidateFixture({
          path_key: 'node-4-0',
          hops: [NODE_KEYS.healthy],
          prefix: [],
          slot: 0,
          health: nodeAccessHealthFixture({
            latency_ms: 280,
            ewma_ms: 280,
            p95_ms: 300,
            sample_count: 4,
            success_count: 4,
          }),
        }),
        nodeAccessCandidateFixture({
          path_key: 'node-4-1',
          slot: 1,
          selected: true,
          health: nodeAccessHealthFixture({
            latency_ms: 40,
            ewma_ms: 40,
            p95_ms: 44,
          }),
        }),
        nodeAccessCandidateFixture({
          path_key: 'node-4-2',
          hops: [NODE_KEYS.t3, NODE_KEYS.healthy],
          prefix: [NODE_KEYS.t3],
          slot: 2,
          health: unmeasuredNodeAccessHealth(),
        }),
      ],
    }),
    [NODE_KEYS.unknown]: nodeAccessFixture({
      node_key: NODE_KEYS.unknown,
      state: 'direct',
      reason_code: 'transit_unmeasured',
      detail: '中转路径尚未测量，暂用直连',
      demand: true,
      managed: true,
      chain_id: 5,
      chain_enabled: true,
      candidates_updated_at: FIXTURE_TIME,
      current: unknownDirectPath,
      direct: unknownDirectPath,
      gain_ms: null,
      gain_percent: null,
      measured_at: FIXTURE_TIME,
      candidates: [
        nodeAccessCandidateFixture({
          path_key: 'node-5-0',
          hops: [NODE_KEYS.unknown],
          prefix: [],
          slot: 0,
          selected: true,
          health: nodeAccessHealthFixture({
            latency_ms: 180,
            ewma_ms: 180,
            p95_ms: 200,
            sample_count: 3,
            success_count: 3,
          }),
        }),
        nodeAccessCandidateFixture({
          path_key: 'node-5-1',
          hops: [NODE_KEYS.healthy, NODE_KEYS.unknown],
          prefix: [NODE_KEYS.healthy],
          slot: 1,
          health: unmeasuredNodeAccessHealth(),
        }),
      ],
    }),
    [NODE_KEYS.t3]: nodeAccessFixture({
      node_key: NODE_KEYS.t3,
      state: 'unavailable',
      reason_code: 'landing_unavailable',
      detail: '落地节点直连不可用且无可用中转路径',
      demand: true,
      managed: true,
      chain_id: 6,
      chain_enabled: true,
      candidates_updated_at: FIXTURE_TIME,
      current: null,
      direct: t3DirectPath,
      gain_ms: null,
      gain_percent: null,
      measured_at: null,
      candidates: [
        nodeAccessCandidateFixture({
          path_key: 'node-6-0',
          hops: [NODE_KEYS.t3],
          prefix: [],
          slot: 0,
          health: nodeAccessHealthFixture({
            state: 'down',
            latency_ms: null,
            ewma_ms: 0,
            p95_ms: 0,
            jitter_ms: 0,
            success_count: 0,
            failure_count: 3,
            consecutive_failures: 3,
            sample_count: 3,
            last_error: 'dial timeout',
          }),
        }),
        nodeAccessCandidateFixture({
          path_key: 'node-6-1',
          hops: [NODE_KEYS.healthy, NODE_KEYS.t3],
          prefix: [NODE_KEYS.healthy],
          slot: 1,
          health: unmeasuredNodeAccessHealth(),
        }),
      ],
    }),
    [NODE_KEYS.disabled]: nodeAccessFixture({
      node_key: NODE_KEYS.disabled,
      state: 'disabled',
      reason_code: 'disabled',
      detail: '节点已禁用，不参与自动路径优化',
      demand: false,
      managed: false,
      chain_id: null,
      chain_enabled: false,
      candidates_updated_at: null,
      current: null,
      direct: null,
      gain_ms: null,
      gain_percent: null,
      measured_at: null,
      candidates: [],
    }),
  };
}
