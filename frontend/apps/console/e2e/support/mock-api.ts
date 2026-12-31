import type { Page, Route } from '@playwright/test';
import {
  ACCOUNT_SECRET,
  FIXTURE_TIME,
  accountsFixture,
  nodeAccessLandingsFixture,
  entriesFixture,
  engineFixture,
  health,
  MOCK_TOKEN,
  NODE_KEYS,
  nodeBases,
  nodeAccessFixture,
  nodeAccessFixtures,
  nodeQualityFixtures,
  nodeStatusView,
  operationFixture,
  profileFixture,
  settingsFixture,
  sourceRunsFixture,
  sourcesFixture,
  statusFixture,
  zonesFixture,
  type NodeQualityFields,
  type Schemas,
} from './fixtures';

interface RecordedRequest {
  method: string;
  path: string;
}

function problemBody(
  status: number,
  code: string,
  title: string,
  detail: string,
  instance: string,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    type: 'about:blank',
    title,
    status,
    code,
    detail,
    instance,
    trace_id: `trace-${code}-${status}`,
    ...extra,
  };
}

function revisionFromIfMatch(value: string | undefined): string | null {
  if (!value) return null;
  let revision = value.trim();
  if (revision.startsWith('W/')) revision = revision.slice(2);
  if (revision.startsWith('"') && revision.endsWith('"')) {
    revision = revision.slice(1, -1);
  }
  return revision;
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string');
}

function isNumberArray(value: unknown): value is number[] {
  return (
    Array.isArray(value) &&
    value.every((item) => typeof item === 'number' && Number.isFinite(item))
  );
}

function emptyEntryFilter(): Schemas['EntryFilter'] {
  return {
    countries: [],
    exclude_countries: [],
    protocols: [],
    source_ids: [],
    tags: [],
    ip_families: [],
    max_latency_ms: null,
    quality_tiers: [],
    required_services: [],
  };
}

function parseEntryFilter(
  value: unknown,
  base: Schemas['EntryFilter'],
): Schemas['EntryFilter'] {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return base;
  }
  const raw = value as Record<string, unknown>;
  const strings = (input: unknown, fallback: string[] | undefined): string[] | undefined =>
    isStringArray(input) ? input.map((item) => item.trim()).filter(Boolean) : fallback;
  const numbers = (input: unknown, fallback: number[] | undefined): number[] | undefined =>
    isNumberArray(input) ? [...input] : fallback;
  return {
    countries: strings(raw.countries, [...base.countries]) ?? [],
    protocols: strings(raw.protocols, [...base.protocols]) ?? [],
    source_ids: numbers(raw.source_ids, [...base.source_ids]) ?? [],
    tags: strings(raw.tags, [...base.tags]) ?? [],
    exclude_countries: strings(raw.exclude_countries, base.exclude_countries),
    ip_families: Array.isArray(raw.ip_families)
      ? (raw.ip_families.filter(
          (family): family is 'v4' | 'v6' => family === 'v4' || family === 'v6',
        ) as ('v4' | 'v6')[])
      : base.ip_families,
    max_latency_ms:
      raw.max_latency_ms === null || typeof raw.max_latency_ms === 'number'
        ? (raw.max_latency_ms as number | null)
        : base.max_latency_ms,
    quality_tiers: Array.isArray(raw.quality_tiers)
      ? (raw.quality_tiers.filter(
          (tier): tier is 1 | 2 | 3 => tier === 1 || tier === 2 || tier === 3,
        ) as (1 | 2 | 3)[])
      : base.quality_tiers,
    required_services: Array.isArray(raw.required_services)
      ? (raw.required_services.filter(
          (service): service is 'openai' | 'anthropic' | 'gemini' | 'grok' | 'workbuddy' =>
            service === 'openai' ||
            service === 'anthropic' ||
            service === 'gemini' ||
            service === 'grok' ||
            service === 'workbuddy',
        ) as ('openai' | 'anthropic' | 'gemini' | 'grok' | 'workbuddy')[])
      : base.required_services,
  };
}

function parseEntryFailover(
  value: unknown,
): Schemas['EntryFailover'] | null | undefined {
  if (value === null) return null;
  if (typeof value !== 'object' || Array.isArray(value)) return undefined;
  const raw = value as Record<string, unknown>;
  const rank =
    raw.rank_by === 'country' || raw.rank_by === 'quality' ? raw.rank_by : 'latency';
  const countryOrder = isStringArray(raw.country_order)
    ? raw.country_order.map((code) => code.toUpperCase())
    : undefined;
  return {
    rank_by: rank,
    minimize_reuse: raw.minimize_reuse === true,
    ...(countryOrder && countryOrder.length > 0 ? { country_order: countryOrder } : {}),
  };
}

/**
 * In-memory API fixture for the console E2E suite.
 *
 * Installed with a page.route pattern for `/api/v1` (plus `/readyz`) so the UI runs
 * against the real production bundle without a Go backend. It intentionally
 * enforces the bearer token (like the real contract) and returns RFC 9457
 * `application/problem+json` for errors, so missing auth / bad revisions show
 * up as test failures instead of silent 200s.
 *
 * Mutations are stateful within one test: creating an entry, toggling a
 * checkbox, saving settings or approving a suspect run all change what the
 * next GET returns.
 */
export class MockApi {
  readonly requests: RecordedRequest[] = [];

  entries: Schemas['Entry'][] = entriesFixture();
  nodeAccessLandings: Schemas['NodeAccessLanding'][] = nodeAccessLandingsFixture();
  nodeQuality: Record<string, NodeQualityFields> = nodeQualityFixtures();
  nodeAccess: Record<string, Schemas['NodeAccessView']> = nodeAccessFixtures();
  zones: Schemas['Zone'][] = zonesFixture();
  nodes: Schemas['NodeBase'][] = nodeBases();
  nodeStatus: Schemas['NodeStatusView'] = nodeStatusView();
  accounts: Schemas['Account'][] = accountsFixture();
  sources: Schemas['Source'][] = sourcesFixture();
  runs: Record<number, Schemas['SourceRun']> = sourceRunsFixture();
  settings: Schemas['Settings'] = settingsFixture();

  private readonly engine: Schemas['EngineStatus'] = engineFixture();
  private readonly operations = new Map<string, Schemas['Operation']>();
  private readonly operationPolls = new Map<string, number>();
  private readonly operationResults = new Map<string, () => Record<string, unknown>>();
  private operationSeq = 0;
  private entrySeq = 1;
  private entryRevision = 1;
  private nodeRevision = 2;
  private accountSeq = 1;
  private settingsRevision = 1;

  /** Test hook: make the next PATCH /settings return 412 (stale revision). */
  failNextSettingsPatch = false;
  /** Number of POST .../reveal calls seen (assert single reveal in tests). */
  revealCount = 0;

  async install(page: Page): Promise<void> {
    await page.route('**/api/v1/**', (route) => this.handle(route));
    await page.route('**/readyz', (route) => this.handleReadyz(route));
  }

  // ---------------------------------------------------------------- requests

  private async handle(route: Route): Promise<void> {
    const request = route.request();
    const url = new URL(request.url());
    const method = request.method();
    this.requests.push({ method, path: url.pathname });

    try {
      const auth = request.headers()['authorization'] ?? '';
      if (auth !== `Bearer ${MOCK_TOKEN}`) {
        await this.problem(route, 401, 'unauthenticated', '未认证', 'Bearer token 无效或缺失', url.pathname, {}, {
          'www-authenticate': 'Bearer',
        });
        return;
      }

      // The SSE client would otherwise retry forever against a fixture that
      // cannot hold a streaming connection open. 403 stops the connection
      // without clearing the session (401 would log the user out).
      if (url.pathname === '/api/v1/stream') {
        await this.problem(route, 403, 'forbidden', '已禁用', 'E2E 夹具不使用 SSE 流', url.pathname);
        return;
      }

      await this.dispatch(route, method, url, await this.readBody(request));
    } catch (error) {
      await this.respond(route, 500, { error: String(error) });
    }
  }

  private async handleReadyz(route: Route): Promise<void> {
    this.requests.push({ method: route.request().method(), path: '/readyz' });
    await this.respond(route, 200, { ready: true, version: '1.2.3-e2e', engine: this.engine });
  }

  private async readBody(request: {
    postData: () => string | null;
  }): Promise<Record<string, unknown>> {
    const raw = request.postData();
    if (!raw) return {};
    try {
      const parsed: unknown = JSON.parse(raw);
      return typeof parsed === 'object' && parsed !== null ? (parsed as Record<string, unknown>) : {};
    } catch {
      return {};
    }
  }

  // ---------------------------------------------------------------- dispatch

  private async dispatch(
    route: Route,
    method: string,
    url: URL,
    body: Record<string, unknown>,
  ): Promise<void> {
    const [s0, s1, s2, s3, s4] = url.pathname
      .replace(/^\/api\/v1\/?/, '')
      .split('/')
      .filter(Boolean)
      .map((part) => decodeURIComponent(part));

    const get = method === 'GET';
    const post = method === 'POST';
    const patch = method === 'PATCH';

    if (s0 === 'auth' && s1 === 'session' && get && s2 === undefined) {
      await this.respond(route, 200, { authenticated: true, kind: 'bootstrap' });
      return;
    }

    if (s0 === 'status' && get && s1 === undefined) {
      await this.respond(route, 200, this.status());
      return;
    }
    if (s0 === 'snapshot' && get && s1 === undefined) {
      await this.respond(route, 200, this.snapshot());
      return;
    }
    if (s0 === 'node-status' && get && s1 === undefined) {
      await this.respond(route, 200, this.nodeStatus);
      return;
    }

    if (s0 === 'operations' && s1 !== undefined && get && s2 === undefined) {
      const operation = this.pollOperation(s1);
      if (!operation) {
        await this.notFound(route, url, `operation ${s1}`);
        return;
      }
      await this.respond(route, 200, operation);
      return;
    }
    if (s0 === 'engine' && s1 === 'reconcile' && post) {
      await this.respondAccepted(route, this.createOperation('engine.reconcile'));
      return;
    }

    if (s0 === 'nodes') {
      await this.handleNodes(route, method, url, body, s1, s2, s3);
      return;
    }

    if (s0 === 'entries') {
      await this.handleEntries(route, method, url, body, s1, s2, s3, s4);
      return;
    }

    if (s0 === 'zones' && get && s1 === undefined) {
      await this.respond(route, 200, { items: this.zones });
      return;
    }

    if (s0 === 'sources') {
      await this.handleSources(route, method, url, body, s1, s2, s3, s4);
      return;
    }

    if (s0 === 'settings' && s1 === undefined) {
      if (get) {
        await this.respond(route, 200, this.settings);
        return;
      }
      if (patch) {
        await this.handleSettingsPatch(route, url, body);
        return;
      }
    }

    await this.problem(route, 404, 'not_found', 'Not Found', `未模拟的接口：${method} ${url.pathname}`, url.pathname);
  }

  // ------------------------------------------------------------------ nodes

  // ---------------------------------------------------------------- chains

  private async handleNodes(
    route: Route,
    method: string,
    url: URL,
    body: Record<string, unknown>,
    s1: string | undefined,
    s2: string | undefined,
    s3: string | undefined,
  ): Promise<void> {
    if (s1 === undefined && method === 'GET') {
      await this.respond(route, 200, {
        items: this.nodes.map((node) => this.nodeFor(node)),
        next_cursor: null,
      });
      return;
    }
    if (s1 === 'bulk' && method === 'POST') {
      const keys = Array.isArray(body.keys) ? body.keys.map(String) : [];
      const patch = (body.patch ?? {}) as Record<string, unknown>;
      const updated = keys
        .map((key) => this.patchNode(key, patch))
        .filter((node): node is Schemas['Node'] => node !== null);
      await this.respond(route, 200, { items: updated, updated: updated.length });
      return;
    }
    if (s1 === 'probe' && method === 'POST') {
      await this.respondAccepted(route, this.createOperation('node.probe'));
      return;
    }
    if (s1 !== undefined && s2 === 'profile' && method === 'GET') {
      if (s1 === NODE_KEYS.healthy) {
        await this.respond(route, 200, profileFixture());
        return;
      }
      await this.notFound(route, url, `profile ${s1}`);
      return;
    }
    if (s1 !== undefined && s2 === 'access' && method === 'GET') {
      const node = this.nodes.find((item) => item.key === s1);
      if (!node) {
        await this.notFound(route, url, `node ${s1}`);
        return;
      }
      await this.respond(
        route,
        200,
        this.nodeAccess[s1] ?? nodeAccessFixture({ node_key: s1 }),
      );
      return;
    }
    if (s1 !== undefined && s2 === 'access' && s3 === 'measure' && method === 'POST') {
      const node = this.nodes.find((item) => item.key === s1);
      if (!node) {
        await this.notFound(route, url, `node ${s1}`);
        return;
      }
      const current = this.nodeAccess[s1] ?? nodeAccessFixture({ node_key: s1 });
      const refreshed: Schemas['NodeAccessView'] = {
        ...current,
        stale: false,
        waiting_reason: null,
        waiting_detail: '',
        last_attempt_at: FIXTURE_TIME,
        measured_at: FIXTURE_TIME,
      };
      const created = current.managed !== true;
      await this.respondAccepted(
        route,
        this.createOperation('node.access_measure', {
          result: () => {
            this.nodeAccess = { ...this.nodeAccess, [s1]: refreshed };
            return {
              node_key: s1,
              created,
              managed: refreshed.managed === true,
              probed: true,
              waiting_reason: refreshed.waiting_reason ?? null,
              view: refreshed,
            };
          },
        }),
      );
      return;
    }
    if (s1 !== undefined && s2 === undefined && method === 'GET') {
      const node = this.nodes.find((item) => item.key === s1);
      if (!node) {
        await this.notFound(route, url, `node ${s1}`);
        return;
      }
      await this.respond(route, 200, this.nodeFor(node));
      return;
    }
    if (s1 !== undefined && s2 === 'probe' && method === 'POST') {
      await this.respondAccepted(route, this.createOperation('node.probe'));
      return;
    }
    if (s1 !== undefined && s2 === undefined && method === 'PATCH') {
      const updated = this.patchNode(s1, body, revisionFromIfMatch(route.request().headers()['if-match']));
      if (!updated) {
        await this.notFound(route, url, `node ${s1}`);
        return;
      }
      await this.respond(route, 200, updated);
      return;
    }
    await this.problem(route, 404, 'not_found', 'Not Found', `未模拟的接口：${method} ${url.pathname}`, url.pathname);
  }

  private patchNode(
    key: string,
    patch: Record<string, unknown>,
    expectedRevision?: string | null,
  ): Schemas['Node'] | null {
    const index = this.nodes.findIndex((node) => node.key === key);
    if (index === -1) return null;
    const current = this.nodes[index];
    if (expectedRevision != null && expectedRevision !== current.revision) return null;

    const next: Schemas['NodeBase'] = {
      ...current,
      disabled: typeof patch.disabled === 'boolean' ? patch.disabled : current.disabled,
      tags: Array.isArray(patch.tags) ? patch.tags.map(String) : current.tags,
      note: typeof patch.note === 'string' ? patch.note : current.note,
      country: typeof patch.country === 'string' ? patch.country : current.country,
      revision: `n${++this.nodeRevision}`,
    };
    this.nodes = this.nodes.map((node, nodeIndex) => (nodeIndex === index ? next : node));
    return this.nodeFor(next);
  }

  private nodeFor(base: Schemas['NodeBase']): Schemas['Node'] {
    const status = this.nodeStatus.items.find((item) => item.node_key === base.key);
    return {
      ...base,
      health: status?.health ?? health(),
      profile: status?.profile ?? null,
      ...(this.nodeQuality[base.key] ?? {}),
    };
  }

  // ---------------------------------------------------------------- entries

  private async handleEntries(
    route: Route,
    method: string,
    url: URL,
    body: Record<string, unknown>,
    s1: string | undefined,
    s2: string | undefined,
    s3: string | undefined,
    s4: string | undefined,
  ): Promise<void> {
    if (s1 === undefined && method === 'GET') {
      await this.respond(route, 200, { items: this.entries, next_cursor: null });
      return;
    }
    if (s1 === undefined && method === 'POST') {
      const entry = this.createEntry(body);
      await this.respond(route, 201, entry);
      return;
    }
    if (s1 === undefined) {
      await this.problem(route, 405, 'validation_failed', 'Method Not Allowed', method, url.pathname);
      return;
    }

    const entryId = Number(s1);
    const entry = this.entries.find((item) => item.id === entryId);

    if (s2 === undefined) {
      if (!entry) {
        await this.notFound(route, url, `entry ${s1}`);
        return;
      }
      if (method === 'PATCH') {
        const ifMatch = revisionFromIfMatch(route.request().headers()['if-match']);
        if (ifMatch !== entry.revision) {
          await this.preconditionFailed(route, url, entry.revision);
          return;
        }
        const failover =
          body.failover !== undefined ? parseEntryFailover(body.failover) : entry.failover;
        const updated: Schemas['Entry'] = {
          ...entry,
          name: typeof body.name === 'string' ? body.name : entry.name,
          listen_host: typeof body.listen_host === 'string' ? body.listen_host : entry.listen_host,
          port: typeof body.port === 'number' ? body.port : entry.port,
          enabled: typeof body.enabled === 'boolean' ? body.enabled : entry.enabled,
          strategy: (typeof body.strategy === 'string'
            ? body.strategy
            : entry.strategy) as Schemas['Entry']['strategy'],
          filter: body.filter !== undefined ? parseEntryFilter(body.filter, entry.filter) : entry.filter,
          ...(failover !== undefined ? { failover } : {}),
          revision: `e${++this.entryRevision}`,
          updated_at: FIXTURE_TIME,
        };
        this.entries = this.entries.map((item) => (item.id === entryId ? updated : item));
        await this.respond(route, 200, updated);
        return;
      }
      if (method === 'DELETE') {
        const ifMatch = revisionFromIfMatch(route.request().headers()['if-match']);
        if (ifMatch !== entry.revision) {
          await this.preconditionFailed(route, url, entry.revision);
          return;
        }
        this.entries = this.entries.filter((item) => item.id !== entryId);
        await route.fulfill({ status: 204, body: '' });
        return;
      }
      await this.problem(route, 405, 'validation_failed', 'Method Not Allowed', method, url.pathname);
      return;
    }

    if (!entry) {
      await this.notFound(route, url, `entry ${s1}`);
      return;
    }

    if (s2 === 'probe' && s3 === undefined && method === 'POST') {
      await this.respondAccepted(route, this.createOperation('entry.probe'));
      return;
    }

    if (s2 === 'candidates' && s3 === undefined && method === 'GET') {
      await this.respond(route, 200, this.entryCandidates(entry));
      return;
    }

    if (s2 === 'accounts') {
      await this.handleAccounts(route, method, url, body, entry, s3, s4);
      return;
    }

    await this.problem(route, 404, 'not_found', 'Not Found', `未模拟的接口：${method} ${url.pathname}`, url.pathname);
  }

  private createEntry(body: Record<string, unknown>): Schemas['Entry'] {
    const id = ++this.entrySeq;
    const failover = parseEntryFailover(body.failover);
    const entry: Schemas['Entry'] = {
      id,
      name: typeof body.name === 'string' && body.name ? body.name : `条目 ${id}`,
      listen_host: typeof body.listen_host === 'string' ? body.listen_host : '127.0.0.1',
      port: typeof body.port === 'number' ? body.port : 1080 + id,
      enabled: typeof body.enabled === 'boolean' ? body.enabled : true,
      strategy: (typeof body.strategy === 'string' ? body.strategy : 'rotate') as Schemas['Entry']['strategy'],
      filter: parseEntryFilter(body.filter, emptyEntryFilter()),
      system_slot: '',
      category_id: typeof body.category_id === 'number' ? body.category_id : null,
      ...(failover !== undefined ? { failover } : {}),
      listener: { state: 'running', error: '', since: FIXTURE_TIME },
      revision: `e${++this.entryRevision}`,
      created_at: FIXTURE_TIME,
      updated_at: FIXTURE_TIME,
    };
    this.entries = [...this.entries, entry];
    return entry;
  }

  /** Measured exit IP of the node an account is pinned to, or '' when unknown. */
  private accountExitIp(account: Schemas['Account']): string {
    const key = account.target?.node_key ?? '';
    if (!key) return '';
    return (
      this.nodeStatus.items.find((item) => item.node_key === key)?.profile?.exit_ip ?? ''
    );
  }

  /**
   * Server-computed failover view for a node-bound account on a port with
   * failover enabled. A test that sets `account.failover` explicitly keeps its
   * own evidence; otherwise the view follows the entry's policy and the node
   * fixtures.
   */
  private accountView(account: Schemas['Account']): Schemas['Account'] {
    const entry = this.entries.find((item) => item.id === account.entry_id);
    if (!entry || entry.failover == null || account.target == null) return account;
    if (account.failover !== undefined) return account;
    return { ...account, failover: this.accountFailover(account, entry) };
  }

  private accountFailover(
    account: Schemas['Account'],
    entry: Schemas['Entry'],
  ): Schemas['AccountFailover'] {
    const policy = entry.failover;
    const enabled = policy != null;
    const targetKey = account.target?.node_key ?? '';
    const status = this.nodeStatus.items.find((item) => item.node_key === targetKey);
    const exitIp = status?.profile?.exit_ip ?? '';
    const exitCountry = (
      status?.profile?.country ??
      this.nodes.find((node) => node.key === targetKey)?.country ??
      ''
    ).toLowerCase();
    const admission = entry.filter.max_latency_ms ?? null;
    const occupancy =
      exitIp === ''
        ? 0
        : this.accounts.filter(
            (item) =>
              item.entry_id === entry.id &&
              item.enabled &&
              this.accountExitIp(item) === exitIp,
          ).length;
    const services = (entry.filter.required_services ?? []).map((service) => ({
      service,
      status: 'pass' as const,
      checked_at: FIXTURE_TIME,
      fresh: true,
      stale: false,
      stale_reason: '' as const,
    }));
    return {
      enabled,
      status: enabled ? 'keep' : 'fixed',
      reason: '',
      detail: enabled ? '实际路径延迟在保留范围内' : '',
      needs_retest: false,
      missing_evidence: [],
      rank_by: policy?.rank_by ?? 'latency',
      minimize_reuse: policy?.minimize_reuse ?? false,
      admission_latency_ms: admission,
      trigger_latency_ms: admission != null ? admission * 2 : null,
      effective_latency_ms: status?.health.latency_ms ?? null,
      exit_ip: exitIp,
      exit_country: exitCountry,
      occupancy,
      source_missing: false,
      services,
      last_switch: null,
    };
  }

  /**
   * Candidate view for one entry: every port returns its filtered node pool;
   * a port with failover enabled also carries the account-impact preview.
   */
  private entryCandidates(entry: Schemas['Entry']): Schemas['EntryCandidates'] {
    const filter = entry.filter;
    const accounts = this.accounts.filter((account) => account.entry_id === entry.id);
    const eligibleItems: Schemas['EntryCandidate'][] = this.nodes
          .filter((node) => !node.disabled)
          .filter(
            (node) =>
              filter.countries.length === 0 || filter.countries.includes(node.country),
          )
          .filter((node) => !(filter.exclude_countries ?? []).includes(node.country))
          .filter(
            (node) =>
              filter.protocols.length === 0 || filter.protocols.includes(node.protocol),
          )
          .filter(
            (node) =>
              filter.tags.length === 0 ||
              node.tags.some((tag) => filter.tags.includes(tag)),
          )
          .filter(
            (node) =>
              filter.source_ids.length === 0 ||
              node.sources.some((source) => filter.source_ids.includes(source.source_id)),
          )
          .map((node) => {
            const status = this.nodeStatus.items.find(
              (item) => item.node_key === node.key,
            );
            const access = status?.access;
            const effectiveLatency =
              access && access.latency_fresh && typeof access.effective_latency_ms === 'number'
                ? access.effective_latency_ms
                : null;
            const pathType = access?.path_type ?? 'unknown';
            const exitIp = status?.profile?.exit_ip ?? '';
            const exitCountry = (
              status?.profile?.country ?? node.country
            ).toLowerCase();
            const services = (filter.required_services ?? []).map((service) => ({
              service,
              status: 'pass' as const,
              checked_at: FIXTURE_TIME,
              fresh: true,
              stale: false,
              stale_reason: '' as const,
            }));
            const occupancy =
              exitIp === ''
                ? 0
                : accounts.filter(
                    (account) =>
                      account.enabled && this.accountExitIp(account) === exitIp,
                  ).length;
            return {
              node_key: node.key,
              name: node.name,
              protocol: node.protocol,
              country: node.country,
              ip_family: exitIp === '' ? '' : exitIp.includes(':') ? 'v6' : 'v4',
              quality_tier: this.nodeQuality[node.key]?.quality_tier ?? null,
              latency_ms: effectiveLatency,
              path_type: pathType,
              health_state: status?.health.state ?? 'unknown',
              checked_at: FIXTURE_TIME,
              exit_ip: exitIp,
              exit_country: exitCountry,
              occupancy,
              services,
              source_missing: false,
            };
          });
    const toExploreCount = eligibleItems.filter(
      (candidate) => candidate.latency_ms == null,
    ).length;
    const overLimitCount =
      filter.max_latency_ms == null
        ? 0
        : eligibleItems.filter(
            (candidate) =>
              candidate.latency_ms != null &&
              candidate.latency_ms > (filter.max_latency_ms ?? 0),
          ).length;
    const items: Schemas['EntryCandidate'][] = eligibleItems
          .filter(
            (candidate) =>
              filter.max_latency_ms == null ||
              (candidate.latency_ms != null &&
                candidate.latency_ms <= filter.max_latency_ms),
          )
          .filter(
            (candidate) =>
              (filter.ip_families ?? []).length === 0 ||
              (filter.ip_families ?? []).includes(
                candidate.ip_family as 'v4' | 'v6',
              ),
          )
          .filter(
            (candidate) =>
              (filter.quality_tiers ?? []).length === 0 ||
              (candidate.quality_tier != null &&
                (filter.quality_tiers ?? []).includes(
                  candidate.quality_tier as 1 | 2 | 3,
                )),
          )
          // Server order: effective latency ascending, unknown last.
          .sort(
            (a, b) =>
              (a.latency_ms ?? Number.POSITIVE_INFINITY) -
              (b.latency_ms ?? Number.POSITIVE_INFINITY),
          );
    const knownExits = new Set(
      items.map((item) => item.exit_ip).filter((ip): ip is string => Boolean(ip)),
    );
    return {
      entry_id: entry.id,
      items,
      missing_outbound: [],
      engine_checked: true,
      view_source: 'runtime',
      quality_state: 'ok',
      quality_source: 'runtime',
      quality_updated_at: FIXTURE_TIME,
      generated_at: FIXTURE_TIME,
      candidate_count: items.length,
      known_exit_count: knownExits.size,
      unknown_exit_count: items.filter((item) => !item.exit_ip).length,
      eligible_count: eligibleItems.length,
      to_explore_count: toExploreCount,
      over_limit_count: overLimitCount,
      failover_preview:
        entry.failover != null
          ? this.entryFailoverPreview(entry, items, accounts)
          : null,
    };
  }

  private entryFailoverPreview(
    entry: Schemas['Entry'],
    items: Schemas['EntryCandidate'][],
    accounts: Schemas['Account'][],
  ): Schemas['EntryFailoverPreview'] {
    const policy = entry.failover;
    const enabled = policy != null;
    const rows: Schemas['EntryFailoverPreviewAccount'][] = accounts.map((account) => {
      const currentKey = account.target?.node_key ?? '';
      const current = items.find((item) => item.node_key === currentKey);
      const replacement = items.find((item) => item.node_key !== currentKey);
      let status: Schemas['EntryFailoverPreviewAccount']['status'] = 'keep';
      let reason = '';
      let detail = '没有可替换的候选';
      let replacementKey: string | undefined;
      if (!current) {
        if (replacement) {
          status = 'switch';
          reason = 'replacement_selected';
          detail = '当前绑定节点不在合格落地池中，开启后将换到合格替补';
          replacementKey = replacement.node_key;
        } else {
          status = 'unavailable';
          reason = 'node_unavailable';
          detail = '当前绑定节点不在合格落地池中';
        }
      } else if (!enabled && replacement) {
        status = 'switch';
        reason = 'latency_exceeded';
        detail = '开启后按延迟阈值与排序换绑';
        replacementKey = replacement.node_key;
      } else if (enabled) {
        status = 'keep';
        detail = '实际路径延迟在保留范围内';
      }
      return {
        account_id: account.id,
        username: account.username,
        current_node_key: currentKey,
        status,
        reason,
        detail,
        ...(replacementKey ? { replacement_node_key: replacementKey } : {}),
      };
    });
    return {
      enabled,
      rank_by: policy?.rank_by ?? 'latency',
      minimize_reuse: policy?.minimize_reuse ?? false,
      total_accounts: rows.length,
      keep_accounts: rows.filter((row) => row.status === 'keep').length,
      degraded_accounts: rows.filter((row) => row.status === 'degraded').length,
      switch_accounts: rows.filter((row) => row.status === 'switch').length,
      waiting_accounts: rows.filter((row) => row.status === 'waiting_data').length,
      unavailable_accounts: rows.filter((row) => row.status === 'unavailable').length,
      accounts: rows,
    };
  }

  private async handleAccounts(
    route: Route,
    method: string,
    url: URL,
    body: Record<string, unknown>,
    entry: Schemas['Entry'],
    s3: string | undefined,
    s4: string | undefined,
  ): Promise<void> {
    if (s3 === undefined && method === 'GET') {
      const items = this.accounts
        .filter((account) => account.entry_id === entry.id)
        .map((account) => this.accountView(account));
      await this.respond(route, 200, { items, next_cursor: null });
      return;
    }
    if (s3 === undefined && method === 'POST') {
      if (body.auto_assign === true && body.target !== undefined && body.target !== null) {
        await this.problem(
          route,
          400,
          'validation_failed',
          '请求校验失败',
          'auto_assign 与 target 互斥',
          url.pathname,
        );
        return;
      }
      let target = (body.target as Schemas['Account']['target'] | undefined) ?? null;
      if (body.auto_assign === true) {
        const chosen = this.entryCandidates(entry).items[0];
        if (!chosen) {
          await this.problem(
            route,
            409,
            'conflict',
            '没有可自动分配的候选',
            '当前没有合格落地候选，无法自动分配',
            url.pathname,
          );
          return;
        }
        target = { node_key: chosen.node_key };
      }
      const account: Schemas['Account'] = {
        id: ++this.accountSeq,
        entry_id: entry.id,
        username: typeof body.username === 'string' ? body.username : `user${this.accountSeq}`,
        enabled: typeof body.enabled === 'boolean' ? body.enabled : true,
        target,
        revision: 'a-new',
      };
      this.accounts = [...this.accounts, account];
      await this.respond(route, 201, this.accountView(account));
      return;
    }
    const accountId = Number(s3);
    const account = this.accounts.find(
      (item) => item.entry_id === entry.id && item.id === accountId,
    );
    if (!account) {
      await this.notFound(route, url, `account ${s3}`);
      return;
    }
    if (s4 === undefined && method === 'GET') {
      await this.respond(route, 200, this.accountView(account));
      return;
    }
    if (s4 === 'reveal' && method === 'POST') {
      this.revealCount += 1;
      await this.respond(
        route,
        200,
        { username: account.username, password: ACCOUNT_SECRET.password },
        { 'cache-control': 'no-store' },
      );
      return;
    }
    if (s4 === 'rotate-password' && method === 'POST') {
      await this.respond(
        route,
        200,
        { username: account.username, password: 'rotated-once' },
        { 'cache-control': 'no-store' },
      );
      return;
    }
    if (s4 === undefined && method === 'PATCH') {
      const ifMatch = revisionFromIfMatch(route.request().headers()['if-match']);
      if (ifMatch !== account.revision) {
        await this.preconditionFailed(route, url, account.revision);
        return;
      }
      if (body.auto_assign === true && body.target !== undefined && body.target !== null) {
        await this.problem(
          route,
          400,
          'validation_failed',
          '请求校验失败',
          'auto_assign 与 target 互斥',
          url.pathname,
        );
        return;
      }
      let target =
        body.target !== undefined
          ? (body.target as Schemas['Account']['target'])
          : account.target;
      if (body.clear_target === true) target = null;
      if (body.auto_assign === true) {
        const chosen = this.entryCandidates(entry).items[0];
        if (!chosen) {
          await this.problem(
            route,
            409,
            'conflict',
            '没有可自动分配的候选',
            '当前没有合格落地候选，无法自动分配',
            url.pathname,
          );
          return;
        }
        target = { node_key: chosen.node_key };
      }
      const updated: Schemas['Account'] = {
        ...account,
        username: typeof body.username === 'string' ? body.username : account.username,
        enabled: typeof body.enabled === 'boolean' ? body.enabled : account.enabled,
        // 账号的全部意义就在 target：夹具不落这个字段，前端换节点后会假装成功
        // （列表仍是旧节点），测试就抓不到“改了没生效”。
        target,
        revision: `${account.revision}-next`,
      };
      this.accounts = this.accounts.map((item) => (item.id === account.id ? updated : item));
      await this.respond(route, 200, this.accountView(updated));
      return;
    }
    if (s4 === undefined && method === 'DELETE') {
      this.accounts = this.accounts.filter((item) => item.id !== account.id);
      await route.fulfill({ status: 204, body: '' });
      return;
    }
    await this.problem(route, 404, 'not_found', 'Not Found', `未模拟的接口：${method} ${url.pathname}`, url.pathname);
  }

  // ---------------------------------------------------------------- sources

  private async handleSources(
    route: Route,
    method: string,
    url: URL,
    _body: Record<string, unknown>,
    s1: string | undefined,
    s2: string | undefined,
    s3: string | undefined,
    s4: string | undefined,
  ): Promise<void> {
    if (s1 === undefined && method === 'GET') {
      await this.respond(route, 200, { items: this.sources, next_cursor: null });
      return;
    }
    const sourceId = Number(s1);
    const source = this.sources.find((item) => item.id === sourceId);
    if (s1 !== undefined && !source) {
      await this.notFound(route, url, `source ${s1}`);
      return;
    }
    if (s2 === undefined && method === 'GET' && source) {
      await this.respond(route, 200, source);
      return;
    }
    if (s2 === 'refresh' && method === 'POST' && source) {
      await this.respondAccepted(route, this.createOperation('source.refresh'));
      return;
    }
    if (s2 === 'runs') {
      if (s3 === undefined && method === 'GET') {
        const items = Object.values(this.runs).filter((run) => run.source_id === sourceId);
        await this.respond(route, 200, { items, next_cursor: null });
        return;
      }
      const runId = Number(s3);
      const run = this.runs[runId];
      if (!run || run.source_id !== sourceId) {
        await this.notFound(route, url, `run ${s3}`);
        return;
      }
      if (s4 === undefined && method === 'GET') {
        await this.respond(route, 200, run);
        return;
      }
      if (s4 === 'approve' && method === 'POST') {
        this.runs = { ...this.runs, [runId]: { ...run, state: 'approved' } };
        await this.respondAccepted(route, this.createOperation('source.approve'));
        return;
      }
    }
    await this.problem(route, 404, 'not_found', 'Not Found', `未模拟的接口：${method} ${url.pathname}`, url.pathname);
  }

  // --------------------------------------------------------------- settings

  private async handleSettingsPatch(
    route: Route,
    url: URL,
    body: Record<string, unknown>,
  ): Promise<void> {
    const ifMatch = revisionFromIfMatch(route.request().headers()['if-match']);
    if (this.failNextSettingsPatch || ifMatch !== this.settings.revision) {
      this.failNextSettingsPatch = false;
      await this.preconditionFailed(route, url, this.settings.revision);
      return;
    }
    const patch: Partial<Schemas['Settings']> = { ...(body as Partial<Schemas['Settings']>) };
    delete patch.revision;
    // Mirror the real backend rule: the list is authoritative and the first
    // item is written back into the single-value field.
    if (Array.isArray(patch.probe_latency_urls) && patch.probe_latency_urls.length > 0) {
      patch.probe_latency_url = patch.probe_latency_urls[0] ?? patch.probe_latency_url;
    }
    if (Array.isArray(patch.probe_ip_urls) && patch.probe_ip_urls.length > 0) {
      patch.probe_ip_url = patch.probe_ip_urls[0] ?? patch.probe_ip_url;
    }
    this.settings = {
      ...this.settings,
      ...patch,
      revision: `rev-${++this.settingsRevision}`,
    };
    this.failNextSettingsPatch = false;
    await this.respond(route, 200, this.settings);
  }

  // -------------------------------------------------------------- aggregates

  private snapshot(): Schemas['CatalogSnapshot'] {
    const counts: Schemas['CatalogCounts'] = {
      nodes: this.nodes.length,
      entries: this.entries.length,
      node_access_landings: this.nodeAccessLandings.length,
      sources: this.sources.length,
      zones: this.zones.length,
    };
    return {
      revision: 'snap-1',
      generated_at: FIXTURE_TIME,
      engine: this.engine,
      nodes: this.nodes,
      entries: this.entries,
      node_access_landings: this.nodeAccessLandings,
      zones: this.zones,
      counts,
    };
  }

  private status(): Schemas['StatusResponse'] {
    const status = statusFixture(
      {
        nodes: this.nodes.length,
        entries: this.entries.length,
        node_access_landings: this.nodeAccessLandings.length,
        sources: this.sources.length,
        zones: this.zones.length,
      },
      this.engine,
    );
    const known = new Map(this.nodeStatus.items.map((item) => [item.node_key, item]));
    const counts = { total: this.nodes.length, healthy: 0, degraded: 0, down: 0, unknown: 0, stale: 0 };
    for (const node of this.nodes) {
      const healthState = known.get(node.key)?.health ?? health();
      counts[healthState.state] += 1;
      if (healthState.stale) counts.stale += 1;
    }
    return { ...status, health: counts };
  }

  // -------------------------------------------------------------- operations

  private createOperation(
    kind: string,
    options: { total?: number; result?: () => Record<string, unknown> } = {},
  ): Schemas['Operation'] {
    const id = `op-${++this.operationSeq}`;
    const operation = operationFixture({
      id,
      kind,
      state: 'queued',
      progress: { done: 0, total: options.total ?? 1 },
    });
    this.operations.set(id, operation);
    this.operationPolls.set(id, 0);
    if (options.result) this.operationResults.set(id, options.result);
    return operation;
  }

  private pollOperation(id: string): Schemas['Operation'] | undefined {
    const current = this.operations.get(id);
    if (!current) return undefined;
    if (current.state !== 'queued' && current.state !== 'running') return current;
    const polls = this.operationPolls.get(id) ?? 0;
    this.operationPolls.set(id, polls + 1);
    const total = current.progress.total > 0 ? current.progress.total : 1;
    let next: Schemas['Operation'];
    if (polls === 0) {
      next = {
        ...current,
        state: 'running',
        started_at: FIXTURE_TIME,
        progress: { done: 0, total },
      };
    } else {
      const produceResult = this.operationResults.get(id);
      this.operationResults.delete(id);
      const result = produceResult ? produceResult() : { ok: true };
      next = {
        ...current,
        state: 'succeeded',
        started_at: FIXTURE_TIME,
        finished_at: FIXTURE_TIME,
        progress: { done: total, total },
        result,
      };
    }
    this.operations.set(id, next);
    return next;
  }

  // ---------------------------------------------------------------- replies

  private async respond(
    route: Route,
    status: number,
    body: unknown,
    headers: Record<string, string> = {},
  ): Promise<void> {
    await route.fulfill({
      status,
      headers: { 'content-type': 'application/json; charset=utf-8', ...headers },
      body: JSON.stringify(body),
    });
  }

  private async respondAccepted(route: Route, operation: Schemas['Operation']): Promise<void> {
    await this.respond(route, 202, operation, {
      location: `/api/v1/operations/${operation.id}`,
    });
  }

  private async problem(
    route: Route,
    status: number,
    code: string,
    title: string,
    detail: string,
    instance: string,
    extra: Record<string, unknown> = {},
    headers: Record<string, string> = {},
  ): Promise<void> {
    await this.respond(route, status, problemBody(status, code, title, detail, instance, extra), {
      'content-type': 'application/problem+json; charset=utf-8',
      ...headers,
    });
  }

  private async notFound(route: Route, url: URL, what: string): Promise<void> {
    await this.problem(route, 404, 'not_found', '未找到', `${what} 不存在`, url.pathname);
  }

  private async preconditionFailed(route: Route, url: URL, revision: string): Promise<void> {
    await this.problem(
      route,
      412,
      'precondition_failed',
      '条件请求失败',
      '资源已被其他操作修改，请重新加载后再试',
      url.pathname,
      { revision },
      { etag: `"${revision}"` },
    );
  }
}
