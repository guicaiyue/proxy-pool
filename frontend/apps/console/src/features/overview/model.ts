import type { components } from '@proxy-pool/api-client';

export type Tone = 'neutral' | 'success' | 'warning' | 'danger' | 'info';

export type StatusResponse = components['schemas']['StatusResponse'];
export type CatalogSnapshot = components['schemas']['CatalogSnapshot'];
export type EngineStatus = components['schemas']['EngineStatus'];
export type Operation = components['schemas']['Operation'];
export type ListenerState = components['schemas']['ListenerState'];
export type HealthCounts = components['schemas']['HealthCounts'];
export type CatalogCounts = components['schemas']['CatalogCounts'];
export type Diagnostics = components['schemas']['Diagnostics'];
export type ListenerDiagnostic = components['schemas']['ListenerDiagnostic'];
export type NodeStatusView = components['schemas']['NodeStatusView'];
export type NodeProfile = components['schemas']['NodeProfile'];
export type NodeProfileWithGeo = NodeProfile & {
  latitude?: number;
  longitude?: number;
  network_type?: string;
};

/** Result of GET /readyz; a 503 is a backend conclusion ("not ready"), not a crash. */
export interface ReadinessView {
  ready: boolean;
  version: string | null;
  detail: string | null;
}

export const ENGINE_STATE_LABELS: Record<EngineStatus['state'], string> = {
  empty: '空',
  ready: '就绪',
  building: '构建中',
  failed: '失败',
  draining: '排空中',
};

export function engineStateTone(state: EngineStatus['state']): Tone {
  switch (state) {
    case 'ready':
      return 'success';
    case 'building':
    case 'draining':
      return 'warning';
    case 'failed':
      return 'danger';
    default:
      return 'neutral';
  }
}

export const LISTENER_STATE_LABELS: Record<ListenerState, string> = {
  starting: '启动中',
  running: '运行中',
  stopped: '已停止',
  error: '错误',
};

export function listenerStateTone(state: ListenerState): Tone {
  switch (state) {
    case 'running':
      return 'success';
    case 'starting':
      return 'warning';
    case 'error':
      return 'danger';
    default:
      return 'neutral';
  }
}

export const OPERATION_STATE_LABELS: Record<Operation['state'], string> = {
  queued: '排队中',
  running: '进行中',
  succeeded: '成功',
  failed: '失败',
  canceled: '已取消',
};

export function operationStateTone(state: Operation['state']): Tone {
  switch (state) {
    case 'succeeded':
      return 'success';
    case 'running':
      return 'info';
    case 'queued':
      return 'warning';
    case 'failed':
      return 'danger';
    default:
      return 'neutral';
  }
}

export interface OverviewWarning {
  key: string;
  tone: 'warning' | 'danger';
  title: string;
  detail?: string;
}

/**
 * Surface backend conclusions as warnings. This only forwards fields the
 * backend already computed (engine state/errors, listener errors, health
 * counts, readiness) — no client-side health recomputation.
 */
export function buildOverviewWarnings(
  status: StatusResponse | undefined,
  readiness: ReadinessView | undefined,
  snapshot: CatalogSnapshot | undefined,
): OverviewWarning[] {
  const warnings: OverviewWarning[] = [];
  if (readiness && !readiness.ready) {
    warnings.push({
      key: 'not-ready',
      tone: 'danger',
      title: '服务未就绪',
      ...(readiness.detail ? { detail: readiness.detail } : {}),
    });
  }
  if (status) {
    if (!status.ok) {
      warnings.push({ key: 'status-not-ok', tone: 'danger', title: '服务状态异常（ok=false）' });
    }
    const engine = status.engine;
    if (engine.state === 'failed') {
      warnings.push({
        key: 'engine-failed',
        tone: 'danger',
        title: '引擎构建失败',
        ...(engine.last_error ? { detail: engine.last_error } : {}),
      });
    } else if (engine.state === 'draining') {
      warnings.push({
        key: 'engine-draining',
        tone: 'warning',
        title: '旧引擎正在排空',
        ...(engine.since ? { detail: `状态自 ${engine.since}` } : {}),
      });
    } else if (engine.last_error) {
      warnings.push({
        key: 'engine-last-error',
        tone: 'warning',
        title: '引擎上次错误',
        detail: engine.last_error,
      });
    }
    if (status.health.down > 0) {
      warnings.push({
        key: 'health-down',
        tone: 'warning',
        title: `${status.health.down} 个节点不可用（down）`,
        detail: '健康状态来自后端探测结果',
      });
    }
    if (status.health.degraded > 0) {
      warnings.push({
        key: 'health-degraded',
        tone: 'warning',
        title: `${status.health.degraded} 个节点退化（degraded）`,
      });
    }
  }
  if (snapshot) {
    for (const entry of snapshot.entries) {
      if (entry.listener.state === 'error' || entry.listener.error) {
        warnings.push({
          key: `listener-${entry.id}`,
          tone: 'danger',
          title: `监听器异常：${entry.name}（${entry.listen_host}:${entry.port}）`,
          detail: entry.listener.error || 'listener state = error',
        });
      }
    }
  }
  return warnings;
}


/** Listener rows with a backend-reported error or error state. */
export function errorListeners(
  listeners: readonly ListenerDiagnostic[],
): ListenerDiagnostic[] {
  return listeners.filter(
    (listener) => listener.state === 'error' || listener.error !== '',
  );
}

/** One node as consumed by the overview globe. */
export interface GlobeNode {
  key: string;
  name: string;
  country: string;
  countrySource: string;
  disabled: boolean;
  profile: NodeProfileWithGeo | null;
}

/**
 * Merge catalog nodes with the independent node-status view. The catalog
 * snapshot carries no exit profile today; when the backend adds latitude /
 * longitude to a node profile (either endpoint), they are read through a
 * local extension type without `any`.
 */
export function buildGlobeNodes(
  snapshot: CatalogSnapshot | undefined,
  nodeStatus: NodeStatusView | undefined,
): GlobeNode[] {
  if (!snapshot) return [];
  const statusByKey = new Map(
    (nodeStatus?.items ?? []).map((item) => [item.node_key, item]),
  );
  type SnapshotNodeWithProfile = CatalogSnapshot['nodes'][number] & {
    profile?: NodeProfileWithGeo | null;
  };
  return snapshot.nodes.map((node) => {
    const extended = node as SnapshotNodeWithProfile;
    const status = statusByKey.get(node.key);
    const profile = (extended.profile ??
      status?.profile ??
      null) as NodeProfileWithGeo | null;
    return {
      key: node.key,
      name: node.name,
      country: node.country || profile?.country || '',
      countrySource: node.country_source || '',
      disabled: node.disabled,
      profile,
    };
  });
}

export interface RoutePath {
  id: string;
  label: string;
  /** Node keys in travel order from the machine toward the selected node. */
  keys: string[];
}

/**
 * Route options shown for the selected node: enabled chain entries whose chain
 * includes the node, then the direct path. Matches the legacy globe's
 * "链式端口 → 直连" selector.
 */
export function buildRoutePaths(
  selectedKey: string | null,
  entries: readonly CatalogSnapshot['entries'][number][] = [],
  chains: readonly CatalogSnapshot['chains'][number][] = [],
): RoutePath[] {
  if (!selectedKey) return [];
  const paths: RoutePath[] = [];
  for (const entry of entries) {
    if (!entry.enabled || entry.mode !== 'chain' || entry.chain_id == null) continue;
    const chain = chains.find(
      (candidate) => candidate.id === entry.chain_id && candidate.enabled,
    );
    if (!chain) continue;
    const index = chain.hops.indexOf(selectedKey);
    if (index < 0) continue;
    paths.push({
      id: `entry-${entry.id}`,
      label: `链式端口 ${entry.port} · ${chain.name}`,
      keys: chain.hops.slice(0, index + 1),
    });
  }
  paths.push({ id: 'direct', label: '直连', keys: [selectedKey] });
  return paths;
}

export interface ListenerRow {
  id: number;
  name: string | null;
  addr: string;
  state: ListenerState;
  error: string;
  code: string | null;
  since: string | null;
  enabled: boolean | null;
}

/**
 * Merge snapshot listener entries with diagnostics listener rows by entry id.
 * Snapshot supplies names / listen host / enabled / since; diagnostics
 * supplies current state, error code and bound address. Diagnostics-only rows
 * are kept so a failed snapshot still shows listener errors.
 */
export function mergeListenerRows(
  snapshot: CatalogSnapshot | undefined,
  diagnostics: Diagnostics | undefined,
): ListenerRow[] {
  const diagByEntry = new Map(
    (diagnostics?.listeners ?? []).map((listener) => [listener.entry_id, listener]),
  );
  const rows: ListenerRow[] = [];
  const seen = new Set<number>();
  for (const entry of snapshot?.entries ?? []) {
    const diag = diagByEntry.get(entry.id);
    seen.add(entry.id);
    rows.push({
      id: entry.id,
      name: entry.name,
      addr: diag?.addr || `${entry.listen_host}:${entry.port}`,
      state: diag?.state ?? entry.listener.state,
      error: diag?.error || entry.listener.error,
      code: diag?.code || null,
      since: entry.listener.since,
      enabled: entry.enabled,
    });
  }
  for (const diag of diagnostics?.listeners ?? []) {
    if (seen.has(diag.entry_id)) continue;
    rows.push({
      id: diag.entry_id,
      name: null,
      addr: diag.addr || '—',
      state: diag.state,
      error: diag.error,
      code: diag.code || null,
      since: null,
      enabled: null,
    });
  }
  rows.sort((a, b) => a.id - b.id);
  return rows;
}
