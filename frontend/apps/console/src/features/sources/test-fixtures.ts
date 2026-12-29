import type { components } from '@proxy-pool/api-client/schema';
import type { Operation, Source, SourceRun } from './api';

type Problem = components['schemas']['Problem'];
type NodeRef = SourceRun['diff']['added'][number];

interface SourceOverrides extends Partial<Omit<Source, 'state' | 'options' | 'schedule'>> {
  state?: Partial<Source['state']>;
  options?: Partial<Source['options']>;
  schedule?: Partial<Source['schedule']>;
}

export function makeSource(overrides: SourceOverrides = {}): Source {
  const { state, options, schedule, ...rest } = overrides;
  return {
    id: 1,
    name: '机场 A',
    url: 'https://example.com/sub-a',
    content: '',
    kind: 'url',
    enabled: true,
    schedule: { interval_seconds: 3600, ...schedule },
    priority: 0,
    options: {
      user_agent: 'proxy-pool/1.0',
      timeout_ms: 20000,
      max_bytes: 4194304,
      header_names: [],
      suspect_min_ratio: 0.6,
      ...options,
    },
    state: {
      etag: 'etag-a',
      last_modified: '',
      last_run_id: null,
      last_sha256: 'abc123def456',
      last_ok_at: '2026-12-18T10:00:00Z',
      node_count: 12,
      next_attempt_at: null,
      ...state,
    },
    revision: 'rev-a-1',
    ...rest,
  };
}

interface RunOverrides extends Partial<Omit<SourceRun, 'diff'>> {
  diff?: Partial<SourceRun['diff']>;
}

export function makeRun(overrides: RunOverrides = {}): SourceRun {
  const { diff, ...rest } = overrides;
  return {
    id: 1,
    source_id: 1,
    state: 'applied',
    trigger: 'schedule',
    started_at: '2026-12-18T09:00:00Z',
    finished_at: '2026-12-18T09:00:01Z',
    fetched_bytes: 1024,
    sha256: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    node_count: 12,
    prev_node_count: 10,
    diff: {
      added: [],
      removed: [],
      changed: [],
      unchanged: [],
      ...diff,
    },
    skipped: [],
    error: '',
    not_modified: false,
    ...rest,
  };
}

export function makeNodeRef(index: number): NodeRef {
  return {
    key: `nk_${index}`,
    name: `节点 ${index}`,
    protocol: 'vless',
    server: `s${index}.example.com`,
    port: 443,
  };
}

export function makeOperation(overrides: Partial<Operation> = {}): Operation {
  return {
    id: 'op-1',
    kind: 'source.refresh',
    state: 'succeeded',
    progress: { done: 1, total: 1 },
    result: null,
    error: null,
    created_at: '2026-12-18T10:00:00Z',
    started_at: '2026-12-18T10:00:00Z',
    finished_at: '2026-12-18T10:00:01Z',
    ...overrides,
  };
}

export function makeProblem(args: {
  status: number;
  code: Problem['code'];
  detail: string;
  revision?: string;
}): Problem {
  return {
    type: 'about:blank',
    title: args.code,
    status: args.status,
    code: args.code,
    detail: args.detail,
    instance: '/api/v1/sources/1',
    trace_id: 'test-trace-0001',
    ...(args.revision ? { revision: args.revision } : {}),
  };
}
