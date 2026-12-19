/**
 * Contract error model — RFC 9457 `application/problem+json`.
 * Stable `code` values and `trace_id` are part of the backend contract
 * (see docs/REFACTOR.md §2.4). Keep this module free of generated schema
 * imports so callers can narrow errors without knowing the full spec.
 */

export interface ProblemFieldError {
  path?: string;
  message: string;
}

export interface ProblemDetails {
  type?: string;
  title?: string;
  status?: number;
  code?: string;
  detail?: string;
  instance?: string;
  errors?: ProblemFieldError[];
  trace_id?: string;
  [key: string]: unknown;
}

export interface ApiErrorInit {
  status: number;
  title?: string;
  detail?: string;
  code?: string;
  traceId?: string;
  errors?: ProblemFieldError[];
  problem?: ProblemDetails;
  body?: unknown;
  retryAfterSeconds?: number;
  statusText?: string;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

/** Normalize an already-parsed or raw problem body into ProblemDetails. */
export function toProblem(body: unknown): ProblemDetails | undefined {
  const record = asRecord(body);
  if (!record) {
    return undefined;
  }
  const problem: ProblemDetails = { ...record };
  if (typeof record['title'] === 'string') problem.title = record['title'];
  if (typeof record['status'] === 'number') problem.status = record['status'];
  if (typeof record['code'] === 'string') problem.code = record['code'];
  if (typeof record['detail'] === 'string') problem.detail = record['detail'];
  if (typeof record['type'] === 'string') problem.type = record['type'];
  if (typeof record['instance'] === 'string') problem.instance = record['instance'];
  if (typeof record['trace_id'] === 'string') problem.trace_id = record['trace_id'];
  if (Array.isArray(record['errors'])) {
    problem.errors = record['errors']
      .map((item) => asRecord(item))
      .filter((item): item is Record<string, unknown> => item !== undefined)
      .map((item) => ({
        ...(typeof item['path'] === 'string' ? { path: item['path'] } : {}),
        message: typeof item['message'] === 'string' ? item['message'] : String(item['message'] ?? ''),
      }));
  }
  return problem;
}

function parseRetryAfter(value: string | null): number | undefined {
  if (!value) return undefined;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return seconds;
  }
  const date = Date.parse(value);
  if (Number.isFinite(date)) {
    return Math.max(0, Math.ceil((date - Date.now()) / 1000));
  }
  return undefined;
}

export class ApiError extends Error {
  readonly status: number;
  readonly title: string;
  readonly detail: string | undefined;
  readonly code: string | undefined;
  readonly traceId: string | undefined;
  readonly errors: ProblemFieldError[] | undefined;
  readonly problem: ProblemDetails | undefined;
  readonly body: unknown;
  readonly retryAfterSeconds: number | undefined;

  constructor(init: ApiErrorInit) {
    const summary = [init.title, init.detail].filter(Boolean).join(' — ');
    super(summary || init.statusText || `HTTP ${init.status}`);
    this.name = 'ApiError';
    this.status = init.status;
    this.title = init.title ?? init.statusText ?? 'Request failed';
    this.detail = init.detail;
    this.code = init.code;
    this.traceId = init.traceId;
    this.errors = init.errors;
    this.problem = init.problem;
    this.body = init.body;
    this.retryAfterSeconds = init.retryAfterSeconds;
  }

  static fromResponse(response: Response, body?: unknown): ApiError {
    const problem = toProblem(body);
    const retryAfterSeconds = parseRetryAfter(response.headers.get('Retry-After'));
    return new ApiError({
      status: response.status,
      statusText: response.statusText,
      title: problem?.title ?? response.statusText ?? undefined,
      detail:
        problem?.detail ??
        (typeof body === 'string' && body.length > 0 && body.length <= 500 ? body : undefined),
      code: problem?.code,
      traceId: problem?.trace_id,
      errors: problem?.errors,
      problem,
      body,
      retryAfterSeconds,
    });
  }
}

export function isApiError(error: unknown): error is ApiError {
  return error instanceof ApiError;
}

/** Build a problem+json error directly (useful for mocks and defensive paths). */
export function problemError(
  status: number,
  overrides: Partial<ProblemDetails> = {},
): ApiError {
  const problem: ProblemDetails = {
    title: overrides.title ?? 'Request failed',
    status,
    ...overrides,
  };
  return new ApiError({
    status,
    title: problem.title,
    detail: problem.detail,
    code: problem.code,
    traceId: problem.trace_id,
    errors: problem.errors,
    problem,
  });
}
