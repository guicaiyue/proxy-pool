import { describe, expect, it, vi } from 'vitest';
import { createApiClient, unwrapResult } from './client';
import type { RelayOverview } from './index';
import { ApiError, isApiError, problemError, toProblem } from './problem';

function jsonResponse(body: unknown, init: ResponseInit = {}): Response {
  const headers = new Headers(init.headers);
  if (!headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  return new Response(JSON.stringify(body), { ...init, headers });
}

describe('createApiClient', () => {
  it('fetches the relay overview with the configured bearer token', async () => {
    const overview: RelayOverview = {
      items: [{
        node_key: 'relay-1',
        name: 'Relay 1',
        country: 'JP',
        state: 'unknown',
        latency_ms: null,
        usage_count: 2,
        active_connections: 1,
        landing_count: 0,
        landing_keys: [],
      }],
    };
    const fetchStub = vi.fn(async (_request: Request) => jsonResponse(overview));
    const api = createApiClient({ baseUrl: 'http://localhost', getToken: () => 'tok', fetch: fetchStub });
    expect(api.unwrap(await api.raw.GET('/api/v1/relays'))).toEqual(overview);
    expect(fetchStub.mock.calls[0]?.[0]?.url).toBe('http://localhost/api/v1/relays');
    expect(fetchStub.mock.calls[0]?.[0]?.headers.get('Authorization')).toBe('Bearer tok');
  });

  it('adds Authorization: Bearer from getToken on each request', async () => {
    let token: string | null = 'token-1';
    const fetchStub = vi.fn(async (_request: Request) => {
      return jsonResponse({ authenticated: true, kind: 'bootstrap' });
    });
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => token,
      fetch: fetchStub,
    });

    const first = await api.raw.GET('/api/v1/auth/session');
    expect(first.response.ok).toBe(true);
    expect(unwrapResult(first)).toEqual({ authenticated: true, kind: 'bootstrap' });
    expect(fetchStub).toHaveBeenCalledTimes(1);
    const firstRequest = fetchStub.mock.calls[0]?.[0];
    expect(firstRequest?.headers.get('Authorization')).toBe('Bearer token-1');
    expect(firstRequest?.url).not.toContain('token-1');

    token = 'token-2';
    await api.raw.GET('/api/v1/auth/session');
    expect(fetchStub.mock.calls[1]?.[0]?.headers.get('Authorization')).toBe('Bearer token-2');
  });

  it('omits Authorization header when no token is available', async () => {
    const fetchStub = vi.fn(async (_request: Request) =>
      jsonResponse({ authenticated: false, kind: 'bootstrap' }),
    );
    const api = createApiClient({ baseUrl: 'http://localhost', getToken: () => null, fetch: fetchStub });
    await api.raw.GET('/api/v1/auth/session');
    expect(fetchStub.mock.calls[0]?.[0]?.headers.has('Authorization')).toBe(false);
  });

  it('invokes onUnauthorized on 401 and parses problem+json into ApiError', async () => {
    const onUnauthorized = vi.fn();
    const problem = {
      type: 'https://proxy-pool.local/problems/unauthenticated',
      title: 'Unauthenticated',
      status: 401,
      code: 'unauthenticated',
      detail: 'missing or invalid bearer token',
      errors: [{ path: 'authorization', message: 'Bearer required' }],
      trace_id: 'trace-401',
    };
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => 'bad-token',
      onUnauthorized,
      fetch: async () =>
        jsonResponse(problem, {
          status: 401,
          statusText: 'Unauthorized',
          headers: { 'Content-Type': 'application/problem+json' },
        }),
    });

    const result = await api.raw.GET('/api/v1/auth/session');
    expect(result.response.status).toBe(401);
    expect(onUnauthorized).toHaveBeenCalledTimes(1);

    let thrown: unknown;
    try {
      unwrapResult(result);
    } catch (error) {
      thrown = error;
    }
    expect(isApiError(thrown)).toBe(true);
    const apiError = thrown as ApiError;
    expect(apiError.status).toBe(401);
    expect(apiError.code).toBe('unauthenticated');
    expect(apiError.title).toBe('Unauthenticated');
    expect(apiError.detail).toBe('missing or invalid bearer token');
    expect(apiError.traceId).toBe('trace-401');
    expect(apiError.errors).toEqual([{ path: 'authorization', message: 'Bearer required' }]);
    expect(apiError.message).toContain('Unauthenticated');
  });

  it('handles non-JSON error bodies and Retry-After as ApiError', async () => {
    const api = createApiClient({
      baseUrl: 'http://localhost',
      fetch: async () =>
        new Response('upstream exploded', {
          status: 503,
          statusText: 'Service Unavailable',
          headers: { 'Retry-After': '7', 'Content-Type': 'text/plain' },
        }),
    });
    const result = await api.raw.GET('/api/v1/auth/session');
    let thrown: unknown;
    try {
      unwrapResult(result);
    } catch (error) {
      thrown = error;
    }
    const apiError = thrown as ApiError;
    expect(apiError).toBeInstanceOf(ApiError);
    expect(apiError.status).toBe(503);
    expect(apiError.code).toBeUndefined();
    expect(apiError.retryAfterSeconds).toBe(7);
    expect(apiError.body).toBe('upstream exploded');
    expect(apiError.message).toContain('Service Unavailable');
  });

  it('does not throw for successful empty (204) responses', async () => {
    const api = createApiClient({
      baseUrl: 'http://localhost',
      fetch: async () => new Response(null, { status: 204 }),
    });
    const result = await api.raw.GET('/api/v1/auth/session');
    expect(result.response.ok).toBe(true);
    expect(unwrapResult(result)).toBeUndefined();
  });

  it('resolves globalThis.fetch lazily so late-installed interceptors still apply', async () => {
    // No explicit fetch option: createClient must not capture the fetch that
    // existed at module evaluation (before MSW's beforeAll server.listen).
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => 'tok',
    });
    const lateFetch = vi.fn(async (_request: Request) =>
      jsonResponse({ authenticated: true, kind: 'bootstrap' }),
    );
    const originalFetch = globalThis.fetch;
    globalThis.fetch = lateFetch as unknown as typeof fetch;
    try {
      const result = await api.raw.GET('/api/v1/auth/session');
      expect(lateFetch).toHaveBeenCalledTimes(1);
      expect(lateFetch.mock.calls[0]?.[0]).toBeInstanceOf(Request);
      expect(unwrapResult(result)).toEqual({ authenticated: true, kind: 'bootstrap' });
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});

describe('problem helpers', () => {
  it('normalizes RFC 9457 bodies and field errors', () => {
    const problem = toProblem({
      title: 'Validation failed',
      status: 400,
      code: 'validation_failed',
      trace_id: 'abc',
      errors: [{ path: 'body.name', message: 'Required' }, { message: 'Bad value' }],
    });
    expect(problem).toMatchObject({ title: 'Validation failed', code: 'validation_failed', trace_id: 'abc' });
    expect(problem?.errors).toEqual([
      { path: 'body.name', message: 'Required' },
      { message: 'Bad value' },
    ]);
    expect(toProblem('not-json')).toBeUndefined();
    expect(toProblem(null)).toBeUndefined();
  });

  it('builds ApiError via problemError', () => {
    const error = problemError(412, { title: 'Precondition failed', code: 'precondition_failed' });
    expect(isApiError(error)).toBe(true);
    expect(error.status).toBe(412);
    expect(error.code).toBe('precondition_failed');
  });
});
