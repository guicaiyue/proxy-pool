import { setupServer } from 'msw/node';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { createApiClient } from '../client';
import { ApiError } from '../problem';
import { handlers, unauthenticatedHandlers } from './handlers';
import { problemFixture, sessionFixture } from './fixtures';

const server = setupServer(...handlers);

beforeAll(() => server.listen({ onUnhandledFrame: 'bypass' }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());

describe('openapi-msw mocks', () => {
  it('serves schema-typed fixtures through the API client', async () => {
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => 'tok',
    });
    const result = await api.raw.GET('/api/v1/auth/session');
    expect(api.unwrap(result)).toEqual(sessionFixture);
  });

  it('serves problem+json 401 via unauthenticatedHandlers', async () => {
    server.use(...unauthenticatedHandlers);
    const onUnauthorized = vi.fn();
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => 'bad',
      onUnauthorized,
    });
    const result = await api.raw.GET('/api/v1/auth/session');
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    expect(() => api.unwrap(result)).toThrowError(ApiError);
    try {
      api.unwrap(result);
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      expect((error as ApiError).code).toBe(problemFixture.code);
      expect((error as ApiError).traceId).toBe(problemFixture.trace_id);
    }
  });

  it('serves the chain list and candidate endpoints', async () => {
    const api = createApiClient({
      baseUrl: 'http://localhost',
      getToken: () => 'tok',
    });
    const chains = await api.raw.GET('/api/v1/chains');
    expect(api.unwrap(chains)).toEqual({ items: [], next_cursor: null });
    const candidates = await api.raw.GET('/api/v1/chains/{id}/candidates', {
      params: { path: { id: 2 } },
    });
    expect(api.unwrap(candidates)).toEqual({ items: [], next_cursor: null });
  });
});
