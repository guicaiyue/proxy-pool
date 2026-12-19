import createClient, { type Client, type Middleware } from 'openapi-fetch';
import { ApiError } from './problem';
import type { paths } from './schema';

export const BEARER_AUTH_SCHEME = 'Bearer';

export interface ApiResponse<T> {
  data?: T;
  error?: unknown;
  response: Response;
}

export interface ApiClientOptions {
  /** Origin (or origin+prefix) prepended to spec paths. Same-origin default. */
  baseUrl?: string;
  /** Read the current bearer token lazily; callers own storage. */
  getToken?: () => string | null | undefined;
  /** Invoked on every 401 response (clear session + route to /login). */
  onUnauthorized?: () => void;
  /** Injectable fetch for tests / non-browser runtimes. */
  fetch?: (input: Request) => Promise<Response>;
  headers?: HeadersInit;
}

export interface ApiClient {
  /** Typed openapi-fetch client; path/params/body/response come from schema.d.ts. */
  readonly raw: Client<paths>;
  readonly baseUrl: string;
  /** Return data for 2xx responses, or throw ApiError for non-2xx. */
  unwrap<T>(result: ApiResponse<T>): T;
}

/**
 * Throw an RFC 9457 ApiError when openapi-fetch returned a non-2xx result.
 * openapi-fetch already parsed the response body into `error`.
 */
export function unwrapResult<T>(result: ApiResponse<T>): T {
  if (result.response.ok) {
    return result.data as T;
  }
  throw ApiError.fromResponse(result.response, result.error);
}

export function createBearerMiddleware(getToken?: () => string | null | undefined): Middleware {
  return {
    onRequest({ request }) {
      const token = getToken?.();
      if (token) {
        request.headers.set('Authorization', `${BEARER_AUTH_SCHEME} ${token}`);
      }
      return request;
    },
  };
}

export function createUnauthorizedMiddleware(onUnauthorized?: () => void): Middleware {
  return {
    onResponse({ response }) {
      if (response.status === 401) {
        onUnauthorized?.();
      }
      return response;
    },
  };
}

export function createApiClient(options: ApiClientOptions = {}): ApiClient {
  const baseUrl = (options.baseUrl ?? '').replace(/\/+$/, '');
  const raw = createClient<paths>({
    baseUrl,
    // openapi-fetch captures its `fetch` option at createClient() time. Default
    // to a lazy wrapper so MSW / polyfills installed after module evaluation
    // still intercept every request.
    fetch: options.fetch ?? ((request: Request) => globalThis.fetch(request)),
    ...(options.headers ? { headers: options.headers } : {}),
  });
  raw.use(createBearerMiddleware(options.getToken));
  if (options.onUnauthorized) {
    raw.use(createUnauthorizedMiddleware(options.onUnauthorized));
  }
  return {
    raw,
    baseUrl,
    unwrap: unwrapResult,
  };
}
