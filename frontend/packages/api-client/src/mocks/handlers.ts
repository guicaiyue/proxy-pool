import { createOpenApiHttp } from 'openapi-msw';
import type { paths } from '../schema';
import {
  entryCandidatesFixture,
  nodeAccessFixture,
  nodeAccessMeasureOperationFixture,
  problemFixture,
  sessionFixture,
} from './fixtures';

/**
 * Typed MSW request handlers backed by the generated OpenAPI paths.
 * W0 only ships the auth/session placeholder; feature agents add handlers for
 * their endpoints (or extend `fixtures`) as the real contract lands.
 */
// MSW v3 treats a relative handler path as browser same-origin only and does
// not match Node's absolute fetch URLs. A wildcard origin matches both the
// browser origin and http://localhost used by Vitest.
export const mockHttp = createOpenApiHttp<paths>({ baseUrl: '*' });

export const handlers = [
  mockHttp.get('/api/v1/auth/session', ({ response }) => response(200).json(sessionFixture)),
  mockHttp.get('/api/v1/nodes', ({ response }) =>
    response(200).json({ items: [], next_cursor: null }),
  ),
  mockHttp.get('/api/v1/chains', ({ response }) =>
    response(200).json({ items: [], next_cursor: null }),
  ),
  mockHttp.get('/api/v1/chains/{id}/candidates', ({ response }) =>
    response(200).json({ items: [], next_cursor: null }),
  ),
  mockHttp.get('/api/v1/entries/{id}/candidates', ({ params, response }) =>
    response(200).json({
      ...entryCandidatesFixture,
      entry_id: Number(params.id),
    }),
  ),
  mockHttp.get('/api/v1/nodes/{key}/access', ({ params, response }) =>
    response(200).json({ ...nodeAccessFixture, node_key: params.key }),
  ),
  mockHttp.post('/api/v1/nodes/{key}/access/measure', ({ params, response }) =>
    response(202).json({
      ...nodeAccessMeasureOperationFixture,
      id: `op-node-access-measure-${params.key}`,
    }),
  ),
];

export const unauthenticatedHandlers = [
  mockHttp.get('/api/v1/auth/session', ({ response }) =>
    response(401).json(problemFixture),
  ),
];
