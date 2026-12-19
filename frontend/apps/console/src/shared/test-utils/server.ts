import { handlers } from '@proxy-pool/api-client/mocks';
import { setupServer } from 'msw/node';

/**
 * Shared MSW server for component/page tests. Handlers are typed by
 * openapi-msw (`@proxy-pool/api-client/mocks`); feature tests override handlers
 * with `server.use(...)` and `server.resetHandlers()` runs after each test.
 */
export const server = setupServer(...handlers);
