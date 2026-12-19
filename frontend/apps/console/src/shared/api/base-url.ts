/**
 * API origin. Empty string means same-origin (Vite dev proxy handles /api).
 * Never embed credentials or tokens in this value.
 *
 * In Vitest (mode === 'test') Node's Request requires an absolute URL, so tests
 * target http://localhost; MSW handlers without a baseUrl match any origin.
 */
const configured = (import.meta.env.VITE_API_BASE_URL ?? '').replace(/\/+$/, '');

export const API_BASE_URL: string =
  configured || (import.meta.env.MODE === 'test' ? 'http://localhost' : '');
