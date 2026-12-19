/**
 * Resolve the post-login redirect to an internal, same-origin path.
 * Anything that could leave the console (absolute URLs, protocol-relative
 * paths, backslash tricks, control characters) falls back to the dashboard.
 */
export function safeRedirectTarget(raw: string | null | undefined): string {
  if (!raw) return '/';
  const value = raw.trim();
  if (!value.startsWith('/')) return '/';
  if (value.startsWith('//')) return '/';
  if (value.includes('\\')) return '/';
  // Reject control characters (CR/LF/NUL/etc.) that browsers may normalize.
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code <= 0x1f || code === 0x7f) return '/';
  }
  if (value === '/login' || value.startsWith('/login?') || value.startsWith('/login#')) {
    return '/';
  }
  return value;
}
