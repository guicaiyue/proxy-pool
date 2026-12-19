/**
 * Copy text to the clipboard with a legacy fallback for plain-HTTP intranets
 * where `navigator.clipboard` is unavailable (non-secure context / older
 * browsers). Returns true when the copy was acknowledged by the platform.
 */
export async function copyText(text: string): Promise<boolean> {
  if (
    typeof navigator !== 'undefined' &&
    navigator.clipboard &&
    typeof navigator.clipboard.writeText === 'function'
  ) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Permission denied / insecure context / document not focused: fall through.
    }
  }
  return legacyCopy(text);
}

/**
 * Hidden-textarea + `document.execCommand('copy')` fallback. The textarea is
 * appended off-screen, selected, copied and always removed again.
 */
export function legacyCopy(text: string): boolean {
  if (typeof document === 'undefined' || !document.body) return false;
  if (typeof document.execCommand !== 'function') return false;

  const textarea = document.createElement('textarea');
  textarea.value = text;
  textarea.setAttribute('readonly', '');
  textarea.setAttribute('aria-hidden', 'true');
  textarea.tabIndex = -1;
  textarea.style.position = 'fixed';
  textarea.style.top = '0';
  textarea.style.left = '-9999px';
  textarea.style.opacity = '0';

  const active = document.activeElement as HTMLElement | null;
  document.body.appendChild(textarea);
  let ok = false;
  try {
    textarea.focus();
    textarea.select();
    textarea.setSelectionRange(0, text.length);
    ok = document.execCommand('copy') === true;
  } catch {
    ok = false;
  } finally {
    document.body.removeChild(textarea);
    if (active && typeof active.focus === 'function') active.focus();
  }
  return ok;
}
