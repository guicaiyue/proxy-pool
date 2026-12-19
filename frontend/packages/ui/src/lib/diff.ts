export type DiffLineType = 'added' | 'removed' | 'context' | 'meta';

export interface DiffLine {
  type: DiffLineType;
  text: string;
  /** 1-based line number in the "before" text (for removed/context lines). */
  oldLine?: number;
  /** 1-based line number in the "after" text (for added/context lines). */
  newLine?: number;
}

/** Guard for the quadratic LCS table: beyond this we fall back to full replace. */
const MAX_LCS_CELLS = 250_000;

function splitLines(text: string): string[] {
  if (text === '') return [];
  return text.replace(/\r\n?/g, '\n').split('\n');
}

/**
 * Small, dependency-free line diff (LCS). Produces context/added/removed lines
 * with old/new line numbers, suitable for `DiffView`. Large inputs degrade to
 * "all removed + all added" so the UI never allocates a giant table.
 */
export function computeLineDiff(before: string, after: string): DiffLine[] {
  const a = splitLines(before);
  const b = splitLines(after);

  if (a.length === 0 && b.length === 0) return [];
  if (a.length === 0) return b.map((text, i) => ({ type: 'added' as const, text, newLine: i + 1 }));
  if (b.length === 0) return a.map((text, i) => ({ type: 'removed' as const, text, oldLine: i + 1 }));

  if (a.length * b.length > MAX_LCS_CELLS) {
    return [
      ...a.map((text, i) => ({ type: 'removed' as const, text, oldLine: i + 1 })),
      ...b.map((text, i) => ({ type: 'added' as const, text, newLine: i + 1 })),
    ];
  }

  const rows = a.length + 1;
  const cols = b.length + 1;
  const table = new Uint32Array(rows * cols);
  for (let i = a.length - 1; i >= 0; i -= 1) {
    for (let j = b.length - 1; j >= 0; j -= 1) {
      table[i * cols + j] =
        a[i] === b[j]
          ? table[(i + 1) * cols + (j + 1)] + 1
          : Math.max(table[(i + 1) * cols + j], table[i * cols + (j + 1)]);
    }
  }

  const out: DiffLine[] = [];
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    if (a[i] === b[j]) {
      out.push({ type: 'context', text: a[i], oldLine: i + 1, newLine: j + 1 });
      i += 1;
      j += 1;
    } else if (table[(i + 1) * cols + j] >= table[i * cols + (j + 1)]) {
      out.push({ type: 'removed', text: a[i], oldLine: i + 1 });
      i += 1;
    } else {
      out.push({ type: 'added', text: b[j], newLine: j + 1 });
      j += 1;
    }
  }
  while (i < a.length) {
    out.push({ type: 'removed', text: a[i], oldLine: i + 1 });
    i += 1;
  }
  while (j < b.length) {
    out.push({ type: 'added', text: b[j], newLine: j + 1 });
    j += 1;
  }
  return out;
}
