import type { Entry, EntryCategory } from './api';

export interface EntryGroup {
  /** Stable React key: `category:<id>` or `uncategorized`. */
  key: string;
  /** null for the uncategorized bucket. */
  category: EntryCategory | null;
  entries: Entry[];
}

export const UNCATEGORIZED_KEY = 'uncategorized';

/**
 * Bucket entries by category in the order the API returns categories (system
 * category first, then sort_order). Entries pointing at a category that no
 * longer exists land in the uncategorized bucket instead of vanishing, and the
 * bucket is appended last.
 */
export function groupEntriesByCategory(
  entries: Entry[],
  categories: EntryCategory[],
): EntryGroup[] {
  const known = new Set(categories.map((category) => category.id));
  const groups: EntryGroup[] = categories.map((category) => ({
    key: `category:${category.id}`,
    category,
    entries: entries.filter((entry) => entry.category_id === category.id),
  }));
  const uncategorized = entries.filter(
    (entry) => entry.category_id == null || !known.has(entry.category_id),
  );
  if (uncategorized.length > 0 || categories.length === 0) {
    groups.push({
      key: UNCATEGORIZED_KEY,
      category: null,
      entries: uncategorized,
    });
  }
  return groups;
}

/** The category an entry belongs to, if it still exists. */
export function categoryOfEntry(
  entry: Entry,
  categories: EntryCategory[],
): EntryCategory | null {
  if (entry.category_id == null) return null;
  return (
    categories.find((category) => category.id === entry.category_id) ?? null
  );
}
