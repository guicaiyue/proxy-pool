import { cn } from './cn';

type VariantMap = Record<string, Record<string, string>>;

export interface VariantConfig<V extends VariantMap> {
  variants: V;
  defaultVariants?: { [K in keyof V]?: keyof V[K] };
}

export type VariantSelection<V extends VariantMap> = {
  [K in keyof V]?: keyof V[K];
};

/**
 * Minimal `cva`-style variant resolver: maps named variant values to class
 * strings and merges them with tailwind-merge via `cn`. Keeps the package free
 * of a runtime variant-library dependency.
 */
export function createVariants<V extends VariantMap>(base: string, config: VariantConfig<V>) {
  return (selection: VariantSelection<V> & { className?: string } = {}): string => {
    const parts: string[] = [base];
    const keys = Object.keys(config.variants) as Array<keyof V & string>;
    for (const key of keys) {
      const table = config.variants[key];
      const chosen = selection[key] ?? config.defaultVariants?.[key];
      if (chosen === undefined) continue;
      const value = String(chosen);
      const cls = table[value];
      if (cls) parts.push(cls);
    }
    if (selection.className) parts.push(selection.className);
    return cn(...parts);
  };
}
