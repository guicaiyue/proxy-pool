/**
 * JSON.stringify that never throws: BigInt becomes a string, cycles are
 * replaced with "[Circular]" and undefined renders as "null".
 */
export function stringifyJson(value: unknown, space: number | string = 2): string {
  const seen = new WeakSet<object>();
  try {
    const result = JSON.stringify(
      value,
      (_key, val: unknown) => {
        if (typeof val === 'bigint') return val.toString();
        if (typeof val === 'object' && val !== null) {
          if (seen.has(val)) return '[Circular]';
          seen.add(val);
        }
        return val;
      },
      space,
    );
    return result === undefined ? 'null' : result;
  } catch {
    return String(value);
  }
}

/**
 * Pretty-print a value for JsonView. A string that parses as JSON is shown
 * pretty-printed; other strings are shown verbatim.
 */
export function formatJsonValue(value: unknown): string {
  if (typeof value === 'string') {
    try {
      const parsed: unknown = JSON.parse(value);
      return stringifyJson(parsed);
    } catch {
      return value;
    }
  }
  return stringifyJson(value);
}
