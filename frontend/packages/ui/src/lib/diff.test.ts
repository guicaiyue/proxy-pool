import { describe, expect, it } from 'vitest';
import { computeLineDiff } from '../index';

describe('computeLineDiff', () => {
  it('marks unchanged, removed and added lines with line numbers', () => {
    const diff = computeLineDiff('a\nb\nc', 'a\nB\nc');
    expect(diff.map((line) => line.type)).toEqual(['context', 'removed', 'added', 'context']);
    expect(diff[0]).toMatchObject({ text: 'a', oldLine: 1, newLine: 1 });
    expect(diff[1]).toMatchObject({ text: 'b', oldLine: 2 });
    expect(diff[2]).toMatchObject({ text: 'B', newLine: 2 });
    expect(diff[3]).toMatchObject({ text: 'c', oldLine: 3, newLine: 3 });
  });

  it('handles empty inputs and CRLF', () => {
    expect(computeLineDiff('', '')).toEqual([]);
    expect(computeLineDiff('', 'x').map((l) => l.type)).toEqual(['added']);
    expect(computeLineDiff('x', '').map((l) => l.type)).toEqual(['removed']);
    expect(computeLineDiff('a\r\nb', 'a\nb').every((l) => l.type === 'context')).toBe(true);
  });
});
