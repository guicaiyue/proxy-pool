import { describe, expect, it } from 'vitest';
import { SseParser } from './sse-parser';

describe('SseParser', () => {
  it('parses events split across arbitrary chunks', () => {
    const parser = new SseParser();
    const events = [
      ...parser.push('id: 1\nevent: engine.reb'),
      ...parser.push('uilt\ndata: {"hash":"abc"}\n'),
      ...parser.push('\n: ping\n\n'),
      ...parser.push('event: stream.gap\n'),
    ];
    expect(events).toEqual([
      { id: '1', event: 'engine.rebuilt', data: '{"hash":"abc"}' },
    ]);
    const gap = parser.push('data: {}\n\n');
    expect(gap).toEqual([{ id: '1', event: 'stream.gap', data: '{}' }]);
  });

  it('ignores comment/heartbeat lines and empty blocks', () => {
    const parser = new SseParser();
    expect(parser.push(': ping\n\n: another\n\n')).toEqual([]);
    expect(parser.push('data: ok\n\n')).toEqual([{ event: 'message', data: 'ok' }]);
  });

  it('joins multi-line data and handles CRLF split across chunks', () => {
    const parser = new SseParser();
    expect(parser.push('data: line1\r')).toEqual([]);
    expect(parser.push('\ndata: line2\r\nevent: node.catalog_changed\r\n\r\n')).toEqual([
      { event: 'node.catalog_changed', data: 'line1\nline2' },
    ]);
  });

  it('strips a leading BOM, keeps id until reset, and parses retry', () => {
    const parser = new SseParser();
    const first = parser.push('\uFEFFid: 9\ndata: a\n\n');
    expect(first).toEqual([{ id: '9', event: 'message', data: 'a' }]);
    const second = parser.push('data: b\nretry: 1500\n\n');
    expect(second).toEqual([{ id: '9', event: 'message', data: 'b', retry: 1500 }]);
    const third = parser.push('id:\ndata: c\n\n');
    expect(third).toEqual([{ event: 'message', data: 'c' }]);
  });

  it('flushes a trailing event without a final blank line at stream end', () => {
    const parser = new SseParser();
    expect(parser.push('event: log\ndata: hello')).toEqual([]);
    expect(parser.finish()).toEqual([{ event: 'log', data: 'hello' }]);
  });

  it('ignores an id field containing NUL', () => {
    const parser = new SseParser();
    expect(parser.push('id: bad\u0000id\ndata: x\n\n')).toEqual([
      { event: 'message', data: 'x' },
    ]);
  });
});
