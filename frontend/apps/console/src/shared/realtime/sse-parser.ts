/**
 * Incremental Server-Sent Events parser used with fetch() + ReadableStream.
 * Spec: https://html.spec.whatwg.org/multipage/server-sent-events.html
 *
 * - comment lines (`: ping`) are ignored
 * - multi-line `data:` fields are joined with `\n`
 * - CRLF, LF and CR line endings and chunk splits are handled
 * - `id` persists across events until an empty `id:` resets it
 */
export interface SseEvent {
  /** Last event id (if any). Used for Last-Event-ID reconnect/replay. */
  id?: string;
  /** Event type: defaults to "message"; e.g. "engine.rebuilt", "stream.gap", "log". */
  event: string;
  /** Raw data payload (JSON for structured events). */
  data: string;
  /** Reconnection delay hint in milliseconds (`retry:` field). */
  retry?: number;
}

function findLineBreak(buffer: string): number {
  const lf = buffer.indexOf('\n');
  const cr = buffer.indexOf('\r');
  if (lf === -1) return cr;
  if (cr === -1) return lf;
  return Math.min(lf, cr);
}

export class SseParser {
  private buffer = '';
  private started = false;
  private dataLines: string[] = [];
  private eventType: string | undefined;
  private currentId: string | undefined;
  private retry: number | undefined;

  /** Feed decoded text; returns the events completed by this chunk. */
  push(chunk: string): SseEvent[] {
    let input = chunk;
    if (!this.started) {
      this.started = true;
      if (input.charCodeAt(0) === 0xfeff) {
        input = input.slice(1);
      }
    }
    this.buffer += input;
    const events: SseEvent[] = [];

    for (;;) {
      const lineEnd = findLineBreak(this.buffer);
      if (lineEnd === -1) break;
      const isCr = this.buffer[lineEnd] === '\r';
      // A trailing CR may be the first half of a CRLF split across chunks.
      if (isCr && lineEnd === this.buffer.length - 1) break;
      const line = this.buffer.slice(0, lineEnd);
      const terminatorLength =
        isCr && this.buffer[lineEnd + 1] === '\n' ? 2 : 1;
      this.buffer = this.buffer.slice(lineEnd + terminatorLength);
      const event = this.processLine(line);
      if (event) events.push(event);
    }
    return events;
  }

  /** Flush at stream end: process any trailing line and pending event. */
  finish(): SseEvent[] {
    const events: SseEvent[] = [];
    if (this.buffer.length > 0) {
      const line = this.buffer;
      this.buffer = '';
      const event = this.processLine(line);
      if (event) events.push(event);
    }
    const pending = this.dispatch();
    if (pending) events.push(pending);
    return events;
  }

  private processLine(line: string): SseEvent | null {
    if (line === '') {
      return this.dispatch();
    }
    if (line.startsWith(':')) {
      // Comment / heartbeat.
      return null;
    }
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);

    switch (field) {
      case 'data':
        this.dataLines.push(value);
        break;
      case 'event':
        this.eventType = value;
        break;
      case 'id':
        if (!value.includes('\u0000')) {
          // Empty `id:` resets the last event id (SSE spec).
          this.currentId = value === '' ? undefined : value;
        }
        break;
      case 'retry':
        if (/^\d+$/.test(value)) {
          this.retry = Number(value);
        }
        break;
      default:
        break;
    }
    return null;
  }

  private dispatch(): SseEvent | null {
    if (this.dataLines.length === 0) {
      this.eventType = undefined;
      this.retry = undefined;
      return null;
    }
    const event: SseEvent = {
      event: this.eventType || 'message',
      data: this.dataLines.join('\n'),
    };
    if (this.currentId !== undefined) event.id = this.currentId;
    if (this.retry !== undefined) event.retry = this.retry;
    this.dataLines = [];
    this.eventType = undefined;
    this.retry = undefined;
    return event;
  }
}
