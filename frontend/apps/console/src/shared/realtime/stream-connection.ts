import { SseParser, type SseEvent } from './sse-parser';

export type ConnectionStatus = 'idle' | 'connecting' | 'open' | 'reconnecting' | 'stopped';

export interface BackoffOptions {
  /** First retry delay. */
  baseMs: number;
  /** Maximum retry delay. */
  maxMs: number;
  /** Exponential growth factor. */
  factor: number;
  /** Fractional jitter applied symmetrically (0 = none, 0.2 = ±20%). */
  jitter: number;
}

export const DEFAULT_BACKOFF: BackoffOptions = {
  baseMs: 1000,
  maxMs: 30_000,
  factor: 2,
  jitter: 0.2,
};

export type SleepFn = (ms: number, signal: AbortSignal) => Promise<void>;

export interface StreamConnectionOptions {
  /** Full SSE URL, e.g. /api/v1/stream?channels=events,operations */
  url: string;
  /** Bearer token getter (token never goes into the URL). */
  getToken: () => string | null | undefined;
  onEvent: (event: SseEvent) => void;
  onStatus?: (status: ConnectionStatus) => void;
  /** Called once on 401 before the connection stops; no auto-retry afterwards. */
  onUnauthorized?: () => void;
  fetchImpl?: typeof fetch;
  backoff?: Partial<BackoffOptions>;
  random?: () => number;
  sleep?: SleepFn;
  initialLastEventId?: string;
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener('abort', done, { once: true });
  });
}

/**
 * One authenticated SSE connection: fetch + ReadableStream, Last-Event-ID,
 * exponential backoff with jitter, 401 handling and clean abort on stop().
 */
export class StreamConnection {
  private readonly url: string;
  private readonly getToken: () => string | null | undefined;
  private readonly onEvent: (event: SseEvent) => void;
  private readonly onStatus?: (status: ConnectionStatus) => void;
  private readonly onUnauthorized?: () => void;
  private readonly fetchImpl: typeof fetch;
  private readonly backoff: BackoffOptions;
  private readonly random: () => number;
  private readonly sleep: SleepFn;
  private lastEventId: string | undefined;
  private attempt = 0;
  private running = false;
  private status: ConnectionStatus = 'idle';
  private controller: AbortController | undefined;

  constructor(options: StreamConnectionOptions) {
    this.url = options.url;
    this.getToken = options.getToken;
    this.onEvent = options.onEvent;
    this.onStatus = options.onStatus;
    this.onUnauthorized = options.onUnauthorized;
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.backoff = { ...DEFAULT_BACKOFF, ...options.backoff };
    this.random = options.random ?? Math.random;
    this.sleep = options.sleep ?? abortableSleep;
    this.lastEventId = options.initialLastEventId;
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  getLastEventId(): string | undefined {
    return this.lastEventId;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.attempt = 0;
    void this.run();
  }

  stop(): void {
    this.running = false;
    this.controller?.abort();
    this.setStatus('stopped');
  }

  private setStatus(status: ConnectionStatus): void {
    if (this.status === status) return;
    this.status = status;
    try {
      this.onStatus?.(status);
    } catch {
      // Listener failures must never break reconnection.
    }
  }

  private computeDelay(): number {
    const exponent = Math.max(0, this.attempt - 1);
    const capped = Math.min(this.backoff.maxMs, this.backoff.baseMs * this.backoff.factor ** exponent);
    const jittered = capped * (1 + (this.random() * 2 - 1) * this.backoff.jitter);
    return Math.max(0, Math.round(jittered));
  }

  private dispatchEvents(events: SseEvent[]): void {
    for (const event of events) {
      if (event.id !== undefined) {
        this.lastEventId = event.id;
      }
      try {
        this.onEvent(event);
      } catch {
        // A consumer bug must not kill the stream loop.
      }
    }
  }

  private async run(): Promise<void> {
    while (this.running) {
      const token = this.getToken();
      if (!token) {
        this.running = false;
        this.setStatus('stopped');
        return;
      }
      this.setStatus('connecting');
      const controller = new AbortController();
      this.controller = controller;

      try {
        const headers = new Headers({ Accept: 'text/event-stream' });
        headers.set('Authorization', `Bearer ${token}`);
        if (this.lastEventId !== undefined) {
          headers.set('Last-Event-ID', this.lastEventId);
        }
        const response = await this.fetchImpl(this.url, {
          method: 'GET',
          headers,
          signal: controller.signal,
          cache: 'no-store',
          credentials: 'omit',
        });

        if (response.status === 401) {
          this.running = false;
          this.setStatus('stopped');
          this.onUnauthorized?.();
          return;
        }
        if (response.status === 403) {
          this.running = false;
          this.setStatus('stopped');
          return;
        }
        if (!response.ok || !response.body) {
          throw new Error(`SSE request failed with HTTP ${response.status}`);
        }

        this.setStatus('open');

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        const parser = new SseParser();
        let receivedData = false;
        while (this.running) {
          const { value, done } = await reader.read();
          if (done) break;
          if (!receivedData) {
            // Only reset backoff after the server actually starts streaming;
            // an immediate EOF/accept-close loop must keep backing off.
            receivedData = true;
            this.attempt = 0;
          }
          this.dispatchEvents(parser.push(decoder.decode(value, { stream: true })));
        }
        if (this.running) {
          this.dispatchEvents(parser.push(decoder.decode()));
          this.dispatchEvents(parser.finish());
        }
      } catch {
        if (!this.running || controller.signal.aborted) {
          return;
        }
      } finally {
        if (this.controller === controller) {
          this.controller = undefined;
        }
      }

      if (!this.running) return;

      this.attempt += 1;
      this.setStatus('reconnecting');
      const delay = this.computeDelay();
      const sleepController = new AbortController();
      this.controller = sleepController;
      // stop() aborts this.controller, which is the sleep controller here.
      await this.sleep(delay, sleepController.signal);
      if (!this.running) return;
    }
  }
}
