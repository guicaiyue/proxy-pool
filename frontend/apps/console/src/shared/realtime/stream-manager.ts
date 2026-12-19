import type { SseEvent } from './sse-parser';
import {
  StreamConnection,
  type BackoffOptions,
  type ConnectionStatus,
  type SleepFn,
} from './stream-connection';

export const CORE_CHANNELS = ['events', 'operations'] as const;
export const LOG_CHANNELS = ['logs'] as const;

export interface StreamManagerOptions {
  baseUrl?: string;
  getToken: () => string | null | undefined;
  onUnauthorized?: () => void;
  fetchImpl?: typeof fetch;
  random?: () => number;
  sleep?: SleepFn;
  backoff?: Partial<BackoffOptions>;
}

export function buildStreamUrl(baseUrl: string, channels: readonly string[]): string {
  const prefix = baseUrl.replace(/\/+$/, '');
  const query = new URLSearchParams({ channels: channels.join(',') });
  return `${prefix}/api/v1/stream?${query.toString()}`;
}

type EventListener = (event: SseEvent) => void;
type StatusListener = (status: ConnectionStatus) => void;
type GapListener = () => void;

/**
 * Realtime SSE singleton manager.
 *
 * - core connection: channels=events,operations (events + operation updates)
 * - logs connection: channels=logs (started only when the logs page asks)
 * - `stream.gap` invokes gap listeners => refetch /snapshot + /node-status
 * - logout/401 calls stopAll() from the app-level unauthorized handler
 */
export class StreamManager {
  private readonly options: StreamManagerOptions;
  private core: StreamConnection | undefined;
  private logs: StreamConnection | undefined;
  private coreStatus: ConnectionStatus = 'idle';
  private logsStatus: ConnectionStatus = 'idle';
  private readonly statusListeners = new Set<StatusListener>();
  private readonly logsStatusListeners = new Set<StatusListener>();
  private readonly eventListeners = new Set<EventListener>();
  private readonly logListeners = new Set<EventListener>();
  private readonly gapListeners = new Set<GapListener>();

  constructor(options: StreamManagerOptions) {
    this.options = options;
  }

  /*
   * Public methods are arrow-function fields so they stay bound to this
   * instance when passed as callbacks (React's useSyncExternalStore, event
   * handlers, destructuring in features). Never replace them with prototype
   * methods that depend on the call-site receiver.
   */
  startCore = (): void => {
    if (this.core) return;
    const connection = new StreamConnection({
      url: buildStreamUrl(this.options.baseUrl ?? '', CORE_CHANNELS),
      getToken: this.options.getToken,
      fetchImpl: this.options.fetchImpl,
      random: this.options.random,
      sleep: this.options.sleep,
      backoff: this.options.backoff,
      onUnauthorized: this.options.onUnauthorized,
      onStatus: (status) => this.setCoreStatus(status),
      onEvent: (event) => this.handleCoreEvent(event),
    });
    this.core = connection;
    connection.start();
  };

  stopCore = (): void => {
    this.core?.stop();
    this.core = undefined;
    this.setCoreStatus('stopped');
  };

  startLogs = (): void => {
    if (this.logs) return;
    const connection = new StreamConnection({
      url: buildStreamUrl(this.options.baseUrl ?? '', LOG_CHANNELS),
      getToken: this.options.getToken,
      fetchImpl: this.options.fetchImpl,
      random: this.options.random,
      sleep: this.options.sleep,
      backoff: this.options.backoff,
      onUnauthorized: this.options.onUnauthorized,
      onStatus: (status) => this.setLogsStatus(status),
      onEvent: (event) => {
        for (const listener of [...this.logListeners]) {
          try {
            listener(event);
          } catch {
            // ignore listener failures
          }
        }
      },
    });
    this.logs = connection;
    connection.start();
  };

  stopLogs = (): void => {
    this.logs?.stop();
    this.logs = undefined;
    this.setLogsStatus('stopped');
  };

  /** Stop both connections (logout, 401, app teardown). */
  stopAll = (): void => {
    this.stopCore();
    this.stopLogs();
  };

  getStatus = (): ConnectionStatus => this.coreStatus;

  getLogsStatus = (): ConnectionStatus => this.logsStatus;

  subscribeStatus = (listener: StatusListener): (() => void) => {
    this.statusListeners.add(listener);
    return () => {
      this.statusListeners.delete(listener);
    };
  };

  /** Subscribe to the dedicated channels=logs connection status. */
  subscribeLogsStatus = (listener: StatusListener): (() => void) => {
    this.logsStatusListeners.add(listener);
    return () => {
      this.logsStatusListeners.delete(listener);
    };
  };

  /** Domain events from the core connection (engine.rebuilt, node.health_changed, ...). */
  addEventListener = (listener: EventListener): (() => void) => {
    this.eventListeners.add(listener);
    return () => {
      this.eventListeners.delete(listener);
    };
  };

  /** Log lines from the dedicated channels=logs connection. */
  addLogListener = (listener: EventListener): (() => void) => {
    this.logListeners.add(listener);
    return () => {
      this.logListeners.delete(listener);
    };
  };

  /**
   * `stream.gap` callback: the replay window was exceeded, fetch a full
   * snapshot (/snapshot + /node-status) and refresh queries.
   */
  addGapListener = (listener: GapListener): (() => void) => {
    this.gapListeners.add(listener);
    return () => {
      this.gapListeners.delete(listener);
    };
  };

  private setCoreStatus = (status: ConnectionStatus): void => {
    if (this.coreStatus === status) return;
    this.coreStatus = status;
    this.emitTo(this.statusListeners, status);
  };

  private setLogsStatus = (status: ConnectionStatus): void => {
    if (this.logsStatus === status) return;
    this.logsStatus = status;
    this.emitTo(this.logsStatusListeners, status);
  };

  private emitTo(listeners: Set<StatusListener>, status: ConnectionStatus): void {
    for (const listener of [...listeners]) {
      try {
        listener(status);
      } catch {
        // ignore listener failures
      }
    }
  }

  private handleCoreEvent = (event: SseEvent): void => {
    for (const listener of [...this.eventListeners]) {
      try {
        listener(event);
      } catch {
        // ignore listener failures
      }
    }
    if (event.event === 'stream.gap') {
      for (const listener of [...this.gapListeners]) {
        try {
          listener();
        } catch {
          // ignore listener failures
        }
      }
    }
  };
}
