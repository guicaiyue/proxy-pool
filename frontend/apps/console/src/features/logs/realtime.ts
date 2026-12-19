import { useEffect, useState } from 'react';
import { streamManager, type ConnectionStatus } from '../../shared/realtime';

export interface LogsConnectionStatus {
  core: ConnectionStatus;
  logs: ConnectionStatus;
}

/**
 * Connection status for the core stream and the dedicated channels=logs stream.
 * The shared manager emits core status changes through `subscribeStatus`; log
 * connection transitions are read from `getLogsStatus()` whenever the manager
 * notifies or on a light 1s sync (the logs status has no dedicated emitter).
 */
export function useLogsConnectionStatus(): LogsConnectionStatus {
  const [status, setStatus] = useState<LogsConnectionStatus>(() => ({
    core: streamManager.getStatus(),
    logs: streamManager.getLogsStatus(),
  }));

  useEffect(() => {
    const sync = (): void => {
      const next: LogsConnectionStatus = {
        core: streamManager.getStatus(),
        logs: streamManager.getLogsStatus(),
      };
      setStatus((prev) =>
        prev.core === next.core && prev.logs === next.logs ? prev : next,
      );
    };
    sync();
    const unsubscribe = streamManager.subscribeStatus(sync);
    const timer = window.setInterval(sync, 1000);
    return () => {
      unsubscribe();
      window.clearInterval(timer);
    };
  }, []);

  return status;
}
