import { useEffect, useState } from 'react';
import { streamManager, type ConnectionStatus } from '../../shared/realtime';

export function useCoreConnectionStatus(): ConnectionStatus {
  const [status, setStatus] = useState<ConnectionStatus>(() => streamManager.getStatus());

  useEffect(() => {
    const sync = (): void => setStatus(streamManager.getStatus());
    sync();
    return streamManager.subscribeStatus(sync);
  }, []);

  return status;
}
