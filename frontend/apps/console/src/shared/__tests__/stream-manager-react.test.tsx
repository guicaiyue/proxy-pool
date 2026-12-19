import { act, render, screen, waitFor } from '@testing-library/react';
import { useSyncExternalStore } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { StreamManager } from '../realtime/stream-manager';

function openResponse(): Response {
  const stream = new ReadableStream<Uint8Array>({
    start() {
      // Keep the SSE stream open until the manager stops.
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { 'Content-Type': 'text/event-stream' },
  });
}

/**
 * Regression test for the authenticated-shell crash: StreamManager methods
 * are passed unbound as useSyncExternalStore callbacks (subscribe/get).
 */
function StatusProbe({ manager }: { manager: StreamManager }) {
  const status = useSyncExternalStore(
    manager.subscribeStatus,
    manager.getStatus,
    manager.getStatus,
  );
  return <span data-testid="stream-status">{status}</span>;
}

describe('StreamManager methods as React callbacks', () => {
  it('can be passed unbound to useSyncExternalStore without losing this', async () => {
    const fetchImpl = vi.fn<typeof fetch>(async () => openResponse());
    const manager = new StreamManager({
      baseUrl: '',
      getToken: () => 'tok',
      fetchImpl,
    });

    render(<StatusProbe manager={manager} />);
    expect(screen.getByTestId('stream-status').textContent).toBe('idle');

    act(() => {
      manager.startCore();
    });
    await waitFor(() => expect(screen.getByTestId('stream-status').textContent).toBe('open'));

    act(() => {
      manager.stopAll();
    });
    expect(screen.getByTestId('stream-status').textContent).toBe('stopped');
  });
});
