import { afterEach, describe, expect, it, vi } from 'vitest';
import { fetchAccounts, fetchEntryCandidates } from '../api';

function jsonResponse(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  });
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('ports api cancellation', () => {
  it('uses the same abort signal for every accounts page', async () => {
    const controller = new AbortController();
    const requests: AbortSignal[] = [];
    let page = 0;
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockImplementation(async (input) => {
        requests.push((input as Request).signal);
        page += 1;
        return page === 1
          ? jsonResponse({ items: [{ id: 1 }], next_cursor: 'cursor-2' })
          : jsonResponse({ items: [{ id: 2 }], next_cursor: null });
      });

    await expect(fetchAccounts(7, controller.signal)).resolves.toHaveLength(2);
    expect(fetchSpy).toHaveBeenCalledTimes(2);
    expect(requests).toHaveLength(2);
    expect(requests.every((signal) => !signal.aborted)).toBe(true);

    // Both page requests follow the one caller signal.
    controller.abort();
    expect(requests.every((signal) => signal.aborted)).toBe(true);
  });

  it('stops account pagination after cancellation instead of asking for the next page', async () => {
    const controller = new AbortController();
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockImplementation(async (input) => {
        const signal = (input as Request).signal;
        // Let page 1 resolve, then abort before the loop can request page 2.
        queueMicrotask(() => controller.abort());
        expect(signal.aborted).toBe(false);
        return jsonResponse({ items: [{ id: 1 }], next_cursor: 'cursor-2' });
      });

    await expect(fetchAccounts(7, controller.signal)).rejects.toMatchObject({
      name: 'AbortError',
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it('aborts the candidates HTTP request through the query signal', async () => {
    const controller = new AbortController();
    let receivedSignal: AbortSignal | undefined;
    let started!: () => void;
    const requestStarted = new Promise<void>((resolve) => {
      started = resolve;
    });
    vi.spyOn(globalThis, 'fetch').mockImplementation((input) => {
      const request = input as Request;
      receivedSignal = request.signal;
      started();
      return new Promise<Response>((_, reject) => {
        request.signal.addEventListener(
          'abort',
          () => reject(request.signal.reason),
          { once: true },
        );
      });
    });

    const pending = fetchEntryCandidates(3, controller.signal);
    await requestStarted;
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
    expect(receivedSignal?.aborted).toBe(true);
  });
});
