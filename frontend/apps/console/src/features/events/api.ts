import { queryOptions } from '@tanstack/react-query';
import { apiClient } from '../../shared/api/client';
import {
  EVENT_BUFFER_LIMIT,
  EVENT_PAGE_LIMIT,
  EVENTS_POLL_MS,
  maxEventSeq,
  mergeEvents,
  type Event,
  type EventList,
} from './model';

export const eventsKeys = {
  all: ['events'] as const,
  history: ['events', 'history'] as const,
};

export interface EventPageArgs {
  afterSeq?: number;
  limit?: number;
}

export async function fetchEventPage(args: EventPageArgs): Promise<EventList> {
  const query: { after_seq?: number; limit?: number } = {};
  if (args.afterSeq !== undefined) query.after_seq = args.afterSeq;
  if (args.limit !== undefined) query.limit = args.limit;
  const result = await apiClient.raw.GET('/api/v1/events', { params: { query } });
  return apiClient.unwrap(result);
}

/**
 * Load persisted events. The endpoint only pages forward from `after_seq`, so
 * after the first page we learn `latest_seq` and jump to the tail window
 * (at most EVENT_BUFFER_LIMIT events) instead of paging the entire history.
 * Returns events newest-first.
 */
export async function fetchEventsHistory(): Promise<EventList> {
  const first = await fetchEventPage({ afterSeq: 0, limit: EVENT_PAGE_LIMIT });
  let items = mergeEvents(first.items);
  let latestSeq = Math.max(first.latest_seq, maxEventSeq(first.items));
  const lastSeq = maxEventSeq(first.items);

  if (latestSeq > lastSeq) {
    let after = Math.max(lastSeq, latestSeq - EVENT_BUFFER_LIMIT);
    const tail: Event[] = [];
    for (let page = 0; page < 10 && after < latestSeq; page += 1) {
      const data = await fetchEventPage({ afterSeq: after, limit: EVENT_PAGE_LIMIT });
      if (data.items.length === 0) break;
      tail.push(...data.items);
      latestSeq = Math.max(latestSeq, data.latest_seq);
      const next = maxEventSeq(data.items);
      if (next <= after) break;
      after = next;
      if (data.items.length < EVENT_PAGE_LIMIT) break;
    }
    if (tail.length > 0) items = mergeEvents(items, tail);
  }

  return { items, latest_seq: Math.max(latestSeq, maxEventSeq(items)) };
}

/** Fetch events after a sequence number (gap fill after a reconnect hole). */
export async function fetchEventsAfter(afterSeq: number): Promise<Event[]> {
  const collected: Event[] = [];
  let after = afterSeq;
  for (let page = 0; page < 5; page += 1) {
    const data = await fetchEventPage({ afterSeq: after, limit: EVENT_PAGE_LIMIT });
    if (data.items.length === 0) break;
    collected.push(...data.items);
    const next = maxEventSeq(data.items);
    if (data.items.length < EVENT_PAGE_LIMIT || next <= after) break;
    after = next;
  }
  return mergeEvents(collected);
}

export function eventsHistoryQueryOptions(paused: boolean) {
  return queryOptions<EventList>({
    queryKey: eventsKeys.history,
    queryFn: fetchEventsHistory,
    staleTime: 0,
    refetchOnWindowFocus: false,
    refetchInterval: paused ? false : EVENTS_POLL_MS,
    refetchIntervalInBackground: false,
  });
}
