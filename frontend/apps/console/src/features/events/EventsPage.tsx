import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Badge,
  Button,
  EmptyState,
  JsonView,
  LoadingState,
  PageHeader,
  Select,
  Toolbar,
  ToolbarSpacer,
} from '@proxy-pool/ui';
import { useEffect, useMemo, useRef, useState } from 'react';
import { formatTimestamp } from '../../shared/format/format';
import { streamManager } from '../../shared/realtime';
import { eventsHistoryQueryOptions, eventsKeys, fetchEventsAfter } from './api';
import {
  EVENT_BUFFER_LIMIT,
  KNOWN_EVENT_TYPES,
  eventTypeTone,
  maxEventSeq,
  mergeEvents,
  mergeHistoryWithLive,
  parseEventSse,
  summarizeEvent,
  type Event,
  type EventList,
} from './model';
import { useCoreConnectionStatus } from './realtime';
import { ConnectionStatusBadge, ProblemAlert } from './ui';

function EventRow({ event }: { event: Event }) {
  const [open, setOpen] = useState(false);
  const detailId = `event-detail-${event.seq}`;
  const detail = event.data ?? { seq: event.seq, type: event.type, at: event.at };
  return (
    <li
      className="rounded-md border border-border bg-surface p-3"
      data-testid={`event-${event.seq}`}
    >
      <div className="flex flex-wrap items-start gap-2">
        <span className="pt-0.5 font-mono text-xs text-text-muted">#{event.seq}</span>
        <Badge tone={eventTypeTone(event.type)}>{event.type}</Badge>
        <time className="pt-0.5 text-xs text-text-muted" dateTime={event.at}>
          {formatTimestamp(event.at)}
        </time>
        <span className="min-w-0 flex-1 break-all text-sm text-text">
          {summarizeEvent(event)}
        </span>
        <Button
          size="sm"
          variant="ghost"
          aria-expanded={open}
          aria-controls={detailId}
          onClick={() => setOpen((value) => !value)}
        >
          {open ? `收起事件 #${event.seq} 详情` : `查看事件 #${event.seq} 详情`}
        </Button>
      </div>
      {open ? (
        <div id={detailId} className="mt-2" data-testid={`event-detail-${event.seq}`}>
          <JsonView
            value={detail}
            copyable
            maxHeight={240}
            aria-label={`事件 #${event.seq} 详情 JSON`}
          />
        </div>
      ) : null}
    </li>
  );
}

/**
 * Events page: persisted history from `GET /api/v1/events` plus live core SSE
 * events (`streamManager.addEventListener`). New events are prepended
 * (newest-first list); `stream.gap` triggers a refetch and sequence holes are
 * backfilled with `GET /events?after_seq=<lastSeq>`. Type filtering is local
 * (the endpoint does not accept a type parameter); pause buffers live events
 * and stops fallback polling.
 */
export function EventsPage() {
  const queryClient = useQueryClient();
  const [typeFilter, setTypeFilter] = useState('all');
  const [paused, setPaused] = useState(false);
  const [liveEvents, setLiveEvents] = useState<Event[]>([]);
  const [pendingCount, setPendingCount] = useState(0);
  const [gapSnapshot, setGapSnapshot] = useState<{ data: EventList | undefined } | null>(
    null,
  );
  const pausedRef = useRef(false);
  const pendingRef = useRef<Event[]>([]);
  const lastSeqRef = useRef(0);
  const gapFillRef = useRef(false);
  const historyDataRef = useRef<EventList | undefined>(undefined);
  const historyQuery = useQuery(eventsHistoryQueryOptions(paused));
  const coreStatus = useCoreConnectionStatus();

  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  useEffect(() => {
    historyDataRef.current = historyQuery.data;
    const data = historyQuery.data;
    if (!data) return;
    lastSeqRef.current = Math.max(
      lastSeqRef.current,
      data.latest_seq,
      maxEventSeq(data.items),
    );
  }, [historyQuery.data]);

  useEffect(() => {
    let active = true;
    const unsubscribe = streamManager.addEventListener((sse) => {
      if (sse.event === 'stream.gap') {
        setGapSnapshot({ data: historyDataRef.current });
        void queryClient.invalidateQueries({ queryKey: eventsKeys.all });
        return;
      }
      if (sse.event === 'log') return;
      const event = parseEventSse(sse);
      if (!event) return;

      const previous = lastSeqRef.current;
      if (previous > 0 && event.seq > previous + 1 && !gapFillRef.current) {
        gapFillRef.current = true;
        void fetchEventsAfter(previous)
          .then((missing) => {
            if (!active) return;
            if (missing.length > 0) {
              setLiveEvents((prev) => mergeEvents(prev, missing));
            }
          })
          .catch(() => {
            // Keep the live stream alive; the next gap/refetch retries.
          })
          .finally(() => {
            gapFillRef.current = false;
          });
      }
      lastSeqRef.current = Math.max(previous, event.seq);

      if (pausedRef.current) {
        pendingRef.current = mergeEvents(pendingRef.current, [event]);
        setPendingCount(pendingRef.current.length);
        return;
      }
      setLiveEvents((prev) => mergeEvents(prev, [event]));
    });
    return () => {
      active = false;
      unsubscribe();
    };
  }, [queryClient]);

  function handleTogglePause(): void {
    if (paused) {
      const pending = pendingRef.current;
      pendingRef.current = [];
      setPendingCount(0);
      pausedRef.current = false;
      setPaused(false);
      if (pending.length > 0) {
        setLiveEvents((prev) => mergeEvents(prev, pending));
      }
    } else {
      pausedRef.current = true;
      setPaused(true);
    }
  }

  const events = useMemo(
    () => mergeHistoryWithLive(historyQuery.data?.items ?? [], liveEvents),
    [historyQuery.data, liveEvents],
  );

  const showGapNotice = gapSnapshot !== null && historyQuery.data === gapSnapshot.data;

  const typeOptions = useMemo(() => {
    const types = new Set<string>(KNOWN_EVENT_TYPES);
    for (const event of events) types.add(event.type);
    return [
      { value: 'all', label: '全部类型' },
      ...[...types].sort().map((type) => ({ value: type, label: type })),
    ];
  }, [events]);

  const visibleEvents = useMemo(
    () => (typeFilter === 'all' ? events : events.filter((event) => event.type === typeFilter)),
    [events, typeFilter],
  );

  return (
    <div className="space-y-4">
      <PageHeader
        title="事件"
        description="持久事件历史（GET /events）与 core SSE 实时事件（events,operations 通道）。点击详情可展开 JSON。"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <ConnectionStatusBadge status={coreStatus} />
          </div>
        }
      />

      <Toolbar label="事件工具栏">
        <Select
          aria-label="事件类型筛选"
          value={typeFilter}
          onChange={(event) => setTypeFilter(event.target.value)}
          options={typeOptions}
          selectSize="sm"
          className="w-56"
        />
        <Button
          variant={paused ? 'primary' : 'outline'}
          size="sm"
          aria-pressed={paused}
          onClick={handleTogglePause}
        >
          {paused ? '继续' : '暂停'}
        </Button>
        {paused ? (
          <span className="text-xs text-warning" data-testid="events-pending">
            {pendingCount} 条待显示
          </span>
        ) : null}
        <ToolbarSpacer />
        <span className="text-xs text-text-muted" data-testid="events-count">
          显示 {visibleEvents.length} / 共 {events.length} 条（上限 {EVENT_BUFFER_LIMIT}）
        </span>
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void historyQuery.refetch()}
          loading={historyQuery.isFetching}
          loadingText="刷新中…"
        >
          刷新
        </Button>
      </Toolbar>

      {showGapNotice ? (
        <div
          role="status"
          className="rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-sm text-warning"
        >
          实时事件窗口已过期（stream.gap），正在重新拉取历史事件…
        </div>
      ) : null}

      {historyQuery.isError ? (
        <ProblemAlert
          error={historyQuery.error}
          onRetry={() => void historyQuery.refetch()}
        />
      ) : null}

      {historyQuery.isPending && events.length === 0 ? (
        <LoadingState label="加载事件…" />
      ) : visibleEvents.length === 0 ? (
        <EmptyState
          title={events.length === 0 ? '暂无事件' : '没有符合筛选的事件'}
          description={
            events.length === 0
              ? '后端还没有持久化事件，新的实时事件会出现在这里。'
              : `当前类型筛选：${typeFilter}`
          }
        />
      ) : (
        <ul aria-label="事件列表" className="space-y-2">
          {visibleEvents.map((event) => (
            <EventRow key={event.seq} event={event} />
          ))}
        </ul>
      )}
    </div>
  );
}
