import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Button,
  CopyButton,
  LoadingState,
  LogViewer,
  PageHeader,
  Select,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
  Toolbar,
  ToolbarSpacer,
} from '@proxy-pool/ui';
import { useEffect, useMemo, useRef, useState } from 'react';
import { streamManager } from '../../shared/realtime';
import { fetchLogsAfter, logsHistoryQueryOptions, logsKeys } from './api';
import {
  exportLogLines,
  LOG_BUFFER_LIMIT,
  matchesLevel,
  maxLogSeq,
  mergeHistoryWithLive,
  mergeLogEntries,
  parseLogEvent,
  toLogLine,
  type LevelFilter,
  type LogEntry,
} from './model';
import { useLogsConnectionStatus } from './realtime';
import { ConnectionStatusBadge, ProblemAlert } from './ui';
import { ConnectionsView } from './ConnectionsView';

const LEVEL_OPTIONS = [
  { value: 'all', label: '全部级别' },
  { value: 'debug', label: 'debug' },
  { value: 'info', label: 'info' },
  { value: 'warn', label: 'warn' },
  { value: 'error', label: 'error' },
];

function LogsFeed({
  level,
  onLevelChange,
  paused,
  onPausedChange,
}: {
  level: LevelFilter;
  onLevelChange: (level: LevelFilter) => void;
  paused: boolean;
  onPausedChange: (updater: (paused: boolean) => boolean) => void;
}) {
  const queryClient = useQueryClient();
  const [liveEntries, setLiveEntries] = useState<LogEntry[]>([]);
  const [clearedThrough, setClearedThrough] = useState(0);
  const lastSeqRef = useRef(0);
  const gapFillRef = useRef(false);
  const historyQuery = useQuery(logsHistoryQueryOptions(level));

  useEffect(() => {
    const history = historyQuery.data;
    if (!history) return;
    lastSeqRef.current = Math.max(lastSeqRef.current, maxLogSeq(history));
  }, [historyQuery.data]);

  useEffect(() => {
    return streamManager.addGapListener(() => {
      void queryClient.invalidateQueries({ queryKey: logsKeys.history(level) });
    });
  }, [level, queryClient]);

  useEffect(() => {
    let active = true;
    const unsubscribe = streamManager.addLogListener((event) => {
      if (event.event === 'stream.gap') {
        void queryClient.invalidateQueries({ queryKey: logsKeys.history(level) });
        return;
      }
      if (event.event !== 'log') return;
      const entry = parseLogEvent(event.data);
      if (!entry) return;

      const previous = lastSeqRef.current;
      if (previous > 0 && entry.seq > previous + 1 && !gapFillRef.current) {
        // A reconnect/backlog hole: fetch the missing range from REST.
        gapFillRef.current = true;
        void fetchLogsAfter(previous, level)
          .then((missing) => {
            if (!active) return;
            if (missing.length > 0) {
              setLiveEntries((prev) => mergeLogEntries(prev, missing));
            }
          })
          .catch(() => {
            // Keep the live stream alive; the next refresh or stream.gap retries.
          })
          .finally(() => {
            gapFillRef.current = false;
          });
      }
      lastSeqRef.current = Math.max(previous, entry.seq);
      if (matchesLevel(level, entry.level)) {
        setLiveEntries((prev) => mergeLogEntries(prev, [entry]));
      }
    });
    return () => {
      active = false;
      unsubscribe();
    };
  }, [level, queryClient]);

  const entries = useMemo(() => {
    const merged = mergeHistoryWithLive(historyQuery.data ?? [], liveEntries);
    return clearedThrough > 0 ? merged.filter((entry) => entry.seq > clearedThrough) : merged;
  }, [historyQuery.data, liveEntries, clearedThrough]);

  const lines = useMemo(() => entries.map(toLogLine), [entries]);
  const exportText = useMemo(() => exportLogLines(entries), [entries]);

  function handleClear(): void {
    setClearedThrough(maxLogSeq(entries));
    setLiveEntries([]);
  }

  function handleRefresh(): void {
    setClearedThrough(0);
    void historyQuery.refetch();
  }

  function handleDownload(): void {
    if (!exportText) return;
    if (typeof URL === 'undefined' || typeof URL.createObjectURL !== 'function') return;
    const blob = new Blob([exportText], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = `proxy-pool-logs-${Date.now()}.log`;
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    if (typeof URL.revokeObjectURL === 'function') URL.revokeObjectURL(url);
  }

  return (
    <>
      <Toolbar label="日志工具栏">
        <Select
          aria-label="日志级别"
          value={level}
          onChange={(event) => onLevelChange(event.target.value as LevelFilter)}
          options={LEVEL_OPTIONS}
          selectSize="sm"
          className="w-32"
        />
        <Button
          variant={paused ? 'primary' : 'outline'}
          size="sm"
          aria-pressed={paused}
          onClick={() => onPausedChange((value) => !value)}
        >
          {paused ? '继续跟随' : '暂停跟随'}
        </Button>
        <Button
          variant="outline"
          size="sm"
          onClick={handleClear}
          disabled={entries.length === 0}
        >
          清空
        </Button>
        <CopyButton
          value={exportText}
          label="复制日志"
          showLabel
          disabled={entries.length === 0}
        />
        <Button
          variant="outline"
          size="sm"
          onClick={handleDownload}
          disabled={entries.length === 0}
        >
          下载
        </Button>
        <ToolbarSpacer />
        <span className="text-xs text-text-muted" data-testid="logs-count">
          显示 {entries.length} 条（上限 {LOG_BUFFER_LIMIT}）
        </span>
        <Button
          variant="ghost"
          size="sm"
          onClick={handleRefresh}
          loading={historyQuery.isFetching}
          loadingText="刷新中…"
        >
          刷新
        </Button>
      </Toolbar>

      {paused ? (
        <p role="status" className="text-xs text-warning">
          已暂停跟随：新日志仍会进入缓冲区，但不会自动滚动到最新。
        </p>
      ) : null}

      {historyQuery.isError ? (
        <ProblemAlert
          error={historyQuery.error}
          onRetry={() => void historyQuery.refetch()}
        />
      ) : null}

      {historyQuery.isPending && entries.length === 0 ? (
        <LoadingState label="加载日志…" />
      ) : (
        <LogViewer
          lines={lines}
          autoScroll={!paused}
          paused={paused}
          height="60vh"
          wrap
          className="min-h-64"
          ariaLabel="日志"
          emptyState="暂无日志"
        />
      )}
    </>
  );
}

/**
 * Logs page: persisted history from `GET /api/v1/logs` plus the dedicated
 * `channels=logs` SSE stream (`streamManager.startLogs`/`addLogListener`).
 * A bounded ring buffer keeps the newest entries; level filtering asks the
 * backend for history and filters live events locally; sequence holes are
 * backfilled with `GET /logs?after=<lastSeq>`; `stream.gap` forces a refetch.
 * Switching level remounts the feed (key=level) so the old buffer is dropped.
 */
export function LogsPage() {
  const [level, setLevel] = useState<LevelFilter>('all');
  const [paused, setPaused] = useState(false);
  const [view, setView] = useState<'connections' | 'raw'>('connections');
  const statuses = useLogsConnectionStatus();

  useEffect(() => {
    if (view !== 'raw') return;
    streamManager.startLogs();
    return () => {
      streamManager.stopLogs();
    };
  }, [view]);

  return (
    <div className="space-y-4">
      <PageHeader
        title="日志"
        description="连接视图按连接列出主机、条目、出口、实时速率与流量，可逐条关闭；原始日志保留 channels=logs 的历史与实时流（最多 2000 行）。"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {view === 'raw' ? (
              <ConnectionStatusBadge label="日志流" status={statuses.logs} />
            ) : null}
            <ConnectionStatusBadge label="实时" status={statuses.core} />
          </div>
        }
      />
      <Tabs value={view} onValueChange={(next) => setView(next as 'connections' | 'raw')}>
        <TabsList aria-label="日志视图">
          <TabsTrigger value="connections">连接</TabsTrigger>
          <TabsTrigger value="raw">原始日志</TabsTrigger>
        </TabsList>
        <TabsContent value="connections" className="mt-3">
          <ConnectionsView />
        </TabsContent>
        <TabsContent value="raw" className="mt-3">
          <LogsFeed
            key={level}
            level={level}
            onLevelChange={setLevel}
            paused={paused}
            onPausedChange={setPaused}
          />
        </TabsContent>
      </Tabs>
    </div>
  );
}
