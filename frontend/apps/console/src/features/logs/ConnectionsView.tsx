import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Badge,
  Button,
  DataTable,
  LoadingState,
  Toolbar,
  ToolbarSpacer,
  type DataTableColumn,
} from '@proxy-pool/ui';
import {
  formatBytes,
  formatDurationMs,
  formatRelativeTime,
} from '../../shared/format/format';
import {
  closeConnection,
  apiErrorMessage,
  connectionKeys,
  connectionSnapshotQueryOptions,
  connectionsQueryOptions,
  type ConnectionWithRates,
} from './connections';
import { ProblemAlert } from './ui';

function flagEmoji(country: string): string {
  const code = country.trim().toUpperCase();
  if (!/^[A-Z]{2}$/.test(code)) return '';
  return String.fromCodePoint(
    ...[...code].map((char) => 0x1f1e6 + char.charCodeAt(0) - 0x41),
  );
}

const ENTRY_MODE_LABELS: Record<string, string> = {
  random: '随机',
  sticky: '粘性',
  specify: '指定',
  chain: '链路',
};

/**
 * Connections view: one row per accepted entry connection (active first, then
 * the bounded closed history). Rates are derived from consecutive list
 * samples because the backend only exposes byte counters.
 */
export function ConnectionsView() {
  const queryClient = useQueryClient();
  const query = useQuery(connectionsQueryOptions);
  const snapshotQuery = useQuery(connectionSnapshotQueryOptions);

  const closeMutation = useMutation({
    mutationFn: closeConnection,
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: connectionKeys.list }),
  });

  const rows: ConnectionWithRates[] = query.data?.items ?? [];

  const snapshot = snapshotQuery.data;
  const entriesById = new Map(
    (snapshot?.entries ?? []).map((entry) => [entry.id, entry]),
  );
  const nodesByKey = new Map(
    (snapshot?.nodes ?? []).map((node) => [node.key, node]),
  );
  const chainsById = new Map(
    (snapshot?.chains ?? []).map((chain) => [chain.id, chain]),
  );

  const activeCount =
    query.data?.active ?? rows.filter((row) => row.state === 'active').length;

  const columns: DataTableColumn<ConnectionWithRates>[] = [
    {
      key: 'close',
      header: '',
      width: '2.5rem',
      cell: (row) =>
        row.state === 'active' ? (
          <Button
            variant="ghost"
            size="sm"
            aria-label={`关闭连接 ${row.id}`}
            title="关闭这条连接"
            disabled={
              closeMutation.isPending && closeMutation.variables === row.id
            }
            onClick={() => closeMutation.mutate(row.id)}
          >
            ×
          </Button>
        ) : (
          <span className="text-xs text-text-muted">—</span>
        ),
    },
    {
      key: 'host',
      header: '主机',
      cell: (row) => (
        <div className="min-w-0 space-y-0.5">
          <div className="truncate font-mono text-xs" title={`${row.host}:${row.port}`}>
            {row.host}:{row.port}
          </div>
          {row.username ? (
            <div className="truncate text-xs text-text-muted">
              账号 {row.username}
            </div>
          ) : null}
          {row.error ? (
            <div
              className="truncate text-xs text-danger"
              title={row.error}
            >
              {row.error}
            </div>
          ) : null}
        </div>
      ),
    },
    {
      key: 'type',
      header: '类型',
      cell: (row) => (
        <span className="whitespace-nowrap text-xs">
          {row.protocol.toUpperCase()} | {row.network}
        </span>
      ),
    },
    {
      key: 'entry',
      header: '条目',
      cell: (row) => {
        const entry = entriesById.get(row.entry_id);
        return (
          <div className="space-y-0.5">
            <div className="text-xs">{entry?.name ?? `条目 #${row.entry_id}`}</div>
            <div className="font-mono text-xs text-text-muted">
              {row.listen_addr || `#${row.entry_id}`}
              {entry ? ` · ${ENTRY_MODE_LABELS[entry.mode] ?? entry.mode}` : ''}
            </div>
          </div>
        );
      },
    },
    {
      key: 'route',
      header: '代理链',
      cell: (row) => {
        const chain =
          row.route.chain_id != null
            ? chainsById.get(row.route.chain_id)
            : undefined;
        const node = row.route.node_key
          ? nodesByKey.get(row.route.node_key)
          : undefined;
        const country = (row.route.country || node?.country || '').toUpperCase();
        return (
          <div className="min-w-0 space-y-0.5">
            {chain ? (
              <div className="truncate text-xs text-text-muted">
                链 {chain.name}（#{chain.id}，{chain.hops.length} 跳）
              </div>
            ) : null}
            <div className="flex min-w-0 flex-wrap items-center gap-1 text-xs">
              {country ? (
                <span aria-hidden="true">{flagEmoji(country)}</span>
              ) : null}
              <span className="text-text-muted">{country || '—'}</span>
              <span className="truncate" title={row.route.node_key}>
                {node?.name ?? row.route.node_key ?? '—'}
              </span>
              {node?.protocol ? (
                <Badge tone="neutral">{node.protocol}</Badge>
              ) : null}
            </div>
          </div>
        );
      },
    },
    {
      key: 'downRate',
      header: '下载速度',
      align: 'right',
      cell: (row) => (
        <span className="whitespace-nowrap font-mono text-xs">
          {`${formatBytes(row.downRate)}/s`}
        </span>
      ),
    },
    {
      key: 'upRate',
      header: '上传速度',
      align: 'right',
      cell: (row) => (
        <span className="whitespace-nowrap font-mono text-xs">
          {`${formatBytes(row.upRate)}/s`}
        </span>
      ),
    },
    {
      key: 'down',
      header: '下载',
      align: 'right',
      cell: (row) => (
        <span className="whitespace-nowrap font-mono text-xs">
          {formatBytes(row.bytes_down)}
        </span>
      ),
    },
    {
      key: 'up',
      header: '上传',
      align: 'right',
      cell: (row) => (
        <span className="whitespace-nowrap font-mono text-xs">
          {formatBytes(row.bytes_up)}
        </span>
      ),
    },
    {
      key: 'age',
      header: '连接时间',
      align: 'right',
      cell: (row) => {
        const active = row.state === 'active';
        const elapsed = row.closed_at
          ? new Date(row.closed_at).getTime() -
            new Date(row.started_at).getTime()
          : null;
        return (
          <div className="space-y-0.5 text-xs">
            <div className="whitespace-nowrap text-text-muted">
              {formatRelativeTime(row.started_at)}
            </div>
            <Badge tone={active ? 'success' : 'neutral'}>
              {active ? '进行中' : '已关闭'}
            </Badge>
            {elapsed != null && elapsed > 0 ? (
              <div className="text-text-muted">持续 {formatDurationMs(elapsed)}</div>
            ) : null}
          </div>
        );
      },
    },
  ];

  const closeError = closeMutation.error
    ? apiErrorMessage(closeMutation.error)
    : null;

  return (
    <div className="space-y-3">
      <Toolbar label="连接工具栏">
        <span className="text-xs text-text-muted" data-testid="connections-count">
          进行中 {activeCount} 个 · 历史 {rows.length - activeCount} 条
        </span>
        <ToolbarSpacer />
        <Button
          variant="ghost"
          size="sm"
          onClick={() => void query.refetch()}
          loading={query.isFetching}
          loadingText="刷新中…"
        >
          刷新
        </Button>
      </Toolbar>

      {query.isError ? (
        <ProblemAlert
          error={query.error}
          onRetry={() => void query.refetch()}
        />
      ) : null}
      {closeError ? (
        <p role="alert" className="text-xs text-danger">
          关闭连接失败：{closeError}
        </p>
      ) : null}

      {query.isPending && rows.length === 0 ? (
        <LoadingState label="加载连接…" />
      ) : (
        <DataTable
          aria-label="连接"
          columns={columns}
          rows={rows}
          getRowKey={(row) => row.id}
          dense
          stickyHeader
          className="max-h-[60vh] rounded-md border border-border"
          empty={
            <span className="text-sm text-text-muted">
              暂无连接：客户端连上端口并发出请求后，这里会显示主机、出口和流量。
            </span>
          }
        />
      )}
    </div>
  );
}
