import { useCallback } from 'react';
import { formatTimestamp } from '../../../shared/format/format';
import type { NodeRow } from '../model';
import {
  countryFlag,
  directLatency,
  effectiveLatency,
  formatCoordinates,
  normalizeQualityTier,
  purityLabel,
  type NodeSortState,
  type SortField,
} from '../model';
import {
  EnabledBadge,
  HealthBadge,
  LatencyText,
  NetworkTypeBadge,
  PathTypeBadge,
  QualityTierBadge,
} from './StatusBadges';

interface NodesTableProps {
  nodes: NodeRow[];
  selectedKeys: ReadonlySet<string>;
  sort: NodeSortState;
  /** Settings probe ladder used only for the abnormal-disable tier label. */
  probeLadderS: readonly number[];
  busyToggleKey: string | null;
  busyProbeKey: string | null;
  onSort: (field: SortField) => void;
  onToggleRow: (key: string) => void;
  onTogglePage: (keys: string[], selected: boolean) => void;
  onToggleDisabled: (node: NodeRow) => void;
  onProbe: (node: NodeRow) => void;
  onDetail: (node: NodeRow) => void;
}

const SORTABLE: { field: SortField; label: string; className?: string }[] = [
  { field: 'name', label: '名称', className: 'min-w-[160px]' },
  { field: 'protocol', label: '协议' },
  { field: 'country', label: '国家 / 城市', className: 'min-w-[110px]' },
  { field: 'health', label: '健康' },
  { field: 'latency', label: '生效延迟' },
  { field: 'purity', label: '纯度', className: 'min-w-[100px]' },
  { field: 'tier', label: '质量层级', className: 'min-w-[120px]' },
  { field: 'last_seen', label: '最后发现', className: 'min-w-[130px]' },
];

const SMALL_BUTTON =
  'whitespace-nowrap rounded-sm border border-border px-2 py-1 text-xs font-medium hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-50';

function SortableHeader({
  field,
  label,
  sort,
  onSort,
  className,
}: {
  field: SortField;
  label: string;
  sort: NodeSortState;
  onSort: (field: SortField) => void;
  className?: string;
}) {
  const active = sort.field === field;
  return (
    <th
      scope="col"
      aria-sort={active ? (sort.dir === 'asc' ? 'ascending' : 'descending') : 'none'}
      className={`px-2 py-2 font-medium ${className ?? ''}`}
    >
      <button
        type="button"
        onClick={() => onSort(field)}
        className="inline-flex items-center gap-1 whitespace-nowrap hover:text-text"
        aria-label={`按${label}排序`}
      >
        {label}
        <span aria-hidden="true" className="text-[10px]">
          {active ? (sort.dir === 'asc' ? '▲' : '▼') : '↕'}
        </span>
      </button>
    </th>
  );
}

function LocationCell({ node }: { node: NodeRow }) {
  const country = node.profile?.country?.trim() || node.country;
  const city = node.profile?.city?.trim() ?? '';
  if (!country && !city) {
    return <span className="text-xs text-text-muted">—</span>;
  }
  const flag = countryFlag(country);
  return (
    <div className="min-w-0">
      <div className="flex items-center gap-1 whitespace-nowrap">
        {flag ? <span aria-hidden="true">{flag}</span> : null}
        <span>{country || '—'}</span>
      </div>
      {city ? (
        <div className="truncate text-xs text-text-muted" title={city}>
          {city}
        </div>
      ) : null}
    </div>
  );
}

/**
 * Default latency display: the effective path latency from /node-status plus
 * its path type, with the direct health baseline kept visible as a separate
 * secondary line. An effective path with no fresh sample reads 未测 — the
 * direct baseline is never substituted for it. Payloads without an access
 * summary keep the legacy direct-only rendering.
 */
function LatencyCell({ node }: { node: NodeRow }) {
  const access = node.access;
  if (!access) {
    return <LatencyText latencyMs={node.health.latency_ms} />;
  }
  const effective = effectiveLatency(node);
  const direct = directLatency(node);
  return (
    <div className="space-y-1">
      <div className="flex items-center gap-1 whitespace-nowrap">
        <span
          data-testid="node-effective-latency"
          className="font-mono text-xs"
        >
          {effective == null ? '未测' : `${effective} ms`}
        </span>
        <PathTypeBadge pathType={access.path_type} />
      </div>
      <div
        data-testid="node-direct-baseline"
        className="whitespace-nowrap text-[11px] text-text-muted"
      >
        直连基线 {direct == null ? '未测' : `${direct} ms`}
      </div>
    </div>
  );
}

export function NodesTable({
  nodes,
  selectedKeys,
  sort,
  probeLadderS,
  busyToggleKey,
  busyProbeKey,
  onSort,
  onToggleRow,
  onTogglePage,
  onToggleDisabled,
  onProbe,
  onDetail,
}: NodesTableProps) {
  const pageSelected = nodes.filter((node) => selectedKeys.has(node.key)).length;
  const allSelected = nodes.length > 0 && pageSelected === nodes.length;
  const someSelected = pageSelected > 0 && !allSelected;
  const setHeaderCheckbox = useCallback(
    (element: HTMLInputElement | null) => {
      if (element) element.indeterminate = someSelected;
    },
    [someSelected],
  );

  return (
    <div className="overflow-x-auto rounded-md border border-border bg-surface">
      <table
        aria-label="节点列表"
        className="w-full min-w-[1420px] border-collapse text-left text-sm"
      >
        <thead className="bg-surface-muted text-xs uppercase tracking-wide text-text-muted">
          <tr className="border-b border-border">
            <th scope="col" className="w-10 px-2 py-2">
              <input
                ref={setHeaderCheckbox}
                type="checkbox"
                checked={allSelected}
                disabled={nodes.length === 0}
                onChange={(event) =>
                  onTogglePage(
                    nodes.map((node) => node.key),
                    event.target.checked,
                  )
                }
                aria-label="选择当前页全部节点"
                className="size-4 accent-primary"
              />
            </th>
            {SORTABLE.slice(0, 2).map((column) => (
              <SortableHeader
                key={column.field}
                field={column.field}
                label={column.label}
                sort={sort}
                onSort={onSort}
                className={column.className}
              />
            ))}
            <th scope="col" className="px-2 py-2 font-medium">
              出口 IP
            </th>
            {SORTABLE.slice(2, 3).map((column) => (
              <SortableHeader
                key={column.field}
                field={column.field}
                label={column.label}
                sort={sort}
                onSort={onSort}
                className={column.className}
              />
            ))}
            <th scope="col" className="px-2 py-2 font-medium">
              经纬度
            </th>
            <th scope="col" className="px-2 py-2 font-medium">
              网络类型
            </th>
            {SORTABLE.slice(3).map((column) => (
              <SortableHeader
                key={column.field}
                field={column.field}
                label={column.label}
                sort={sort}
                onSort={onSort}
                className={column.className}
              />
            ))}
            <th scope="col" className="px-2 py-2 font-medium">
              来源
            </th>
            <th scope="col" className="px-2 py-2 font-medium">
              启停 / 标签
            </th>
            <th scope="col" className="px-2 py-2 font-medium">
              操作
            </th>
          </tr>
        </thead>
        <tbody>
          {nodes.map((node) => {
            const isSelected = selectedKeys.has(node.key);
            const toggleBusy = busyToggleKey === node.key;
            const probeBusy = busyProbeKey === node.key;
            const coordinates = formatCoordinates(
              node.profile?.latitude,
              node.profile?.longitude,
            );
            return (
              <tr
                key={node.key}
                data-node-key={node.key}
                className={`border-b border-border last:border-b-0 hover:bg-surface-muted ${
                  node.disabled ? 'bg-surface-muted/40' : ''
                }`}
              >
                <td className="px-2 py-2 align-top">
                  <input
                    type="checkbox"
                    checked={isSelected}
                    onChange={() => onToggleRow(node.key)}
                    aria-label={`选择节点 ${node.name}`}
                    className="size-4 accent-primary"
                  />
                </td>
                <td className="max-w-[180px] px-2 py-2 align-top">
                  <div className="truncate font-medium" title={node.name}>
                    {node.name}
                  </div>
                  <div
                    className="truncate font-mono text-xs text-text-muted"
                    title={node.key}
                  >
                    {node.key}
                  </div>
                  <div
                    className="truncate font-mono text-[11px] text-text-muted"
                    title={`${node.server}:${node.port}`}
                  >
                    {node.server}:{node.port}
                  </div>
                </td>
                <td className="px-2 py-2 align-top">
                  <div className="whitespace-nowrap">{node.protocol}</div>
                  <div className="whitespace-nowrap text-xs text-text-muted">
                    {[node.transport.type, node.security.type]
                      .filter(Boolean)
                      .join('/') || '—'}
                  </div>
                </td>
                <td className="px-2 py-2 align-top">
                  {node.profile ? (
                    <span className="whitespace-nowrap font-mono text-xs">
                      {node.profile.exit_ip}
                    </span>
                  ) : (
                    <span className="whitespace-nowrap text-xs text-text-muted">
                      未获取画像
                    </span>
                  )}
                </td>
                <td className="px-2 py-2 align-top">
                  <LocationCell node={node} />
                </td>
                <td className="px-2 py-2 align-top">
                  <span
                    className={`whitespace-nowrap font-mono text-xs ${
                      coordinates === '—' ? 'text-text-muted' : ''
                    }`}
                    title={
                      coordinates === '—'
                        ? '暂无经纬度'
                        : `纬度 ${node.profile?.latitude}, 经度 ${node.profile?.longitude}`
                    }
                  >
                    {coordinates}
                  </span>
                </td>
                <td className="px-2 py-2 align-top">
                  <NetworkTypeBadge networkType={node.profile?.network_type} />
                </td>
                <td className="px-2 py-2 align-top">
                  <div title={node.health.last_error || undefined}>
                    <HealthBadge health={node.health} probeLadderS={probeLadderS} />
                  </div>
                </td>
                <td className="px-2 py-2 align-top">
                  <LatencyCell node={node} />
                </td>
                <td className="px-2 py-2 align-top">
                  {node.profile ? (
                    <span className="whitespace-nowrap text-xs">
                      {node.profile.purity.score} 分 ·{' '}
                      {purityLabel(node.profile.purity.label)}
                    </span>
                  ) : (
                    <span className="text-xs text-text-muted">—</span>
                  )}
                </td>
                <td className="px-2 py-2 align-top">
                  <QualityTierBadge
                    tier={node.quality_tier}
                    reason={node.quality_reason}
                    score={node.quality_score}
                    nextProbeAt={node.next_probe_at}
                  />
                  {node.quality_tier != null ? (
                    <div className="mt-1 whitespace-nowrap text-[11px] text-text-muted">
                      {typeof node.quality_score === 'number'
                        ? `质量分 ${node.quality_score.toFixed(1)}`
                        : '质量分 —'}
                      {' · '}
                      {formatTimestamp(node.quality_updated_at)}
                    </div>
                  ) : null}
                  {node.quality_reason ? (
                    <div
                      className="mt-0.5 max-w-[12rem] truncate text-[11px] text-text-muted"
                      title={node.quality_reason}
                    >
                      {node.quality_reason}
                    </div>
                  ) : null}
                  {normalizeQualityTier(node.quality_tier) === 3 ? (
                    <div className="mt-0.5 text-[11px] text-warning">仅做恢复探测</div>
                  ) : null}
                </td>
                <td className="whitespace-nowrap px-2 py-2 align-top text-[11px] text-text-muted">
                  {formatTimestamp(node.last_seen_at)}
                </td>
                <td className="px-2 py-2 align-top">
                  {node.sources.length > 0 ? (
                    <div className="flex flex-wrap gap-1">
                      {node.sources.map((source) => (
                        <span
                          key={source.source_id}
                          className={`inline-flex rounded-sm border border-border bg-surface-muted px-1.5 py-0.5 text-xs ${
                            source.present ? '' : 'text-warning'
                          }`}
                          title={source.present ? '来源仍包含该节点' : '来源已不再包含该节点'}
                        >
                          #{source.source_id}
                          {source.present ? '' : '（缺失）'}
                        </span>
                      ))}
                    </div>
                  ) : (
                    <span className="text-xs text-text-muted">—</span>
                  )}
                </td>
                <td className="px-2 py-2 align-top">
                  <EnabledBadge disabled={node.disabled} />
                  <div className="mt-1 flex flex-wrap gap-1">
                    {node.tags.length > 0 ? (
                      node.tags.map((tag) => (
                        <span
                          key={tag}
                          className="inline-flex rounded-sm border border-border bg-surface-muted px-1.5 py-0.5 text-xs text-text-muted"
                        >
                          {tag}
                        </span>
                      ))
                    ) : (
                      <span className="text-xs text-text-muted">无标签</span>
                    )}
                  </div>
                </td>
                <td className="px-2 py-2 align-top">
                  <div className="flex flex-wrap gap-1">
                    <button
                      type="button"
                      onClick={() => onToggleDisabled(node)}
                      disabled={toggleBusy}
                      aria-label={`${node.disabled ? '启用' : '停用'} ${node.name}`}
                      className={SMALL_BUTTON}
                    >
                      {toggleBusy ? '处理中…' : node.disabled ? '启用' : '停用'}
                    </button>
                    <button
                      type="button"
                      onClick={() => onProbe(node)}
                      disabled={node.disabled || probeBusy}
                      aria-label={`测速 ${node.name}`}
                      title={node.disabled ? '停用节点不参与测速' : '发起单节点测速'}
                      className={SMALL_BUTTON}
                    >
                      {probeBusy ? '提交中…' : '测速'}
                    </button>
                    <button
                      type="button"
                      onClick={() => onDetail(node)}
                      aria-label={`查看 ${node.name} 详情`}
                      className={SMALL_BUTTON}
                    >
                      详情
                    </button>
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
