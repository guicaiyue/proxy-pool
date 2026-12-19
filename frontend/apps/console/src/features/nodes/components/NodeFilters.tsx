import type { HealthState } from '../api';
import {
  HEALTH_FILTER_ORDER,
  hasActiveFilters,
  healthLabel,
  type NodeFilterOptions,
  type NodeFilterState,
} from '../model';

interface NodeFiltersProps {
  filters: NodeFilterState;
  options: NodeFilterOptions;
  onChange: (patch: Partial<NodeFilterState>) => void;
  onReset: () => void;
}

const FIELD_CLASS =
  'rounded-sm border border-border bg-surface px-2 py-1.5 text-sm text-text outline-none focus:border-primary focus:ring-1 focus:ring-primary';

export function NodeFilters({ filters, options, onChange, onReset }: NodeFiltersProps) {
  return (
    <div
      role="group"
      aria-label="节点筛选"
      className="rounded-md border border-border bg-surface p-3"
    >
      <div className="mb-2 flex items-center justify-between gap-2">
        <span className="text-sm font-medium">筛选</span>
        <button
          type="button"
          onClick={onReset}
          disabled={!hasActiveFilters(filters)}
          className="rounded-sm border border-border px-2 py-1 text-xs text-text-muted hover:bg-surface-muted disabled:cursor-not-allowed disabled:opacity-50"
        >
          清除筛选
        </button>
      </div>
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-4 xl:grid-cols-8">
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>搜索</span>
          <input
            type="search"
            value={filters.q}
            onChange={(event) => onChange({ q: event.target.value })}
            placeholder="名称 / key / server"
            className={FIELD_CLASS}
          />
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>国家</span>
          <select
            value={filters.country}
            onChange={(event) => onChange({ country: event.target.value })}
            className={FIELD_CLASS}
          >
            <option value="">全部国家</option>
            {options.countries.map((country) => (
              <option key={country} value={country}>
                {country}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>协议</span>
          <select
            value={filters.protocol}
            onChange={(event) => onChange({ protocol: event.target.value })}
            className={FIELD_CLASS}
          >
            <option value="">全部协议</option>
            {options.protocols.map((protocol) => (
              <option key={protocol} value={protocol}>
                {protocol}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>来源</span>
          <select
            value={filters.sourceId}
            onChange={(event) => onChange({ sourceId: event.target.value })}
            className={FIELD_CLASS}
          >
            <option value="">全部来源</option>
            {options.sourceIds.map((sourceId) => (
              <option key={sourceId} value={String(sourceId)}>
                来源 #{sourceId}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>健康</span>
          <select
            value={filters.health}
            onChange={(event) =>
              onChange({ health: event.target.value as '' | HealthState })
            }
            className={FIELD_CLASS}
          >
            <option value="">全部状态</option>
            {HEALTH_FILTER_ORDER.map((state) => (
              <option key={state} value={state}>
                {healthLabel(state)}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>质量层级</span>
          <select
            aria-label="质量层级"
            value={filters.tier}
            onChange={(event) =>
              onChange({
                tier: event.target.value as '' | '1' | '2' | '3' | 'unknown',
              })
            }
            className={FIELD_CLASS}
          >
            <option value="">全部层级</option>
            <option value="1">T1 高价值</option>
            <option value="2">T2 普通</option>
            <option value="3">T3 不可用</option>
            <option value="unknown">未评估</option>
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>启停</span>
          <select
            value={filters.disabled}
            onChange={(event) =>
              onChange({
                disabled: event.target.value as 'all' | 'true' | 'false',
              })
            }
            className={FIELD_CLASS}
          >
            <option value="all">全部</option>
            <option value="false">已启用</option>
            <option value="true">已停用</option>
          </select>
        </label>
        <label className="flex flex-col gap-1 text-xs text-text-muted">
          <span>标签</span>
          <select
            value={filters.tag}
            onChange={(event) => onChange({ tag: event.target.value })}
            className={FIELD_CLASS}
          >
            <option value="">全部标签</option>
            {options.tags.map((tag) => (
              <option key={tag} value={tag}>
                {tag}
              </option>
            ))}
          </select>
        </label>
      </div>
    </div>
  );
}
