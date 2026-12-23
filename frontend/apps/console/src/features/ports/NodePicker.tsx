import {
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
} from 'react';
import { Tooltip } from '@proxy-pool/ui';
import { Badge } from './ui';
import { NodeInfoFields } from './nodeInfo';
import {
  latencyTone,
  nodeCountry,
  nodeLatency,
  nodeQualityLabel,
  qualityTone,
} from './nodeLabels';
import type { NodeBase, NodeDetail } from './api';

const TRIGGER_CLASS =
  'flex w-full items-center justify-between gap-2 rounded-md border border-border bg-surface px-3 py-1.5 text-left text-sm text-text outline-none focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';
const SEARCH_CLASS =
  'w-full rounded-md border border-border bg-surface px-2 py-1 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20';

interface NodePickerProps {
  nodes: NodeBase[];
  details: Map<string, NodeDetail>;
  value: string;
  onChange: (key: string) => void;
  nodesLoading?: boolean;
  detailsLoading?: boolean;
  detailsError?: string | null;
}

function compareNodes(
  a: NodeBase,
  b: NodeBase,
  details: Map<string, NodeDetail>,
): number {
  if (a.disabled !== b.disabled) return a.disabled ? 1 : -1;
  const aLatency = nodeLatency(details.get(a.key));
  const bLatency = nodeLatency(details.get(b.key));
  const aRank = aLatency == null ? Number.POSITIVE_INFINITY : aLatency;
  const bRank = bLatency == null ? Number.POSITIVE_INFINITY : bLatency;
  if (aRank !== bRank) return aRank - bRank;
  return (a.name || a.key).localeCompare(b.name || b.key);
}

/**
 * Searchable node picker for specify-account targets. Every option carries the
 * node's current latency and quality so a fast/healthy node is recognizable
 * without opening the node page; hovering an option opens the full detail card
 * (exit IP/country/network/ASN, health, quality reason, purity).
 */
export function NodePicker({
  nodes,
  details,
  value,
  onChange,
  nodesLoading = false,
  detailsLoading = false,
  detailsError = null,
}: NodePickerProps) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const rootRef = useRef<HTMLDivElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const listId = useId();

  const selectedNode = nodes.find((node) => node.key === value);
  const selectedDetail = value ? details.get(value) : undefined;

  const options = useMemo(() => {
    const needle = query.trim().toLowerCase();
    const filtered = nodes.filter((node) => {
      if (!needle) return true;
      const detail = details.get(node.key);
      const haystack = [
        node.name,
        node.key,
        node.country,
        detail?.profile?.country ?? '',
        detail?.profile?.city ?? '',
        detail?.profile?.org ?? '',
      ];
      return haystack.some((part) => part.toLowerCase().includes(needle));
    });
    return [...filtered].sort((a, b) => compareNodes(a, b, details));
  }, [nodes, details, query]);

  useEffect(() => {
    if (!open) return;
    searchRef.current?.focus();
  }, [open]);

  useEffect(() => {
    if (!open) return;
    function handleDocumentMouseDown(event: MouseEvent): void {
      if (
        rootRef.current &&
        !rootRef.current.contains(event.target as Node | null)
      ) {
        setOpen(false);
      }
    }
    document.addEventListener('mousedown', handleDocumentMouseDown);
    return () =>
      document.removeEventListener('mousedown', handleDocumentMouseDown);
  }, [open]);

  useEffect(() => {
    if (!open || options.length === 0) return;
    const node = document.getElementById(`${listId}-opt-${activeIndex}`);
    node?.scrollIntoView?.({ block: 'nearest' });
  }, [activeIndex, listId, open, options.length]);

  function choose(key: string): void {
    onChange(key);
    setOpen(false);
    setQuery('');
  }

  function handleSearchKeyDown(
    event: KeyboardEvent<HTMLInputElement>,
  ): void {
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      setActiveIndex((index) =>
        options.length === 0 ? 0 : (index + 1) % options.length,
      );
      return;
    }
    if (event.key === 'ArrowUp') {
      event.preventDefault();
      setActiveIndex((index) =>
        options.length === 0
          ? 0
          : (index - 1 + options.length) % options.length,
      );
      return;
    }
    if (event.key === 'Enter') {
      event.preventDefault();
      const option = options[activeIndex];
      if (option) choose(option.key);
      return;
    }
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false);
    }
  }

  const selectedLabel = selectedNode
    ? `${selectedNode.name || selectedNode.key}（${value}）`
    : value
      ? `当前：${value}`
      : nodesLoading
        ? '节点加载中…'
        : '请选择节点';
  const selectedCountry = nodeCountry(selectedNode, selectedDetail);

  return (
    <div ref={rootRef} className="min-w-0">
      <button
        type="button"
        role="combobox"
        aria-label="目标节点"
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-controls={listId}
        className={TRIGGER_CLASS}
        onClick={() => {
          if (!open) setQuery('');
          setActiveIndex(0);
          setOpen((current) => !current);
        }}
        disabled={nodesLoading}
      >
        <span className="min-w-0 flex-1 truncate">{selectedLabel}</span>
        <span className="flex shrink-0 items-center gap-1">
          {selectedCountry ? (
            <Badge tone="neutral">{selectedCountry}</Badge>
          ) : null}
          {selectedDetail ? (
            <>
              <Badge tone={latencyTone(nodeLatency(selectedDetail))}>
                {nodeLatency(selectedDetail) == null
                  ? '未测速'
                  : `${nodeLatency(selectedDetail)} ms`}
              </Badge>
              <Badge tone={qualityTone(selectedDetail.quality_tier)}>
                {nodeQualityLabel(selectedDetail)}
              </Badge>
            </>
          ) : null}
          <span aria-hidden="true" className="text-text-muted">
            ▾
          </span>
        </span>
      </button>

      {open ? (
        <div className="mt-1 rounded-md border border-border bg-surface shadow-md">
          <div className="border-b border-border p-2">
            <input
              ref={searchRef}
              type="search"
              aria-label="搜索节点"
              placeholder="搜索名称 / KEY / 国家 / ASN"
              value={query}
              onChange={(event) => {
                setQuery(event.target.value);
                setActiveIndex(0);
              }}
              onKeyDown={handleSearchKeyDown}
              className={SEARCH_CLASS}
            />
            {detailsLoading ? (
              <p className="mt-1 text-xs text-text-muted">
                延迟与质量加载中…
              </p>
            ) : null}
            {detailsError ? (
              <p className="mt-1 text-xs text-warning">
                延迟与质量加载失败：{detailsError}
              </p>
            ) : null}
          </div>
          <ul
            id={listId}
            role="listbox"
            aria-label="目标节点选项"
            className="max-h-72 overflow-y-auto py-1"
          >
            {options.length === 0 ? (
              <li className="px-3 py-2 text-xs text-text-muted">
                没有匹配的节点
              </li>
            ) : (
              options.map((node, index) => {
                const detail = details.get(node.key);
                const latency = nodeLatency(detail);
                const country = nodeCountry(node, detail);
                const selected = node.key === value;
                const active = index === activeIndex;
                return (
                  <li
                    key={node.key}
                    id={`${listId}-opt-${index}`}
                    role="option"
                    aria-selected={selected}
                    className={`cursor-pointer px-1 ${active ? 'bg-hover' : ''}`}
                    onMouseEnter={() => setActiveIndex(index)}
                    onMouseDown={(event) => {
                      event.preventDefault();
                      choose(node.key);
                    }}
                  >
                    <Tooltip
                      side="top"
                      delayMs={120}
                      className="w-full"
                      content={
                        <NodeTooltipContent
                          node={node}
                          detail={detail}
                          loading={detailsLoading}
                          error={detailsError}
                        />
                      }
                    >
                      <div className="flex w-full min-w-0 items-center justify-between gap-2 px-2 py-1.5">
                        <div className="min-w-0 flex-1">
                          <div className="flex min-w-0 items-center gap-1">
                            <Badge tone="neutral" className="shrink-0">
                              {country || '地区未知'}
                            </Badge>
                            <span
                              className={`min-w-0 truncate text-xs ${selected ? 'font-medium text-primary' : ''}`}
                            >
                              {node.name || node.key}
                            </span>
                            {node.disabled ? (
                              <Badge tone="warning" className="shrink-0">
                                停用
                              </Badge>
                            ) : null}
                          </div>
                          <div className="truncate font-mono text-[10px] text-text-muted">
                            {node.key}
                          </div>
                        </div>
                        <span className="flex shrink-0 items-center gap-1">
                          <Badge tone={latencyTone(latency)}>
                            {latency == null ? '未测速' : `${latency} ms`}
                          </Badge>
                          <Badge tone={qualityTone(detail?.quality_tier)}>
                            {nodeQualityLabel(detail)}
                          </Badge>
                        </span>
                      </div>
                    </Tooltip>
                  </li>
                );
              })
            )}
          </ul>
        </div>
      ) : null}
    </div>
  );
}

function NodeTooltipContent({
  node,
  detail,
  loading,
  error,
}: {
  node: NodeBase;
  detail?: NodeDetail;
  loading: boolean;
  error: string | null;
}) {
  return (
    <div className="space-y-1">
      <p className="text-xs">
        <span className="font-medium text-text">{node.name || node.key}</span>
        <span className="ml-1 font-mono text-text-muted">{node.key}</span>
      </p>
      {detail ? (
        <NodeInfoFields node={detail} />
      ) : (
        <p className="text-xs text-text-muted">
          {loading
            ? '节点详情加载中…'
            : error
              ? '节点详情不可用'
              : '暂无节点详情'}
        </p>
      )}
    </div>
  );
}
