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
import { PathTypeBadge } from './PathTypeBadge';
import {
  TIER_LABELS,
  latencyTone,
  nodeCountry,
  nodeLatency,
  nodeQualityLabel,
  qualityTone,
} from './nodeLabels';
import type { EntryCandidate, NodeDetail } from './api';

const TRIGGER_CLASS =
  'flex w-full items-center justify-between gap-2 rounded-md border border-border bg-surface px-3 py-1.5 text-left text-sm text-text outline-none focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';
const SEARCH_CLASS =
  'w-full rounded-md border border-border bg-surface px-2 py-1 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20';

/**
 * The minimum node fields the picker renders. Snapshot nodes and
 * port-admitted candidate rows both project onto this shape.
 */
export interface PickerNode {
  key: string;
  name: string;
  country: string;
  disabled?: boolean;
}

interface NodePickerProps {
  nodes: PickerNode[];
  details: Map<string, NodeDetail>;
  /**
   * Port-admitted candidate evidence keyed by node key. When present, option
   * latency/quality come from the admission row (the numbers the server
   * admitted), while node details still back the hover tooltip.
   */
  candidates?: Map<string, EntryCandidate>;
  value: string;
  onChange: (key: string) => void;
  nodesLoading?: boolean;
  loadingLabel?: string;
  emptyLabel?: string;
  /** Trigger label when no node is selected and nothing is loading. */
  emptySelectionLabel?: string;
  disabled?: boolean;
  disabledLabel?: string;
  detailsLoading?: boolean;
  detailsError?: string | null;
  /** Label for the current value when it is not one of the offered nodes. */
  fallbackSelectedLabel?: string;
}

function pickerLatency(
  details: Map<string, NodeDetail>,
  candidates: Map<string, EntryCandidate> | undefined,
  key: string,
): number | null {
  const candidate = candidates?.get(key);
  if (candidate) return candidate.latency_ms;
  return nodeLatency(details.get(key));
}

function pickerCountry(
  node: PickerNode,
  detail: NodeDetail | undefined,
  candidate: EntryCandidate | undefined,
): string {
  if (candidate) {
    return (
      candidate.country ||
      candidate.exit_country?.toUpperCase() ||
      nodeCountry(node, detail)
    );
  }
  return nodeCountry(node, detail);
}

function pickerQualityTier(
  detail: NodeDetail | undefined,
  candidate: EntryCandidate | undefined,
): number | null | undefined {
  return candidate ? candidate.quality_tier : detail?.quality_tier;
}

/**
 * Admission rows carry the tier but not the score; show the detail score only
 * when it still describes the same tier, else the admitted tier alone.
 */
function pickerQualityLabel(
  detail: NodeDetail | undefined,
  candidate: EntryCandidate | undefined,
): string {
  if (!candidate) return nodeQualityLabel(detail);
  const tier = candidate.quality_tier;
  const tierText = tier != null ? (TIER_LABELS[tier] ?? `T${tier}`) : '';
  const score = detail?.quality_score;
  if (
    score != null &&
    (detail?.quality_tier == null || detail.quality_tier === tier)
  ) {
    return tierText
      ? `${Math.round(score)} · ${tierText}`
      : `${Math.round(score)}`;
  }
  return tierText || '未评';
}

function compareNodes(
  a: PickerNode,
  b: PickerNode,
  details: Map<string, NodeDetail>,
  candidates?: Map<string, EntryCandidate>,
): number {
  const aDisabled = a.disabled ?? false;
  const bDisabled = b.disabled ?? false;
  if (aDisabled !== bDisabled) return aDisabled ? 1 : -1;
  const aLatency = pickerLatency(details, candidates, a.key);
  const bLatency = pickerLatency(details, candidates, b.key);
  const aRank = aLatency == null ? Number.POSITIVE_INFINITY : aLatency;
  const bRank = bLatency == null ? Number.POSITIVE_INFINITY : bLatency;
  if (aRank !== bRank) return aRank - bRank;
  return (a.name || a.key).localeCompare(b.name || b.key);
}

/**
 * Searchable node picker for optional account targets. Every option carries the
 * node's current latency and quality so a fast/healthy node is recognizable
 * without opening the node page; hovering an option opens the full detail card
 * (exit IP/country/network/ASN, health, quality reason, purity).
 */
export function NodePicker({
  nodes,
  details,
  candidates,
  value,
  onChange,
  nodesLoading = false,
  loadingLabel = '节点加载中…',
  emptyLabel = '没有匹配的节点',
  emptySelectionLabel = '请选择节点',
  disabled = false,
  disabledLabel = '请选择节点',
  detailsLoading = false,
  detailsError = null,
  fallbackSelectedLabel,
}: NodePickerProps) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const rootRef = useRef<HTMLDivElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const listId = useId();

  const selectedNode = nodes.find((node) => node.key === value);
  const selectedDetail = value ? details.get(value) : undefined;
  const selectedCandidate = value ? candidates?.get(value) : undefined;

  const options = useMemo(() => {
    const needle = query.trim().toLowerCase();
    const filtered = nodes.filter((node) => {
      if (!needle) return true;
      const detail = details.get(node.key);
      const candidate = candidates?.get(node.key);
      const haystack = [
        node.name,
        node.key,
        node.country,
        candidate?.name ?? '',
        candidate?.country ?? '',
        candidate?.exit_ip ?? '',
        candidate?.exit_country ?? '',
        detail?.profile?.country ?? '',
        detail?.profile?.city ?? '',
        detail?.profile?.org ?? '',
      ];
      return haystack.some((part) => part.toLowerCase().includes(needle));
    });
    return [...filtered].sort((a, b) =>
      compareNodes(a, b, details, candidates),
    );
  }, [nodes, details, candidates, query]);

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
    : fallbackSelectedLabel ||
      (value
        ? `当前：${value}`
        : nodesLoading
          ? loadingLabel
          : disabled
            ? disabledLabel
            : emptySelectionLabel);
  const selectedCountry = nodeCountry(selectedNode, selectedDetail);
  const selectedLatency = selectedCandidate
    ? selectedCandidate.latency_ms
    : nodeLatency(selectedDetail);
  const selectedQualityTier = pickerQualityTier(
    selectedDetail,
    selectedCandidate,
  );
  const selectedQualityLabel = pickerQualityLabel(
    selectedDetail,
    selectedCandidate,
  );
  const selectedHasEvidence =
    selectedCandidate != null || selectedDetail != null;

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
        disabled={nodesLoading || disabled}
      >
        <span className="min-w-0 flex-1 truncate">{selectedLabel}</span>
        <span className="flex shrink-0 items-center gap-1">
          {selectedCountry ? (
            <Badge tone="neutral">{selectedCountry}</Badge>
          ) : null}
          {selectedHasEvidence ? (
            <>
              <Badge tone={latencyTone(selectedLatency)}>
                {selectedLatency == null
                  ? '未测速'
                  : `${selectedLatency} ms`}
              </Badge>
              {selectedCandidate ? (
                <PathTypeBadge
                  pathType={selectedCandidate.path_type}
                  testId="picker-selected-path-type"
                />
              ) : null}
              <Badge tone={qualityTone(selectedQualityTier)}>
                {selectedQualityLabel}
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
                {nodes.length === 0 ? emptyLabel : '没有匹配的节点'}
              </li>
            ) : (
              options.map((node, index) => {
                const detail = details.get(node.key);
                const candidate = candidates?.get(node.key);
                const latency = candidate
                  ? candidate.latency_ms
                  : nodeLatency(detail);
                const country = pickerCountry(node, detail, candidate);
                const qualityTier = pickerQualityTier(detail, candidate);
                const qualityLabel = pickerQualityLabel(detail, candidate);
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
                          candidate={candidate}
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
                          {candidate ? (
                            <PathTypeBadge
                              pathType={candidate.path_type}
                              testId={`picker-path-type-${node.key}`}
                            />
                          ) : null}
                          <Badge tone={qualityTone(qualityTier)}>
                            {qualityLabel}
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
  candidate,
  loading,
  error,
}: {
  node: PickerNode;
  detail?: NodeDetail;
  candidate?: EntryCandidate;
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
        <>
          {candidate ? (
            <p className="flex flex-wrap items-center gap-1.5 text-xs">
              <Badge tone={latencyTone(candidate.latency_ms)}>
                {candidate.latency_ms == null
                  ? '未测速'
                  : `${candidate.latency_ms} ms`}
              </Badge>
              <PathTypeBadge pathType={candidate.path_type} />
              <Badge tone={qualityTone(candidate.quality_tier)}>
                {pickerQualityLabel(undefined, candidate)}
              </Badge>
              <span className="text-text-muted">
                出口 {candidate.exit_ip || '未测出'}
                {candidate.exit_country
                  ? ` · 国家 ${candidate.exit_country.toUpperCase()}`
                  : ''}
              </span>
            </p>
          ) : null}
          <p className="text-xs text-text-muted">
            {loading
              ? '节点详情加载中…'
              : error
                ? '节点详情不可用'
                : '暂无节点详情'}
          </p>
        </>
      )}
    </div>
  );
}
