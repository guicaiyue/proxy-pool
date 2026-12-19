import type { ReactNode } from 'react';
import { formatBytes, formatTimestamp } from '../../shared/format/format';
import type { SourceRun } from './api';
import { RUN_STATE_LABEL, RUN_STATE_TONE, shortSha } from './labels';
import { CARD_CLASS } from './styles';
import { Badge, Banner, Button } from './ui';

/** Diff lists are capped for readability; the total count is still shown. */
const MAX_ITEMS = 20;

type NodeRef = SourceRun['diff']['added'][number];

function nodeRefText(ref: NodeRef): string {
  return `${ref.name || '未命名'}（${ref.protocol} ${ref.server}:${ref.port}）`;
}

function Meta({
  label,
  value,
  title,
  mono = false,
}: {
  label: string;
  value: string;
  title?: string;
  mono?: boolean;
}) {
  return (
    <div className="min-w-0">
      <dt className="text-xs text-text-muted">{label}</dt>
      <dd
        className={`break-all text-sm${mono ? ' font-mono text-xs' : ''}`}
        title={title}
      >
        {value}
      </dd>
    </div>
  );
}

function DiffList({
  title,
  total,
  children,
}: {
  title: string;
  total: number;
  children: ReactNode;
}) {
  if (total === 0) return null;
  return (
    <div className="space-y-1">
      <h4 className="text-sm font-medium">
        {title} <span className="text-text-muted">({total})</span>
      </h4>
      <ul className="max-h-64 space-y-0.5 overflow-y-auto font-mono text-xs text-text-muted">
        {children}
      </ul>
      {total > MAX_ITEMS ? (
        <p className="text-xs text-text-muted">
          仅显示前 {MAX_ITEMS} 项，共 {total} 项。
        </p>
      ) : null}
    </div>
  );
}

export function RunDetail({
  run,
  onApprove,
  approving,
}: {
  run: SourceRun;
  onApprove: () => void;
  approving: boolean;
}) {
  const { diff } = run;
  const hasDiff =
    diff.added.length > 0 ||
    diff.removed.length > 0 ||
    diff.changed.length > 0 ||
    run.skipped.length > 0;

  return (
    <div className={`${CARD_CLASS} space-y-4 p-4`} data-testid="run-detail">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-base font-semibold">运行 #{run.id} 详情</h3>
        <Badge tone={RUN_STATE_TONE[run.state]}>{RUN_STATE_LABEL[run.state]}</Badge>
      </div>

      {run.state === 'suspect' ? (
        <Banner
          tone="warning"
          actions={
            <Button variant="primary" disabled={approving} onClick={onApprove}>
              {approving ? '提交中…' : '应用此运行'}
            </Button>
          }
        >
          该运行被标记为疑似变更（节点数可能骤降），尚未应用。确认差值无误后可以应用此运行。
        </Banner>
      ) : null}

      {run.error ? <Banner tone="danger">{run.error}</Banner> : null}

      <dl className="grid gap-x-4 gap-y-2 sm:grid-cols-2 lg:grid-cols-3">
        <Meta label="触发方式" value={run.trigger || '—'} />
        <Meta
          label="开始 → 结束"
          value={`${formatTimestamp(run.started_at)} → ${formatTimestamp(run.finished_at)}`}
        />
        <Meta label="节点数（上轮 → 本轮）" value={`${run.prev_node_count} → ${run.node_count}`} />
        <Meta label="抓取大小" value={formatBytes(run.fetched_bytes)} />
        <Meta label="SHA-256" value={shortSha(run.sha256)} title={run.sha256} mono />
        <Meta label="未变更节点" value={String(diff.unchanged.length)} />
        <Meta label="跳过节点" value={String(run.skipped.length)} />
        <Meta label="内容未变化（304）" value={run.not_modified ? '是' : '否'} />
      </dl>

      <div className="space-y-3">
        {!hasDiff ? (
          <p className="text-sm text-text-muted">
            没有差值（新增 / 移除 / 变更 / 跳过均为 0）。
          </p>
        ) : null}

        <DiffList title="新增" total={diff.added.length}>
          {diff.added.slice(0, MAX_ITEMS).map((node, index) => (
            <li key={`${node.key}-${index}`}>+ {nodeRefText(node)}</li>
          ))}
        </DiffList>

        <DiffList title="移除" total={diff.removed.length}>
          {diff.removed.slice(0, MAX_ITEMS).map((node, index) => (
            <li key={`${node.key}-${index}`}>- {nodeRefText(node)}</li>
          ))}
        </DiffList>

        <DiffList title="变更" total={diff.changed.length}>
          {diff.changed.slice(0, MAX_ITEMS).map((change, index) => (
            <li key={`${change.before.key}-${change.after.key}-${index}`}>
              {nodeRefText(change.before)} → {nodeRefText(change.after)}
            </li>
          ))}
        </DiffList>

        <DiffList title="跳过" total={run.skipped.length}>
          {run.skipped.slice(0, MAX_ITEMS).map((skipped, index) => (
            <li key={`${skipped.index}-${index}`}>
              #{skipped.index} {skipped.name || '未命名'}：{skipped.reason}
            </li>
          ))}
        </DiffList>
      </div>
    </div>
  );
}
