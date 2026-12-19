import { useQuery } from '@tanstack/react-query';
import { useEffect } from 'react';
import type { Operation, OperationState } from '../api';
import { isTerminalOperationState } from '../model';
import { operationQueryOptions } from '../queries';

const STATE_LABELS: Record<OperationState, string> = {
  queued: '排队中',
  running: '进行中',
  succeeded: '已完成',
  failed: '失败',
  canceled: '已取消',
};

function OperationCard({
  initial,
  onTerminal,
  onDismiss,
}: {
  initial: Operation;
  onTerminal: () => void;
  onDismiss: (id: string) => void;
}) {
  const { data } = useQuery({
    ...operationQueryOptions(initial.id),
    initialData: initial,
  });
  const operation = data ?? initial;
  const terminal = isTerminalOperationState(operation.state);
  const { done, total } = operation.progress;
  const percent = total > 0 ? Math.min(100, Math.max(0, Math.round((done / total) * 100))) : 0;

  useEffect(() => {
    if (terminal) onTerminal();
  }, [terminal, onTerminal]);

  return (
    <div className="space-y-1 rounded-sm border border-border bg-surface-muted p-2">
      <div className="flex items-center justify-between gap-2 text-xs">
        <span className="font-medium">
          节点测速 · {STATE_LABELS[operation.state]}
        </span>
        <span className="font-mono text-text-muted">{operation.id}</span>
        <button
          type="button"
          onClick={() => onDismiss(operation.id)}
          className="rounded-sm border border-border px-1.5 py-0.5 text-[11px] hover:bg-surface"
          aria-label={`关闭操作 ${operation.id}`}
        >
          关闭
        </button>
      </div>
      <div className="h-1.5 w-full overflow-hidden rounded-sm bg-border" aria-hidden="true">
        <div className="h-full bg-primary transition-[width]" style={{ width: `${percent}%` }} />
      </div>
      <div className="flex items-center justify-between gap-2 text-xs text-text-muted">
        <span>
          进度 {done} / {total}
        </span>
        <span>{STATE_LABELS[operation.state]}</span>
      </div>
      {operation.error ? (
        <div role="alert" className="text-xs text-danger">
          {operation.error.detail || operation.error.code}
        </div>
      ) : null}
    </div>
  );
}

export function ProbeOperationsPanel({
  operations,
  onTerminal,
  onDismiss,
}: {
  operations: Operation[];
  onTerminal: () => void;
  onDismiss: (id: string) => void;
}) {
  if (operations.length === 0) return null;
  return (
    <section
      aria-label="测速操作"
      className="space-y-2 rounded-md border border-border bg-surface p-3"
    >
      <div className="flex items-center justify-between gap-2">
        <h2 className="text-sm font-medium">测速操作</h2>
        <span className="text-xs text-text-muted">自动轮询 / 实时事件更新</span>
      </div>
      <div className="space-y-2">
        {operations.map((operation) => (
          <OperationCard
            key={operation.id}
            initial={operation}
            onTerminal={onTerminal}
            onDismiss={onDismiss}
          />
        ))}
      </div>
    </section>
  );
}
