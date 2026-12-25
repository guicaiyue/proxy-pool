import { useEffect, useRef } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  describeError,
  type Operation,
  type OperationState,
} from './api';
import { isTerminalOperationState, operationQueryOptions } from '../../shared/operations';
import { Badge, type Tone } from './ui';

const STATE_LABEL: Record<OperationState, string> = {
  queued: '排队中',
  running: '执行中',
  succeeded: '成功',
  failed: '失败',
  canceled: '已取消',
};

const STATE_TONE: Record<OperationState, Tone> = {
  queued: 'neutral',
  running: 'info',
  succeeded: 'success',
  failed: 'danger',
  canceled: 'warning',
};

/**
 * Poll ONE operation through the shared operation query rule (see
 * `shared/operations.ts`) until it reaches a terminal state, then report it
 * once through `onTerminal`. The caller is expected to seed the operation
 * returned by a 202 response into the shared detail key so an already-terminal
 * operation is usable before any GET answers.
 */
export function OperationProgress({
  operationId,
  label,
  onTerminal,
}: {
  operationId: string;
  label: string;
  onTerminal?: (operation: Operation) => void;
}) {
  const query = useQuery(operationQueryOptions(operationId));
  const onTerminalRef = useRef(onTerminal);
  const handledRef = useRef<string | null>(null);
  const operation = query.data;

  useEffect(() => {
    onTerminalRef.current = onTerminal;
  });

  useEffect(() => {
    if (!operation) return;
    if (!isTerminalOperationState(operation.state)) return;
    if (handledRef.current === operation.id) return;
    handledRef.current = operation.id;
    onTerminalRef.current?.(operation);
  }, [operation]);

  return (
    <div
      role="status"
      className="flex flex-wrap items-center gap-3 rounded-md border border-border bg-surface px-3 py-2 text-sm"
    >
      <span className="font-medium">{label}</span>
      {query.isError ? (
        <span className="text-danger">读取操作状态失败：{describeError(query.error)}</span>
      ) : !operation ? (
        <span className="text-text-muted">读取操作状态…</span>
      ) : (
        <>
          <Badge tone={STATE_TONE[operation.state]}>{STATE_LABEL[operation.state]}</Badge>
          <span className="text-xs text-text-muted">
            {operation.progress.done}/{operation.progress.total}
          </span>
          {operation.error ? (
            <span className="text-danger">
              {operation.error.code}：{operation.error.detail}
            </span>
          ) : null}
          {operation.state === 'queued' || operation.state === 'running' ? (
            <span className="text-xs text-text-muted">每 1 秒刷新</span>
          ) : null}
        </>
      )}
    </div>
  );
}
