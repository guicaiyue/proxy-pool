import { useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button } from './ui';
import {
  PORT_QUERY_KEYS,
  apiErrorMessage,
  operationQueryOptions,
  probeEntry,
  type Operation,
  type OperationState,
} from './api';
import { streamManager } from '../../shared/realtime';

const STATE_LABELS: Record<OperationState, string> = {
  queued: '排队中',
  running: '运行中',
  succeeded: '测通完成',
  failed: '测通失败',
  canceled: '已取消',
};

function isTerminal(state: OperationState | undefined): boolean {
  return state === 'succeeded' || state === 'failed' || state === 'canceled';
}

function summarizeResult(result: Record<string, unknown>): string {
  const parts: string[] = [];
  const ok = result['ok'];
  if (typeof ok === 'boolean') {
    parts.push(ok ? '目标可达' : '目标不可达');
  }
  const latency = result['latency_ms'];
  if (typeof latency === 'number' && Number.isFinite(latency)) {
    parts.push(`延迟 ${latency} ms`);
  }
  const exitIp = result['exit_ip'];
  if (typeof exitIp === 'string' && exitIp) {
    parts.push(`出口 ${exitIp}`);
  }
  if (parts.length === 0) {
    const json = JSON.stringify(result);
    return json.length > 160 ? `${json.slice(0, 157)}…` : json;
  }
  return parts.join(' · ');
}

function progressText(operation: Operation): string {
  if (isTerminal(operation.state)) return '';
  const { done, total } = operation.progress;
  if (total > 0) {
    return ` ${Math.round((done / total) * 100)}%（${done}/${total}）`;
  }
  return ` ${done}`;
}

export function EntryProbeControl({
  entryId,
  entryName,
}: {
  entryId: number;
  entryName: string;
}) {
  const queryClient = useQueryClient();
  const [operationId, setOperationId] = useState<string | null>(null);

  const mutation = useMutation({
    mutationFn: () => probeEntry(entryId),
    onSuccess: (result) => {
      setOperationId(result.operation.id);
    },
  });

  const operationQuery = useQuery({
    ...operationQueryOptions(operationId ?? ''),
    enabled: operationId !== null,
  });

  useEffect(() => {
    if (!operationId) return;
    return streamManager.addEventListener((event) => {
      if (event.event !== 'operation.updated') return;
      try {
        const data = JSON.parse(event.data) as { id?: string };
        if (data.id === operationId) {
          void queryClient.invalidateQueries({
            queryKey: PORT_QUERY_KEYS.operation(operationId),
          });
        }
      } catch {
        // Ignore malformed event payloads; polling remains the source of truth.
      }
    });
  }, [operationId, queryClient]);

  const operation = operationQuery.data;
  const active = operation ? !isTerminal(operation.state) : false;

  return (
    <div className="inline-flex flex-col items-start gap-1">
      <Button
        onClick={() => mutation.mutate()}
        disabled={mutation.isPending || active}
        aria-label={`测通 ${entryName}`}
        title="通过条目监听发起测通（异步操作）"
      >
        {mutation.isPending
          ? '提交中…'
          : active
            ? '测通中…'
            : '测通'}
      </Button>

      {mutation.isError ? (
        <span role="alert" className="max-w-[14rem] text-xs text-danger">
          {apiErrorMessage(mutation.error)}
        </span>
      ) : null}

      {operation ? (
        <span
          role="status"
          className="max-w-[16rem] break-words text-xs text-text-muted"
          data-testid={`probe-status-${entryId}`}
        >
          {STATE_LABELS[operation.state]}
          {progressText(operation)}
          {operation.state === 'failed' && operation.error
            ? `：${operation.error.code} — ${operation.error.detail}`
            : ''}
          {operation.state === 'succeeded' && operation.result
            ? `：${summarizeResult(operation.result)}`
            : ''}
          {operationQuery.isError
            ? `（进度刷新失败：${apiErrorMessage(operationQuery.error)}）`
            : ''}
        </span>
      ) : null}
    </div>
  );
}
