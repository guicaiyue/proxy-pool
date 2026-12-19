import { isApiError } from '@proxy-pool/api-client';
import { Badge, Button, type BadgeTone } from '@proxy-pool/ui';
import type { ConnectionStatus } from '../../shared/realtime';

const STATUS_LABELS: Record<ConnectionStatus, string> = {
  idle: '未连接',
  connecting: '连接中',
  open: '已连接',
  reconnecting: '重连中',
  stopped: '已断开',
};

const STATUS_TONES: Record<ConnectionStatus, BadgeTone> = {
  idle: 'neutral',
  connecting: 'warning',
  open: 'success',
  reconnecting: 'warning',
  stopped: 'danger',
};

export function ConnectionStatusBadge({
  label,
  status,
}: {
  label: string;
  status: ConnectionStatus;
}) {
  return (
    <Badge
      tone={STATUS_TONES[status]}
      dot
      data-testid={`connection-${label}`}
      data-status={status}
    >
      {label}：{STATUS_LABELS[status]}
    </Badge>
  );
}

export function ProblemAlert({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}) {
  if (!isApiError(error)) {
    return (
      <div
        role="alert"
        className="rounded-md border border-danger/40 bg-danger/5 p-3 text-sm text-danger"
      >
        <div className="flex items-start justify-between gap-3">
          <p>{error instanceof Error ? error.message : '请求失败'}</p>
          {onRetry ? (
            <Button size="sm" variant="outline" onClick={onRetry}>
              重试
            </Button>
          ) : null}
        </div>
      </div>
    );
  }
  const meta = [
    `HTTP ${error.status}`,
    `code: ${error.code}`,
    error.traceId ? `trace_id: ${error.traceId}` : null,
    error.problem?.instance ? `instance: ${error.problem.instance}` : null,
  ].filter((item): item is string => Boolean(item));
  return (
    <div role="alert" className="rounded-md border border-danger/40 bg-danger/5 p-3 text-sm">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <p className="font-medium text-danger">{error.title}</p>
          {error.detail ? <p className="mt-1 text-text">{error.detail}</p> : null}
          {error.errors && error.errors.length > 0 ? (
            <ul className="mt-1 list-disc space-y-0.5 pl-5 text-xs text-text">
              {error.errors.map((field, index) => (
                <li key={`${field.path ?? 'field'}-${index}`}>
                  {field.path ? <span className="font-mono">{field.path}：</span> : null}
                  {field.message}
                </li>
              ))}
            </ul>
          ) : null}
          {meta.length > 0 ? (
            <p className="mt-1 break-all font-mono text-[11px] text-text-muted">
              {meta.join(' · ')}
            </p>
          ) : null}
        </div>
        {onRetry ? (
          <Button size="sm" variant="outline" onClick={onRetry}>
            重试
          </Button>
        ) : null}
      </div>
    </div>
  );
}
