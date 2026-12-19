import type { components } from '@proxy-pool/api-client/schema';
import type { BadgeTone } from '@proxy-pool/ui';

export type Diagnostics = components['schemas']['Diagnostics'];
export type StatusResponse = components['schemas']['StatusResponse'];
export type EngineStatus = components['schemas']['EngineStatus'];
export type Operation = components['schemas']['Operation'];
export type OperationState = components['schemas']['OperationState'];
export type ListenerDiagnostic = components['schemas']['ListenerDiagnostic'];
export type ListenerState = components['schemas']['ListenerState'];

export const ENGINE_STATE_LABELS: Record<EngineStatus['state'], string> = {
  empty: '空',
  ready: '就绪',
  building: '构建中',
  failed: '失败',
  draining: '排空中',
};

export function engineStateTone(state: EngineStatus['state']): BadgeTone {
  switch (state) {
    case 'ready':
      return 'success';
    case 'building':
    case 'draining':
      return 'warning';
    case 'failed':
      return 'danger';
    default:
      return 'neutral';
  }
}

export const LISTENER_STATE_LABELS: Record<ListenerState, string> = {
  starting: '启动中',
  running: '运行中',
  stopped: '已停止',
  error: '错误',
};

export function listenerStateTone(state: ListenerState): BadgeTone {
  switch (state) {
    case 'running':
      return 'success';
    case 'starting':
      return 'warning';
    case 'error':
      return 'danger';
    default:
      return 'neutral';
  }
}

export const OPERATION_STATE_LABELS: Record<OperationState, string> = {
  queued: '排队中',
  running: '执行中',
  succeeded: '成功',
  failed: '失败',
  canceled: '已取消',
};

export function operationStateTone(state: OperationState): BadgeTone {
  switch (state) {
    case 'succeeded':
      return 'success';
    case 'running':
      return 'info';
    case 'failed':
      return 'danger';
    case 'canceled':
      return 'warning';
    default:
      return 'neutral';
  }
}

export function isTerminalOperation(state: OperationState): boolean {
  return state === 'succeeded' || state === 'failed' || state === 'canceled';
}

export function errorListeners(listeners: readonly ListenerDiagnostic[]): ListenerDiagnostic[] {
  return listeners.filter((listener) => listener.state === 'error' || listener.error !== '');
}
