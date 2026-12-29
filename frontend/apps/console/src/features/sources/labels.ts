import type { SourceKind, SourceRunState } from './api';
import type { Tone } from './ui';

export const SOURCE_KIND_LABEL: Record<SourceKind, string> = {
  url: 'URL 订阅',
  file: '本地文件',
  manual: '手动节点',
};

export const RUN_STATE_LABEL: Record<SourceRunState, string> = {
  queued: '排队中',
  running: '运行中',
  applied: '已应用',
  suspect: '疑似变更待处理',
  approved: '已批准',
  failed: '失败',
  not_modified: '未变化',
};

export const RUN_STATE_TONE: Record<SourceRunState, Tone> = {
  queued: 'neutral',
  running: 'info',
  applied: 'success',
  suspect: 'warning',
  approved: 'success',
  failed: 'danger',
  not_modified: 'neutral',
};

export function shortSha(value: string | null | undefined): string {
  if (!value) return '—';
  return value.length > 12 ? `${value.slice(0, 12)}…` : value;
}
