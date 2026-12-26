import type {
  AccountFailover,
  Chain,
  EntryCandidateService,
  EntryFailoverPreviewAccount,
  EntryMode,
  EntryStrategy,
  FailoverRank,
  RequiredService,
} from './api';

export const ENTRY_MODE_OPTIONS: ReadonlyArray<{
  value: EntryMode;
  label: string;
}> = [
  { value: 'random', label: '随机分发' },
  { value: 'sticky', label: '用户名固定' },
  { value: 'specify', label: '指定目标' },
  { value: 'chain', label: '链路转发' },
];

export const ENTRY_MODE_LABELS: Record<EntryMode, string> = {
  random: '随机分发',
  sticky: '用户名固定',
  specify: '指定目标',
  chain: '链路转发',
};

export const STRATEGY_OPTIONS: ReadonlyArray<{
  value: EntryStrategy;
  label: string;
}> = [
  { value: 'rotate', label: 'rotate — 轮询' },
  { value: 'random', label: 'random — 随机' },
  { value: 'least_conn', label: 'least_conn — 最少连接' },
];

export const STRATEGY_LABELS: Record<EntryStrategy, string> = {
  rotate: 'rotate（轮询）',
  random: 'random（随机）',
  least_conn: 'least_conn（最少连接）',
};

/** Services exposed in the entry form (OpenAI / Claude / Gemini). */
export const REQUIRED_SERVICE_OPTIONS: ReadonlyArray<{
  value: RequiredService;
  label: string;
}> = [
  { value: 'openai', label: 'OpenAI' },
  { value: 'anthropic', label: 'Claude' },
  { value: 'gemini', label: 'Gemini' },
];

/** Every accepted required-service identifier, including grok (API symmetry). */
export const REQUIRED_SERVICE_LABELS: Record<string, string> = {
  openai: 'OpenAI',
  anthropic: 'Claude',
  gemini: 'Gemini',
  grok: 'Grok',
};

export function requiredServiceLabel(service: string): string {
  return REQUIRED_SERVICE_LABELS[service] ?? service;
}

export const FAILOVER_RANK_OPTIONS: ReadonlyArray<{
  value: FailoverRank;
  label: string;
  hint: string;
}> = [
  { value: 'latency', label: '延迟优先', hint: '按当前生效路径延迟从低到高。' },
  {
    value: 'country',
    label: '国家优先',
    hint: '先保当前出口国家，再按国家优先顺序，最后是其他允许国家。',
  },
  { value: 'quality', label: '质量优先', hint: '按节点质量分从高到低。' },
];

export const FAILOVER_RANK_LABELS: Record<FailoverRank, string> = {
  latency: '延迟优先',
  country: '国家优先',
  quality: '质量优先',
};

export function failoverRankLabel(rank: string | null | undefined): string {
  if (!rank) return '';
  return FAILOVER_RANK_LABELS[rank as FailoverRank] ?? rank;
}

export type FailoverStatusKey =
  | AccountFailover['status']
  | EntryFailoverPreviewAccount['status'];

export const FAILOVER_STATUS_LABELS: Record<FailoverStatusKey, string> = {
  fixed: '固定',
  keep: '保持',
  degraded: '超限等待替补',
  waiting_data: '等待数据',
  unavailable: '不可用',
  switch: '换绑',
};

export const FAILOVER_STATUS_TONES: Record<
  FailoverStatusKey,
  'neutral' | 'success' | 'warning' | 'danger' | 'info'
> = {
  fixed: 'neutral',
  keep: 'success',
  degraded: 'warning',
  waiting_data: 'info',
  unavailable: 'danger',
  switch: 'info',
};

export function failoverStatusLabel(status: string): string {
  return FAILOVER_STATUS_LABELS[status as FailoverStatusKey] ?? status;
}

export function failoverStatusTone(
  status: string,
): 'neutral' | 'success' | 'warning' | 'danger' | 'info' {
  return FAILOVER_STATUS_TONES[status as FailoverStatusKey] ?? 'neutral';
}

/** Stable status labels from the AI-entry reachability checks. */
export const SERVICE_STATUS_LABELS: Record<string, string> = {
  pass: '通过',
  fail: '失败',
  warn: '警告',
  challenge: '挑战',
  unknown: '未知',
};

export const SERVICE_STATUS_TONES: Record<
  string,
  'neutral' | 'success' | 'warning' | 'danger' | 'info'
> = {
  pass: 'success',
  fail: 'danger',
  warn: 'warning',
  challenge: 'warning',
  unknown: 'neutral',
};

/**
 * What one service badge says. A stale result never pretends to be current:
 * an exit change and an expired sample read differently from a fresh answer,
 * and a stale non-pass keeps the warning tone.
 */
export function serviceStatusView(service: EntryCandidateService): {
  label: string;
  tone: 'neutral' | 'success' | 'warning' | 'danger' | 'info';
  title: string;
} {
  const base = SERVICE_STATUS_LABELS[service.status] ?? service.status;
  if (!service.fresh) {
    const stale =
      service.stale_reason === 'exit_changed'
        ? '出口变更'
        : service.stale_reason === 'expired' || service.status !== 'unknown'
          ? '已过期'
          : '未知';
    return {
      label: stale,
      tone: service.status === 'unknown' ? 'neutral' : 'warning',
      title: `${base}（${stale}）`,
    };
  }
  return {
    label: base,
    tone: SERVICE_STATUS_TONES[service.status] ?? 'neutral',
    title: base,
  };
}

/** Stable machine reasons the server records for a binding decision. */
export const FAILOVER_REASON_LABELS: Record<string, string> = {
  latency_exceeded: '延迟超过触发线',
  latency_unknown: '延迟未知',
  path_unavailable: '实际路径不可用',
  node_unavailable: '节点不可用',
  country_mismatch: '出口国家不符合',
  country_unknown: '出口国家未知',
  service_failed: '服务检测未通过',
  service_evidence_missing: '缺少服务检测证据',
  quality_tier: '质量层级不符合',
  quality_evidence_missing: '缺少质量证据',
  ip_family: '出口 IP 版本不符合',
  ip_family_unknown: '出口 IP 版本未知',
  protocol: '协议不符合',
  source: '来源不符合',
  tag: '标签不符合',
  source_missing: '来源缺失',
  evidence_missing: '证据缺失',
  no_candidate: '没有合格替补',
  replacement_selected: '已选出替补',
};

/** Reason text with the raw code appended when it is mapped, else the code. */
export function failoverReasonLabel(
  reason: string | null | undefined,
): string {
  if (!reason) return '';
  const label = FAILOVER_REASON_LABELS[reason];
  return label ? `${label}（${reason}）` : reason;
}

/** Human label for one missing-evidence code from AccountFailover. */
export function missingEvidenceLabel(code: string): string {
  switch (code) {
    case 'path':
      return '实际路径';
    case 'quality':
      return '质量';
    case 'country':
      return '国家';
    case 'ip_family':
      return '出口 IP 版本';
    case 'node':
      return '节点';
    default:
      if (code.startsWith('service:')) {
        return `服务 ${requiredServiceLabel(code.slice('service:'.length))}`;
      }
      return code;
  }
}

export const ENTRY_MODE_HINTS: Record<EntryMode, string> = {
  random: 'random：候选节点按下方过滤条件筛选，策略决定轮询 / 随机 / 最少连接；可匿名使用，账号为可选认证。',
  sticky: 'sticky：无需指定节点，用户名即路由键，同一用户名稳定映射到同一候选节点；可创建账号区分路由键。',
  specify: 'specify：条目本身不选节点；过滤条件定义该端口的合格落地池，在「账号管理」中为账号指定落地节点。开启自动换绑后账号异常时从池内替补；未开启时目标不可用即报错、不回退。',
  chain: 'chain：通过条目绑定的链路转发（固定路径 / 整路径自动 / 节点链路优化）；可匿名使用，账号为可选认证。',
};

export const ENTRY_ACCOUNT_HINTS: Record<EntryMode, string> = {
  random: 'random 模式无需账号即可按策略分发；账号为可选的用户名密码认证。',
  sticky: 'sticky 模式用户名即路由键：同一用户名固定落到同一节点；可创建多个账号区分路由键。',
  specify: 'specify 模式按账号的 target（节点）显式分发；过滤条件定义合格落地池，开启自动换绑后可从池内替补；未开启时 target 不可用即报错、不回退。',
  chain: 'chain 模式通过条目绑定的链路转发，无需账号；账号为可选的用户名密码认证。',
};

export type ChainMode = 'fixed' | 'auto' | 'node';

export const CHAIN_MODE_GROUPS: ReadonlyArray<{
  mode: ChainMode;
  label: string;
}> = [
  { mode: 'node', label: '节点链路优化（落地固定）' },
  { mode: 'auto', label: '整路径自动（末跳可变）' },
  { mode: 'fixed', label: '固定路径' },
];

export const CHAIN_MODE_LABELS: Record<ChainMode, string> = {
  fixed: '固定路径',
  auto: '整路径自动',
  node: '节点链路优化',
};

export function chainModeOf(chain: Pick<Chain, 'mode'>): ChainMode {
  return chain.mode ?? 'fixed';
}

export function chainModeLabel(chain: Pick<Chain, 'mode'>): string {
  return CHAIN_MODE_LABELS[chainModeOf(chain)];
}

export function chainOptionLabel(chain: Chain): string {
  const mode = chainModeOf(chain);
  const landing =
    mode === 'node' ? ` · 落地固定：${chain.landing_node_key || '—'}` : '';
  return `${chain.name}（#${chain.id} · ${CHAIN_MODE_LABELS[mode]}${landing}${
    chain.enabled ? '' : ' · 已停用'
  }）`;
}

export function groupChainsByMode(
  chains: readonly Chain[],
): Array<{ mode: ChainMode; label: string; chains: Chain[] }> {
  return CHAIN_MODE_GROUPS.map((group) => ({
    ...group,
    chains: chains.filter((chain) => chainModeOf(chain) === group.mode),
  })).filter((group) => group.chains.length > 0);
}
