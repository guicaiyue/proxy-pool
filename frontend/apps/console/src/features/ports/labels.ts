import type { Chain, EntryMode, EntryStrategy } from './api';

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

export const ENTRY_MODE_HINTS: Record<EntryMode, string> = {
  random: 'random：候选节点按下方过滤条件筛选，策略决定轮询 / 随机 / 最少连接；可匿名使用，账号为可选认证。',
  sticky: 'sticky：无需指定节点，用户名即路由键，同一用户名稳定映射到同一候选节点；可创建账号区分路由键。',
  specify: 'specify：条目本身不选节点；在「账号管理」中为账号设置 target（节点或链），目标不可用时报错、不回退。',
  chain: 'chain：通过条目绑定的链路转发（固定路径 / 整路径自动 / 节点链路优化）；可匿名使用，账号为可选认证。',
};

export const ENTRY_ACCOUNT_HINTS: Record<EntryMode, string> = {
  random: 'random 模式无需账号即可按策略分发；账号为可选的用户名密码认证。',
  sticky: 'sticky 模式用户名即路由键：同一用户名固定落到同一节点；可创建多个账号区分路由键。',
  specify: 'specify 模式按账号的 target（节点或链）显式分发；target 不可用时报错、不回退。',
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
