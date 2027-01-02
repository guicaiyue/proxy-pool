import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type FormEvent } from 'react';
import {
  describeError,
  isPreconditionFailed,
  patchSettings,
  settingsQueryKey,
  settingsQueryOptions,
  type Settings,
  type SettingsPatch,
} from '../../shared/api/settings';
import { Banner, Button, INPUT_CLASS } from './ui';

type SettingKey = Exclude<keyof Settings, 'revision'>;
type ValueKind =
  | 'string'
  | 'number'
  | 'select'
  | 'lines'
  | 'url-lines'
  | 'number-list'
  | 'boolean';

type UrlListKey = 'probe_latency_urls' | 'probe_ip_urls';
type UrlMirrorKey = 'probe_latency_url' | 'probe_ip_url';

/**
 * 每组探测地址都有「有序列表 + 单值镜像」两个字段：列表权威，单值仅供旧客户端兼容。
 * PATCH 同一组同时提交单值和列表会被后端判 400，因此前端只提交列表字段。
 */
const PROBE_URL_MIRRORS: Record<UrlListKey, UrlMirrorKey> = {
  probe_latency_urls: 'probe_latency_url',
  probe_ip_urls: 'probe_ip_url',
};

/** 每组探测地址最多 8 项，与 OpenAPI 的 maxItems 保持一致。 */
const MAX_PROBE_URLS = 8;

/** 节点禁用探测阶梯：1–8 项、每档 1–86400 秒、严格递增（与 OpenAPI 一致）。 */
const MIN_PROBE_LADDER = 1;
const MAX_PROBE_LADDER = 8;
const MIN_PROBE_LADDER_SECONDS = 1;
const MAX_PROBE_LADDER_SECONDS = 86400;

interface FieldDef {
  key: SettingKey;
  label: string;
  kind: ValueKind;
  group: string;
  hint?: string;
  placeholder?: string;
  /** 仅 url-lines：列表为空时回落到该单值字段（兼容旧响应）。 */
  mirror?: UrlMirrorKey;
  integer?: boolean;
  min?: number;
  max?: number;
  step?: number;
  options?: readonly string[];
}

function isHttpUrl(value: string): boolean {
  try {
    const parsed = new URL(value);
    return (parsed.protocol === 'http:' || parsed.protocol === 'https:') && parsed.hostname !== '';
  } catch {
    return false;
  }
}

/** 按行拆分、去空白、按原顺序去重；空行忽略。 */
function splitUrlLines(raw: string): string[] {
  const seen = new Set<string>();
  const list: string[] = [];
  for (const line of raw.split('\n')) {
    const value = line.trim();
    if (value === '' || seen.has(value)) continue;
    seen.add(value);
    list.push(value);
  }
  return list;
}

function validateUrlLines(
  label: string,
  raw: string,
): { list?: string[]; error?: string } {
  const list = splitUrlLines(raw);
  if (list.length === 0) return { error: `${label} 至少需要 1 个地址` };
  if (list.length > MAX_PROBE_URLS) {
    return { error: `${label} 最多 ${MAX_PROBE_URLS} 个地址` };
  }
  for (let index = 0; index < list.length; index += 1) {
    const item = list[index] ?? '';
    if (!isHttpUrl(item)) {
      return { error: `${label} 第 ${index + 1} 个地址不是合法的 HTTP(S) 地址` };
    }
  }
  return { list };
}

/** 逗号分隔的整数列表；空项忽略，非数字/越界/非递增都报错。 */
function validateProbeLadder(
  label: string,
  raw: string,
): { list?: number[]; error?: string } {
  const parts = raw
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part !== '');
  if (parts.length < MIN_PROBE_LADDER) {
    return { error: `${label} 至少需要 ${MIN_PROBE_LADDER} 档` };
  }
  if (parts.length > MAX_PROBE_LADDER) {
    return { error: `${label} 最多 ${MAX_PROBE_LADDER} 档` };
  }
  const list: number[] = [];
  for (let index = 0; index < parts.length; index += 1) {
    const text = parts[index] ?? '';
    if (!/^\d+$/.test(text)) {
      return { error: `${label} 第 ${index + 1} 档必须是整数秒` };
    }
    const value = Number(text);
    if (
      !Number.isFinite(value) ||
      value < MIN_PROBE_LADDER_SECONDS ||
      value > MAX_PROBE_LADDER_SECONDS
    ) {
      return {
        error: `${label} 第 ${index + 1} 档需在 ${MIN_PROBE_LADDER_SECONDS}–${MAX_PROBE_LADDER_SECONDS} 秒之间`,
      };
    }
    const previous = list[index - 1];
    if (previous !== undefined && value <= previous) {
      return { error: `${label} 必须严格递增（第 ${index + 1} 档不大于上一档）` };
    }
    list.push(value);
  }
  return { list };
}

/** 回显/比较用的当前有效列表：优先列表字段，空列表时回落到单值镜像。 */
function effectiveUrlList(settings: Settings, field: FieldDef): string[] {
  const current = settings[field.key];
  if (Array.isArray(current) && current.length > 0) return current as string[];
  const mirror = field.mirror ? settings[field.mirror] : undefined;
  const single = typeof mirror === 'string' ? mirror.trim() : '';
  return single === '' ? [] : [single];
}

/**
 * Settings whitelist mirrors `components.schemas.Settings` in the OpenAPI
 * contract. The single-value mirrors `probe_latency_url` / `probe_ip_url` are
 * deliberately absent: the ordered `*_urls` lists are authoritative and the
 * backend rewrites the mirrors from each list's first item.
 */
const FIELDS: FieldDef[] = [
  {
    key: 'probe_latency_urls',
    label: '探测心跳地址',
    kind: 'url-lines',
    group: '探测',
    mirror: 'probe_latency_url',
    placeholder: 'https://www.gstatic.com/generate_204\nhttps://cp.cloudflare.com/generate_204',
    hint: '按顺序尝试，首选失败时按顺序回退，只要有一个成功本轮心跳即成功；返回 200/204 视为可达。每行一个，1–8 个 HTTP(S) 地址。',
  },
  {
    key: 'probe_ip_urls',
    label: '出口 IP 查询地址',
    kind: 'url-lines',
    group: '探测',
    mirror: 'probe_ip_url',
    placeholder: 'https://api.ipify.org?format=json\nhttps://ipwho.is/',
    hint: '按顺序尝试，首选失败时按顺序回退，直到取得可用 IP；返回 JSON 或纯文本 IP，用于提取 ip / country / city / asn / org 等画像字段。每行一个，1–8 个 HTTP(S) 地址。',
  },
  {
    key: 'probe_timeout_ms',
    label: '探测超时（毫秒）',
    kind: 'number',
    group: '探测',
    integer: true,
    min: 1,
  },
  {
    key: 'probe_concurrency',
    label: '探测并发数',
    kind: 'number',
    group: '探测',
    integer: true,
    min: 1,
  },
  {
    key: 'node_probe_ladder_s',
    label: '节点禁用探测阶梯（秒，逗号分隔）',
    kind: 'number-list',
    group: '探测',
    placeholder: '5,20,60,600,3600',
    hint: '节点连续 2 次探测失败会被置为异常禁用并按该阶梯探测恢复：第 1 档为首次禁用时长，之后每次恢复探测失败顺延一档。1–8 档、每档 1–86400 秒、严格递增。',
  },
  {
    key: 'probe_round_suspect_ratio',
    label: '轮次可疑失败比例',
    kind: 'number',
    group: '探测',
    min: 0,
    max: 1,
    step: 0.01,
    hint: '一轮探测失败率超过该比例且样本足够时视为环境可疑，不应用状态。',
  },
  {
    key: 'dns_servers',
    label: 'DNS 服务器（节点域名解析）',
    kind: 'lines',
    group: 'DNS',
    hint: '每行一个，按顺序使用第一个；支持 udp://host[:port]、tcp://、tls://、https://host/path（DoH）、system。留空使用系统 DNS。',
  },
  {
    key: 'dns_strategy',
    label: 'DNS 解析策略',
    kind: 'select',
    group: 'DNS',
    options: ['prefer_ipv4', 'as_is', 'prefer_ipv6', 'ipv4_only', 'ipv6_only'],
  },
  {
    key: 'dns_disable_cache',
    label: '禁用 DNS 缓存（动态 IP 建议开启）',
    kind: 'boolean',
    group: 'DNS',
    hint: '开启后每次连接重新解析节点域名，避免旧 IP 缓存导致全部超时。',
  },
  {
    key: 'dns_timeout_ms',
    label: 'DNS 超时（毫秒）',
    kind: 'number',
    group: 'DNS',
    integer: true,
    min: 100,
    max: 30000,
  },
  {
    key: 'probe_geo_url',
    label: '出口地理批量查询 URL',
    kind: 'string',
    group: '出口画像',
    hint: '控制面批量查询出口 IP 的 IP/国家/城市/经纬度/ASN/家宽机房标记；留空禁用批量查询。',
  },
  {
    key: 'probe_geo_fallback_url',
    label: '出口地理兜底 URL（{ip} 占位）',
    kind: 'string',
    group: '出口画像',
    hint: '批量查询失败时逐 IP 兜底；例如 https://ipwho.is/{ip}，留空禁用。',
  },
  {
    key: 'probe_geo_ttl_s',
    label: '出口画像缓存 TTL（秒）',
    kind: 'number',
    group: '出口画像',
    integer: true,
    min: 0,
    hint: '同一出口 IP 在该时间内复用地理画像，减少外部查询。',
  },
  {
    key: 'engine_drain_timeout_s',
    label: '引擎排空空闲超时（秒）',
    kind: 'number',
    group: '引擎',
    integer: true,
    min: 0,
    hint: '旧引擎代退休后，连续无读写（空闲）满该时间的连接会被回收；仍在传输数据的连接不会被切断。',
  },
  {
    key: 'default_source_user_agent',
    label: '来源默认 User-Agent',
    kind: 'string',
    group: '来源默认值',
  },
  {
    key: 'default_source_timeout_ms',
    label: '来源默认超时（毫秒）',
    kind: 'number',
    group: '来源默认值',
    integer: true,
    min: 1,
  },
  {
    key: 'default_source_max_bytes',
    label: '来源默认大小上限（字节）',
    kind: 'number',
    group: '来源默认值',
    integer: true,
    min: 1,
  },
  {
    key: 'default_source_suspect_ratio',
    label: '来源默认可疑比例阈值',
    kind: 'number',
    group: '来源默认值',
    min: 0,
    max: 1,
    step: 0.01,
  },
  {
    key: 'log_level',
    label: '日志级别',
    kind: 'select',
    group: '日志',
    options: ['debug', 'info', 'warn', 'error'],
  },
];

const GROUPS = Array.from(new Set(FIELDS.map((field) => field.group)));

interface Notice {
  tone: 'success' | 'info';
  text: string;
}

export function SettingsPage() {
  const queryClient = useQueryClient();
  const settingsQuery = useQuery(settingsQueryOptions());
  const settings = settingsQuery.data;
  const [draft, setDraft] = useState<Record<string, string>>({});
  const [error, setError] = useState<string | null>(null);
  const [conflict, setConflict] = useState(false);
  const [notice, setNotice] = useState<Notice | null>(null);

  const saveMutation = useMutation({
    mutationFn: (input: { revision: string; patch: SettingsPatch }) =>
      patchSettings(input.revision, input.patch),
    onSuccess: (updated) => {
      queryClient.setQueryData(settingsQueryKey, updated);
      setDraft({});
      setError(null);
      setConflict(false);
      setNotice({ tone: 'success', text: `设置已保存（revision ${updated.revision}）。` });
    },
    onError: (mutationError) => {
      setNotice(null);
      if (isPreconditionFailed(mutationError)) {
        setConflict(true);
        setError('设置已被其他操作修改（412），请重新加载最新设置后再保存。');
        return;
      }
      setConflict(false);
      setError(`保存失败：${describeError(mutationError)}`);
    },
  });

  function valueOf(field: FieldDef): string {
    if (Object.prototype.hasOwnProperty.call(draft, field.key)) {
      return draft[field.key] ?? '';
    }
    if (!settings) return '';
    const current = settings[field.key];
    if (Array.isArray(current)) {
      if (field.kind === 'number-list') return current.join(', ');
      if (current.length > 0) return current.join('\n');
      // 旧响应可能只带单值镜像；列表为空时回落到单值字段。
      const mirror = field.mirror ? settings[field.mirror] : undefined;
      return typeof mirror === 'string' ? mirror : '';
    }
    if (typeof current === 'boolean') return current ? 'true' : 'false';
    return current === undefined || current === null ? '' : String(current);
  }

  function handleFieldChange(key: SettingKey, value: string): void {
    setDraft((prev) => ({ ...prev, [key]: value }));
    setError(null);
    setConflict(false);
    setNotice(null);
  }

  function buildPatch(): { patch?: SettingsPatch; error?: string } {
    if (!settings) return { error: '设置尚未加载' };
    const patch: Record<string, unknown> = {};
    for (const field of FIELDS) {
      if (!Object.prototype.hasOwnProperty.call(draft, field.key)) continue;
      const raw = draft[field.key] ?? '';
      const original = settings[field.key];
      if (field.kind === 'number') {
        const text = raw.trim();
        if (text === '') return { error: `${field.label} 不能为空` };
        const value = Number(text);
        if (!Number.isFinite(value)) return { error: `${field.label} 必须是数字` };
        if (field.integer && !Number.isInteger(value)) {
          return { error: `${field.label} 必须是整数` };
        }
        if (field.min !== undefined && value < field.min) {
          return { error: `${field.label} 不能小于 ${field.min}` };
        }
        if (field.max !== undefined && value > field.max) {
          return { error: `${field.label} 不能大于 ${field.max}` };
        }
        if (value !== original) patch[field.key] = value;
      } else if (field.kind === 'lines') {
        const list = raw
          .split('\n')
          .map((line) => line.trim())
          .filter((line) => line !== '');
        const originalList = Array.isArray(original) ? original : [];
        if (JSON.stringify(list) !== JSON.stringify(originalList)) {
          patch[field.key] = list;
        }
      } else if (field.kind === 'url-lines') {
        const checked = validateUrlLines(field.label, raw);
        if (checked.error || !checked.list) {
          return { error: checked.error ?? `${field.label} 校验失败` };
        }
        const originalList = effectiveUrlList(settings, field);
        if (JSON.stringify(checked.list) !== JSON.stringify(originalList)) {
          patch[field.key] = checked.list;
        }
      } else if (field.kind === 'number-list') {
        const checked = validateProbeLadder(field.label, raw);
        if (checked.error || !checked.list) {
          return { error: checked.error ?? `${field.label} 校验失败` };
        }
        const originalList = Array.isArray(original) ? original : [];
        if (JSON.stringify(checked.list) !== JSON.stringify(originalList)) {
          patch[field.key] = checked.list;
        }
      } else if (field.kind === 'boolean') {
        const boolValue = raw === 'true';
        if (boolValue !== Boolean(original)) {
          patch[field.key] = boolValue;
        }
      } else {
        if (field.kind === 'select' && field.options && !field.options.includes(raw)) {
          return { error: `${field.label} 的取值不在允许范围内` };
        }
        if (raw !== original) patch[field.key] = raw;
      }
    }
    // 单值镜像绝不随包发出：与同组列表同时提交会被后端判 400，列表本身已能写回单值。
    for (const mirror of Object.values(PROBE_URL_MIRRORS)) delete patch[mirror];
    if (Object.keys(patch).length === 0) {
      return { error: '没有需要保存的修改' };
    }
    return { patch: patch as SettingsPatch };
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    setError(null);
    setConflict(false);
    setNotice(null);
    if (!settings) return;
    const built = buildPatch();
    if (built.error || !built.patch) {
      setError(built.error ?? '没有需要保存的修改');
      return;
    }
    saveMutation.mutate({ revision: settings.revision, patch: built.patch });
  }

  function reloadLatest(): void {
    setDraft({});
    setError(null);
    setConflict(false);
    setNotice(null);
    void queryClient.invalidateQueries({ queryKey: settingsQueryKey });
  }

  function discardDraft(): void {
    setDraft({});
    setError(null);
    setConflict(false);
    setNotice(null);
  }

  const dirtyCount = Object.keys(draft).length;

  return (
    <section className="space-y-4">
      <header>
        <h1 className="text-2xl font-semibold">设置</h1>
        <p className="mt-1 text-sm text-text-muted">
          控制面白名单设置；保存时以当前 revision 作为 If-Match，冲突（412）时需重新加载。
        </p>
      </header>

      {settingsQuery.isPending ? (
        <p role="status" className="text-sm text-text-muted">
          加载设置…
        </p>
      ) : settingsQuery.isError || !settings ? (
        <Banner
          tone="danger"
          actions={<Button onClick={() => void settingsQuery.refetch()}>重试</Button>}
        >
          加载设置失败：{describeError(settingsQuery.error)}
        </Banner>
      ) : (
        <form onSubmit={handleSubmit} className="space-y-4" aria-label="设置">
          <div className="flex flex-wrap items-center gap-2 text-sm text-text-muted">
            <span>当前 revision：</span>
            <code className="text-xs" data-testid="settings-revision">
              {settings.revision}
            </code>
          </div>

          {error ? (
            <Banner
              tone={conflict ? 'warning' : 'danger'}
              actions={
                conflict ? (
                  <Button onClick={reloadLatest} className="px-2 py-1 text-xs">
                    重新加载
                  </Button>
                ) : undefined
              }
            >
              {error}
            </Banner>
          ) : null}

          {notice ? <Banner tone={notice.tone}>{notice.text}</Banner> : null}

          {GROUPS.map((group) => (
            <fieldset
              key={group}
              className="space-y-3 rounded-lg border border-border bg-surface p-4"
            >
              <legend className="px-1 text-sm font-semibold">{group}</legend>
              <div className="grid gap-3 sm:grid-cols-2">
                {FIELDS.filter((field) => field.group === group).map((field) => {
                  const id = `setting-${field.key}`;
                  const value = valueOf(field);
                  return (
                    <div key={field.key} className="space-y-1">
                      <label
                        htmlFor={id}
                        className="block text-xs font-medium text-text-muted"
                      >
                        {field.label}{' '}
                        <span className="font-mono text-[10px] opacity-70">{field.key}</span>
                      </label>
                      {field.kind === 'select' ? (
                        <select
                          id={id}
                          className={INPUT_CLASS}
                          value={value}
                          onChange={(event) =>
                            handleFieldChange(field.key, event.target.value)
                          }
                        >
                          {(field.options ?? []).map((option) => (
                            <option key={option} value={option}>
                              {option}
                            </option>
                          ))}
                        </select>
                      ) : field.kind === 'lines' || field.kind === 'url-lines' ? (
                        <textarea
                          id={id}
                          rows={3}
                          className={`${INPUT_CLASS} font-mono text-xs`}
                          value={value}
                          spellCheck={false}
                          placeholder={
                            field.placeholder ??
                            'https://dns.alidns.com/dns-query\nudp://223.5.5.5'
                          }
                          onChange={(event) =>
                            handleFieldChange(field.key, event.target.value)
                          }
                        />
                      ) : field.kind === 'boolean' ? (
                        <div className="flex h-[34px] items-center gap-2 rounded-md border border-border bg-bg px-2.5 text-sm text-text">
                          <input
                            id={id}
                            type="checkbox"
                            checked={value === 'true'}
                            onChange={(event) =>
                              handleFieldChange(
                                field.key,
                                event.target.checked ? 'true' : 'false',
                              )
                            }
                          />
                          <span>{value === 'true' ? '已开启' : '已关闭'}</span>
                        </div>
                      ) : (
                        <input
                          id={id}
                          type={field.kind === 'number' ? 'number' : 'text'}
                          className={
                            field.kind === 'number-list'
                              ? `${INPUT_CLASS} font-mono`
                              : INPUT_CLASS
                          }
                          value={value}
                          min={field.min}
                          max={field.max}
                          step={field.step ?? (field.integer ? 1 : undefined)}
                          placeholder={field.placeholder}
                          onChange={(event) =>
                            handleFieldChange(field.key, event.target.value)
                          }
                        />
                      )}
                      {field.hint ? (
                        <p className="text-xs text-text-muted">{field.hint}</p>
                      ) : null}
                    </div>
                  );
                })}
              </div>
            </fieldset>
          ))}

          <div className="flex flex-wrap items-center gap-2">
            <Button type="submit" variant="primary" disabled={dirtyCount === 0 || saveMutation.isPending}>
              {saveMutation.isPending ? '保存中…' : '保存更改'}
            </Button>
            <Button
              onClick={discardDraft}
              disabled={dirtyCount === 0 || saveMutation.isPending}
            >
              放弃修改
            </Button>
            <span className="text-xs text-text-muted">
              {dirtyCount > 0 ? `有 ${dirtyCount} 项未保存修改` : '没有未保存修改'}
            </span>
          </div>

          <p className="text-xs text-text-muted">
            v1 设置白名单不包含密钥类字段；管理员 token、pepper 等凭据不会通过设置接口返回或修改。
          </p>
        </form>
      )}
    </section>
  );
}
