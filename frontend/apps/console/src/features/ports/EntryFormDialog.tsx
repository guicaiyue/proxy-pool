import { useId, useState, type FormEvent } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { z } from 'zod';
import { Button, ErrorBanner } from './ui';
import {
  PORT_QUERY_KEYS,
  apiErrorMessage,
  categoriesQueryOptions,
  chainsQueryOptions,
  createEntry,
  isPreconditionFailure,
  patchEntry,
  preconditionMessage,
  zonesQueryOptions,
  type Entry,
  type EntryCategory,
  type EntryCreate,
  type EntryFilter,
  type EntryFailover,
  type EntryMode,
  type EntryPatch,
  type EntryStrategy,
  type FailoverRank,
  type RequiredService,
} from './api';
import {
  ENTRY_MODE_HINTS,
  ENTRY_MODE_OPTIONS,
  FAILOVER_RANK_OPTIONS,
  REQUIRED_SERVICE_LABELS,
  REQUIRED_SERVICE_OPTIONS,
  STRATEGY_OPTIONS,
  chainOptionLabel,
  groupChainsByMode,
} from './labels';
import { useEscapeKey } from './useEscapeKey';

const INPUT_CLASS =
  'w-full rounded-md border border-border bg-surface px-3 py-1.5 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';
const LABEL_CLASS = 'block text-sm font-medium text-text';

interface EntryFormValues {
  name: string;
  listen_host: string;
  port: string;
  enabled: boolean;
  mode: EntryMode;
  strategy: EntryStrategy;
  chain_id: string;
  category_id: string;
  countries: string;
  exclude_countries: string;
  protocols: string;
  source_ids: string;
  tags: string;
  ip_families: string[];
  max_latency_ms: string;
  quality_tiers: number[];
  required_services: RequiredService[];
  failover_enabled: boolean;
  failover_rank_by: FailoverRank;
  failover_minimize_reuse: boolean;
  failover_country_order: string;
  /** True for a seeded system entry: failover never applies to those. */
  system_entry: boolean;
}

type IPFamily = 'v4' | 'v6';
/** Node quality tier: 1 = T1 high value, 2 = T2 normal, 3 = T3 bad. */
type QualityTier = 1 | 2 | 3;

const QUALITY_TIER_OPTIONS: Array<{ tier: QualityTier; label: string }> = [
  { tier: 1, label: 'T1 高价值' },
  { tier: 2, label: 'T2 普通' },
  { tier: 3, label: 'T3 不可用' },
];

function csvTokens(value: string): string[] {
  return [
    ...new Set(
      value
        .split(/[,，\n]+/)
        .map((part) => part.trim())
        .filter(Boolean),
    ),
  ];
}

function parseSourceIds(value: string): number[] | null {
  const ids: number[] = [];
  for (const token of csvTokens(value)) {
    if (!/^\d+$/.test(token)) return null;
    const id = Number(token);
    if (!Number.isSafeInteger(id) || id <= 0) return null;
    ids.push(id);
  }
  return [...new Set(ids)];
}

function parseLatencyLimit(value: string): number | null {
  const trimmed = value.trim();
  if (!trimmed) return null;
  return Number(trimmed);
}

function isValidLatencyLimit(value: string): boolean {
  if (value.trim() === '') return true;
  const limit = parseLatencyLimit(value);
  return (
    limit !== null && Number.isInteger(limit) && limit >= 1 && limit <= 600000
  );
}

/**
 * The one mode rule: only these modes display, validate and send the filter.
 * Custom specify entries use the same filter to define their landing pool.
 */
function usesFilter(mode: EntryMode): boolean {
  return mode === 'random' || mode === 'sticky' || mode === 'specify';
}

// The form keeps every filter draft, including drafts hidden by the current
// mode. Base constraints therefore keep the filter fields loose; the filter
// sub-schema is the only place that rejects them, and only while the mode uses
// the filter.
const entryFormBaseSchema = z.object({
  name: z.string().trim().min(1, '请输入条目名称'),
  listen_host: z.string().trim().min(1, '请输入监听地址'),
  port: z
    .string()
    .trim()
    .regex(/^\d+$/, '端口必须是 1–65535 的整数')
    .refine((value) => {
      const port = Number(value);
      return Number.isInteger(port) && port >= 1 && port <= 65535;
    }, '端口必须是 1–65535 的整数'),
  enabled: z.boolean(),
  mode: z.enum(['random', 'sticky', 'specify', 'chain']),
  strategy: z.enum(['rotate', 'random', 'least_conn']),
  chain_id: z.string(),
  category_id: z.string(),
  countries: z.string(),
  exclude_countries: z.string(),
  protocols: z.string(),
  source_ids: z.string(),
  tags: z.string(),
  ip_families: z.array(z.string()),
  max_latency_ms: z.string(),
  quality_tiers: z.array(z.number()),
  required_services: z.array(z.string()),
  failover_enabled: z.boolean(),
  failover_rank_by: z.enum(['latency', 'country', 'quality']),
  failover_minimize_reuse: z.boolean(),
  failover_country_order: z.string(),
  system_entry: z.boolean(),
});

const filterDraftSchema = entryFormBaseSchema
  .pick({
    countries: true,
    exclude_countries: true,
    protocols: true,
    source_ids: true,
    tags: true,
    ip_families: true,
    max_latency_ms: true,
    quality_tiers: true,
    required_services: true,
  })
  .superRefine((value, ctx) => {
    if (parseSourceIds(value.source_ids) === null) {
      ctx.addIssue({
        code: 'custom',
        path: ['source_ids'],
        message: '来源 ID 必须是用逗号分隔的正整数',
      });
    }
    if (!isValidLatencyLimit(value.max_latency_ms)) {
      ctx.addIssue({
        code: 'custom',
        path: ['max_latency_ms'],
        message: '延迟上限必须是 1–600000 的整数（毫秒），留空表示不限制',
      });
    }
    if (!value.ip_families.every((family) => family === 'v4' || family === 'v6')) {
      ctx.addIssue({
        code: 'custom',
        path: ['ip_families'],
        message: '出口 IP 版本只能是 v4 或 v6',
      });
    }
    if (
      !value.quality_tiers.every(
        (tier) => tier === 1 || tier === 2 || tier === 3,
      )
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['quality_tiers'],
        message: '质量层级只能是 T1（1）、T2（2）或 T3（3），请重新勾选',
      });
    }
    if (
      !value.required_services.every((service) =>
        ['openai', 'anthropic', 'gemini', 'grok'].includes(service),
      )
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['required_services'],
        message:
          '必需服务只能是 OpenAI、Claude、Gemini 或 Grok，请重新勾选',
      });
    }
    const allowed = csvTokens(value.countries).map((code) => code.toUpperCase());
    for (const code of csvTokens(value.exclude_countries)) {
      if (code.length !== 2) {
        ctx.addIssue({
          code: 'custom',
          path: ['exclude_countries'],
          message: '排除国家/地区必须是用逗号分隔的两位国家代码',
        });
        return;
      }
      if (allowed.includes(code.toUpperCase())) {
        ctx.addIssue({
          code: 'custom',
          path: ['exclude_countries'],
          message: `${code.toUpperCase()} 同时出现在允许与排除列表里`,
        });
        return;
      }
    }
  });

const entryFormSchema = entryFormBaseSchema.superRefine((value, ctx) => {
  // Chain selection is required on its own terms, so it is checked before the
  // filter gate below can skip the rest of the validation.
  if (value.mode === 'chain' && !value.chain_id) {
    ctx.addIssue({
      code: 'custom',
      path: ['chain_id'],
      message: 'chain 模式必须选择一条链路',
    });
  }
  if (!usesFilter(value.mode)) return;
  const filter = filterDraftSchema.safeParse(value);
  if (!filter.success) {
    for (const issue of filter.error.issues) {
      ctx.addIssue({
        code: 'custom',
        path: issue.path,
        message: issue.message,
      });
    }
  }
  if (value.mode === 'specify' && !value.system_entry && value.failover_enabled) {
    const allowed = csvTokens(value.countries).map((code) => code.toUpperCase());
    const excluded = csvTokens(value.exclude_countries).map((code) =>
      code.toUpperCase(),
    );
    for (const raw of csvTokens(value.failover_country_order)) {
      if (!/^[A-Za-z]{2}$/.test(raw)) {
        ctx.addIssue({
          code: 'custom',
          path: ['failover_country_order'],
          message: '国家优先顺序必须是用逗号分隔的两位国家代码（例如 JP, HK）',
        });
        return;
      }
      const code = raw.toUpperCase();
      if (excluded.includes(code)) {
        ctx.addIssue({
          code: 'custom',
          path: ['failover_country_order'],
          message: `${code} 在排除国家列表里，不能出现在国家优先顺序中`,
        });
        return;
      }
      if (allowed.length > 0 && !allowed.includes(code)) {
        ctx.addIssue({
          code: 'custom',
          path: ['failover_country_order'],
          message: `${code} 不在允许的国家列表里，不能出现在国家优先顺序中`,
        });
        return;
      }
    }
  }
});

export interface EntryFormPreset {
  mode: EntryMode;
  chainId?: string;
  intent?: string;
}

function entryToFormValues(entry: Entry | null, preset?: EntryFormPreset): EntryFormValues {
  return {
    name: entry?.name ?? '',
    listen_host: entry?.listen_host ?? '127.0.0.1',
    port: entry ? String(entry.port) : '',
    enabled: entry?.enabled ?? true,
    mode: entry?.mode ?? preset?.mode ?? 'random',
    strategy: entry?.strategy ?? 'rotate',
    chain_id:
      entry?.chain_id != null
        ? String(entry.chain_id)
        : (preset?.chainId ?? ''),
    category_id:
      entry?.category_id != null ? String(entry.category_id) : '',
    countries: entry?.filter.countries.join(', ') ?? '',
    exclude_countries: (entry?.filter.exclude_countries ?? []).join(', '),
    protocols: entry?.filter.protocols.join(', ') ?? '',
    source_ids: entry?.filter.source_ids.join(', ') ?? '',
    tags: entry?.filter.tags.join(', ') ?? '',
    ip_families: entry?.filter.ip_families ?? [],
    max_latency_ms:
      entry?.filter.max_latency_ms != null
        ? String(entry.filter.max_latency_ms)
        : '',
    quality_tiers: entry?.filter.quality_tiers ?? [],
    required_services: (entry?.filter.required_services ??
      []) as RequiredService[],
    failover_enabled: entry?.failover != null,
    failover_rank_by: entry?.failover?.rank_by ?? 'latency',
    failover_minimize_reuse: entry?.failover?.minimize_reuse ?? false,
    failover_country_order: (entry?.failover?.country_order ?? []).join(', '),
    system_entry: Boolean(entry?.system_slot),
  };
}

function buildFilter(values: EntryFormValues): EntryFilter {
  return {
    countries: csvTokens(values.countries),
    exclude_countries: csvTokens(values.exclude_countries),
    protocols: csvTokens(values.protocols),
    source_ids: parseSourceIds(values.source_ids) ?? [],
    tags: csvTokens(values.tags),
    ip_families: values.ip_families as IPFamily[],
    max_latency_ms: parseLatencyLimit(values.max_latency_ms),
    quality_tiers: values.quality_tiers as QualityTier[],
    required_services: values.required_services as RequiredService[],
  };
}

/** Country-order tokens, normalized uppercase and deduped in first-seen order. */
function countryOrderTokens(value: string): string[] {
  return [
    ...new Set(csvTokens(value).map((code) => code.toUpperCase())),
  ];
}

function buildFailover(values: EntryFormValues): EntryFailover {
  const countryOrder = countryOrderTokens(values.failover_country_order);
  return {
    rank_by: values.failover_rank_by,
    minimize_reuse: values.failover_minimize_reuse,
    ...(countryOrder.length > 0 ? { country_order: countryOrder } : {}),
  };
}

/**
 * Failover only applies to a custom (non-system) specify entry. System slots
 * are seeded and never carry the policy; the server rejects it there too.
 */
function failoverApplies(values: EntryFormValues): boolean {
  return values.mode === 'specify' && !values.system_entry;
}

function buildCreate(values: EntryFormValues): EntryCreate {
  const payload: EntryCreate = {
    name: values.name.trim(),
    listen_host: values.listen_host.trim(),
    port: Number(values.port),
    enabled: values.enabled,
    mode: values.mode,
    category_id: values.category_id ? Number(values.category_id) : null,
  };
  if (values.mode === 'random') {
    payload.strategy = values.strategy;
  }
  if (usesFilter(values.mode)) {
    payload.filter = buildFilter(values);
  }
  if (values.mode === 'chain') {
    payload.chain_id = Number(values.chain_id);
  }
  if (failoverApplies(values) && values.failover_enabled) {
    payload.failover = buildFailover(values);
  }
  return payload;
}

function buildPatch(values: EntryFormValues, entry: Entry): EntryPatch {
  const patch: EntryPatch = {
    name: values.name.trim(),
    listen_host: values.listen_host.trim(),
    port: Number(values.port),
    enabled: values.enabled,
    mode: values.mode,
    strategy: values.mode === 'random' ? values.strategy : entry.strategy,
    filter: usesFilter(values.mode) ? buildFilter(values) : entry.filter,
    chain_id: values.mode === 'chain' ? Number(values.chain_id) : null,
    category_id: values.category_id ? Number(values.category_id) : null,
  };
  if (failoverApplies(values) && values.failover_enabled) {
    patch.failover = buildFailover(values);
  } else if (entry.failover != null) {
    // Omitted keeps the stored policy; an explicit null disables it. This
    // covers unchecking the box and switching away from specify.
    patch.failover = null;
  }
  return patch;
}

export interface EntryFormDialogProps {
  /** null = create; entry = edit that exact revision. */
  entry: Entry | null;
  /** Quick-create prefill from a chain row (`/ports?mode=chain&chain_id=...`). */
  preset?: EntryFormPreset;
  onClose: () => void;
  onSaved: (message: string) => void;
  onConflict: () => void;
}

export function EntryFormDialog({
  entry,
  preset,
  onClose,
  onSaved,
  onConflict,
}: EntryFormDialogProps) {
  const queryClient = useQueryClient();
  const idPrefix = useId();
  const titleId = `${idPrefix}-title`;
  const [values, setValues] = useState<EntryFormValues>(() =>
    entryToFormValues(entry, preset),
  );
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [serverError, setServerError] = useState<string | null>(null);
  const [conflict, setConflict] = useState(false);

  const chainsQuery = useQuery(chainsQueryOptions);
  const zonesQuery = useQuery(zonesQueryOptions);
  const categoriesQuery = useQuery(categoriesQueryOptions);

  const saveMutation = useMutation({
    mutationFn: (validated: EntryFormValues) =>
      entry
        ? patchEntry(entry.id, entry.revision, buildPatch(validated, entry))
        : createEntry(buildCreate(validated)),
    onSuccess: (saved) => {
      void queryClient.invalidateQueries({ queryKey: PORT_QUERY_KEYS.entries });
      onSaved(entry ? `条目「${saved.name}」已更新` : `条目「${saved.name}」已创建`);
      onClose();
    },
    onError: (error) => {
      if (isPreconditionFailure(error)) {
        setConflict(true);
        setServerError(preconditionMessage('条目', error));
        onConflict();
      } else {
        setServerError(apiErrorMessage(error));
      }
    },
  });

  const saving = saveMutation.isPending;
  const title = entry ? '编辑条目' : '新建条目';
  const chains = chainsQuery.data ?? [];
  const chainGroups = groupChainsByMode(chains);
  const zones = zonesQuery.data ?? [];
  const categories: EntryCategory[] = categoriesQuery.data ?? [];
  // The system category owns its port: the server refuses to move the entry
  // out, so the select is locked here instead of failing on save.
  const lockedCategory = categories.find(
    (category) => category.system && category.id === entry?.category_id,
  );

  function handleClose(): void {
    if (!saving) onClose();
  }

  useEscapeKey(handleClose, !saving);

  function update<K extends keyof EntryFormValues>(
    key: K,
    value: EntryFormValues[K],
  ): void {
    setValues((prev) => ({ ...prev, [key]: value }));
    setFieldErrors((prev) => {
      if (!(key in prev)) return prev;
      const next = { ...prev };
      delete next[key];
      return next;
    });
  }

  function addCountry(code: string): void {
    const next = csvTokens(values.countries);
    if (!next.includes(code)) next.push(code);
    update('countries', next.join(', '));
  }

  function toggleFamily(family: IPFamily): void {
    const next = values.ip_families.includes(family)
      ? values.ip_families.filter((item) => item !== family)
      : [...values.ip_families, family];
    update('ip_families', next);
  }

  function toggleQualityTier(tier: number): void {
    const next = values.quality_tiers.includes(tier)
      ? values.quality_tiers.filter((item) => item !== tier)
      : [...values.quality_tiers, tier];
    update('quality_tiers', next);
  }

  function toggleService(service: string): void {
    const next = values.required_services.includes(service as RequiredService)
      ? values.required_services.filter((item) => item !== service)
      : [...values.required_services, service as RequiredService];
    update('required_services', next);
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    setServerError(null);
    setConflict(false);
    setFieldErrors({});
    const parsed = entryFormSchema.safeParse(values);
    if (!parsed.success) {
      const next: Record<string, string> = {};
      for (const issue of parsed.error.issues) {
        const key = issue.path[0];
        if (typeof key === 'string' && !next[key]) {
          next[key] = issue.message;
        }
      }
      setFieldErrors(next);
      return;
    }
    // required_services stays a loose string[] in the draft schema so the
    // custom message above can fire; the values are validated before submit.
    saveMutation.mutate(parsed.data as EntryFormValues);
  }

  const showFilter = usesFilter(values.mode);
  const showFailover = failoverApplies(values);
  // A persisted tier this build does not know is still rendered as its own
  // checkbox, so the validation error below has a way out: the draft can be
  // corrected instead of the entry becoming unsavable.
  const qualityTierChoices: Array<{ tier: number; label: string }> = [
    ...QUALITY_TIER_OPTIONS,
    ...values.quality_tiers
      .filter(
        (tier) => !QUALITY_TIER_OPTIONS.some((option) => option.tier === tier),
      )
      .map((tier) => ({ tier, label: `T${tier}（未知层级）` })),
  ];
  // Same escape hatch for services: grok or another unknown persisted value is
  // rendered as its own checkbox so it can be cleared instead of stuck.
  const serviceChoices: Array<{ value: string; label: string }> = [
    ...REQUIRED_SERVICE_OPTIONS,
    ...values.required_services
      .filter(
        (service) =>
          !REQUIRED_SERVICE_OPTIONS.some((option) => option.value === service),
      )
      .map((service) => ({
        value: service,
        label: REQUIRED_SERVICE_LABELS[service] ?? service,
      })),
  ];
  const allowedCountryCodes = csvTokens(values.countries).map((code) =>
    code.toUpperCase(),
  );
  const excludedCountryCodes = csvTokens(values.exclude_countries).map((code) =>
    code.toUpperCase(),
  );
  const countryOrderHint = [
    '按顺序优先，逗号分隔，重复项会去重，顺序保留。',
    allowedCountryCodes.length > 0
      ? `只允许填当前允许的国家：${allowedCountryCodes.join(', ')}。`
      : '未设置允许国家时可填任意未被排除的国家。',
    excludedCountryCodes.length > 0
      ? `排除国家不能填：${excludedCountryCodes.join(', ')}。`
      : '',
  ].join('');
  const latencyLimit = parseLatencyLimit(values.max_latency_ms);
  const hasLatencyLimit =
    isValidLatencyLimit(values.max_latency_ms) && latencyLimit != null;

  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center overflow-y-auto bg-text/30 p-4 sm:p-8">
      <div
        className="absolute inset-0"
        aria-hidden="true"
        onClick={handleClose}
      />
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="relative z-10 my-auto w-full max-w-2xl rounded-lg border border-border bg-surface shadow-xl"
      >
        <header className="flex items-center justify-between border-b border-border px-5 py-3">
          <h2 id={titleId} className="text-lg font-semibold">
            {title}
          </h2>
          <Button
            variant="ghost"
            onClick={handleClose}
            disabled={saving}
            aria-label={`关闭${title}`}
          >
            关闭
          </Button>
        </header>
        <form onSubmit={handleSubmit} noValidate className="space-y-4 p-5">
          <fieldset className="space-y-3">
            <legend className="text-sm font-semibold">基本信息</legend>
            <div>
              <label htmlFor={`${idPrefix}-name`} className={LABEL_CLASS}>
                名称
              </label>
              <input
                id={`${idPrefix}-name`}
                name="name"
                type="text"
                value={values.name}
                onChange={(event) => update('name', event.target.value)}
                aria-invalid={fieldErrors.name ? true : undefined}
                aria-describedby={
                  fieldErrors.name ? `${idPrefix}-name-error` : undefined
                }
                className={`${INPUT_CLASS} mt-1`}
                placeholder="例如：香港入口"
                autoComplete="off"
              />
              {fieldErrors.name ? (
                <p
                  id={`${idPrefix}-name-error`}
                  className="mt-1 text-xs text-danger"
                >
                  {fieldErrors.name}
                </p>
              ) : null}
            </div>
            <div>
              <label htmlFor={`${idPrefix}-category`} className={LABEL_CLASS}>
                分类
              </label>
              <select
                id={`${idPrefix}-category`}
                name="category_id"
                value={values.category_id}
                onChange={(event) => update('category_id', event.target.value)}
                className={`${INPUT_CLASS} mt-1`}
                disabled={lockedCategory != null || categoriesQuery.isPending}
              >
                <option value="">未分类</option>
                {categories.map((category) => (
                  <option key={category.id} value={String(category.id)}>
                    {category.system
                      ? `${category.name}（系统）`
                      : category.name}
                  </option>
                ))}
              </select>
              {lockedCategory ? (
                <p className="mt-1 text-xs text-text-muted">
                  系统类别下的端口不能移到别的分类；需要停用请取消勾选「启用该条目」。
                </p>
              ) : null}
            </div>
            <div className="grid gap-3 sm:grid-cols-[1fr_9rem]">
              <div>
                <label htmlFor={`${idPrefix}-host`} className={LABEL_CLASS}>
                  监听地址
                </label>
                <input
                  id={`${idPrefix}-host`}
                  name="listen_host"
                  type="text"
                  value={values.listen_host}
                  onChange={(event) =>
                    update('listen_host', event.target.value)
                  }
                  aria-invalid={fieldErrors.listen_host ? true : undefined}
                  aria-describedby={
                    fieldErrors.listen_host
                      ? `${idPrefix}-host-error`
                      : undefined
                  }
                  className={`${INPUT_CLASS} mt-1 font-mono`}
                  placeholder="127.0.0.1"
                  autoComplete="off"
                />
                {fieldErrors.listen_host ? (
                  <p
                    id={`${idPrefix}-host-error`}
                    className="mt-1 text-xs text-danger"
                  >
                    {fieldErrors.listen_host}
                  </p>
                ) : null}
              </div>
              <div>
                <label htmlFor={`${idPrefix}-port`} className={LABEL_CLASS}>
                  端口
                </label>
                <input
                  id={`${idPrefix}-port`}
                  name="port"
                  type="number"
                  min={1}
                  max={65535}
                  step={1}
                  value={values.port}
                  onChange={(event) => update('port', event.target.value)}
                  aria-invalid={fieldErrors.port ? true : undefined}
                  aria-describedby={
                    fieldErrors.port ? `${idPrefix}-port-error` : undefined
                  }
                  className={`${INPUT_CLASS} mt-1 font-mono`}
                  placeholder="1080"
                />
                {fieldErrors.port ? (
                  <p
                    id={`${idPrefix}-port-error`}
                    className="mt-1 text-xs text-danger"
                  >
                    {fieldErrors.port}
                  </p>
                ) : null}
              </div>
            </div>
            <label className="flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                checked={values.enabled}
                onChange={(event) => update('enabled', event.target.checked)}
                className="h-4 w-4 accent-primary"
              />
              启用该条目
            </label>
          </fieldset>

          <fieldset className="space-y-3 rounded-md border border-border p-4">
            <legend className="px-1 text-sm font-semibold">运行模式</legend>
            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label htmlFor={`${idPrefix}-mode`} className={LABEL_CLASS}>
                  模式
                </label>
                <select
                  id={`${idPrefix}-mode`}
                  name="mode"
                  value={values.mode}
                  onChange={(event) =>
                    update('mode', event.target.value as EntryMode)
                  }
                  className={`${INPUT_CLASS} mt-1`}
                >
                  {ENTRY_MODE_OPTIONS.map((option) => (
                    <option key={option.value} value={option.value}>
                      {option.value} — {option.label}
                    </option>
                  ))}
                </select>
              </div>
              {values.mode === 'random' ? (
                <div>
                  <label
                    htmlFor={`${idPrefix}-strategy`}
                    className={LABEL_CLASS}
                  >
                    策略
                  </label>
                  <select
                    id={`${idPrefix}-strategy`}
                    name="strategy"
                    value={values.strategy}
                    onChange={(event) =>
                      update('strategy', event.target.value as EntryStrategy)
                    }
                    className={`${INPUT_CLASS} mt-1`}
                  >
                    {STRATEGY_OPTIONS.map((option) => (
                      <option key={option.value} value={option.value}>
                        {option.label}
                      </option>
                    ))}
                  </select>
                </div>
              ) : null}
              {values.mode === 'chain' ? (
                <div>
                  <label htmlFor={`${idPrefix}-chain`} className={LABEL_CLASS}>
                    链路
                  </label>
                  <select
                    id={`${idPrefix}-chain`}
                    name="chain_id"
                    value={values.chain_id}
                    onChange={(event) =>
                      update('chain_id', event.target.value)
                    }
                    aria-invalid={fieldErrors.chain_id ? true : undefined}
                    aria-describedby={
                      fieldErrors.chain_id
                        ? `${idPrefix}-chain-error`
                        : undefined
                    }
                    className={`${INPUT_CLASS} mt-1`}
                    disabled={chainsQuery.isPending}
                  >
                    <option value="">
                      {chainsQuery.isPending ? '加载中…' : '请选择链路'}
                    </option>
                    {chainGroups.map((group) => (
                      <optgroup key={group.mode} label={group.label}>
                        {group.chains.map((chain) => (
                          <option key={chain.id} value={String(chain.id)}>
                            {chainOptionLabel(chain)}
                          </option>
                        ))}
                      </optgroup>
                    ))}
                  </select>
                  {fieldErrors.chain_id ? (
                    <p
                      id={`${idPrefix}-chain-error`}
                      className="mt-1 text-xs text-danger"
                    >
                      {fieldErrors.chain_id}
                    </p>
                  ) : null}
                  {chainsQuery.isError ? (
                    <p className="mt-1 text-xs text-danger">
                      链路列表加载失败：{apiErrorMessage(chainsQuery.error)}
                    </p>
                  ) : null}
                  {chainsQuery.isSuccess && chains.length === 0 ? (
                    <p className="mt-1 text-xs text-text-muted">
                      暂无可选链路，请先创建链路。
                    </p>
                  ) : null}
                  {preset?.mode === 'chain' && preset.chainId ? (
                    <p role="status" className="mt-1 text-xs text-info">
                      已从链路快捷流程预填链路 #{preset.chainId}
                      {preset.intent === 'fastest'
                        ? '（整路径自动 · 最快代理）'
                        : preset.intent === 'landing'
                          ? '（节点链路优化 · 落地固定）'
                          : ''}
                      ，请补充名称与端口；条目默认可匿名使用。
                    </p>
                  ) : null}
                </div>
              ) : null}
            </div>
            <p className="text-xs text-text-muted">
              {ENTRY_MODE_HINTS[values.mode]}
            </p>
          </fieldset>

          {showFilter ? (
            <fieldset className="space-y-3 rounded-md border border-border p-4">
              <legend className="px-1 text-sm font-semibold">候选过滤</legend>
              <p className="text-xs text-text-muted">
                留空表示不过滤；多个值用逗号分隔。specify 模式下这些条件同样决定合格落地池与自动换绑候选。
              </p>
              <div className="grid gap-3 sm:grid-cols-2">
                <div>
                  <label
                    htmlFor={`${idPrefix}-countries`}
                    className={LABEL_CLASS}
                  >
                    国家/地区
                  </label>
                  <input
                    id={`${idPrefix}-countries`}
                    name="countries"
                    type="text"
                    list={`${idPrefix}-zone-countries`}
                    value={values.countries}
                    onChange={(event) =>
                      update('countries', event.target.value)
                    }
                    className={`${INPUT_CLASS} mt-1`}
                    placeholder="例如：JP, HK"
                    autoComplete="off"
                  />
                </div>
                <div>
                  <label
                    htmlFor={`${idPrefix}-exclude-countries`}
                    className={LABEL_CLASS}
                  >
                    排除国家/地区
                  </label>
                  <input
                    id={`${idPrefix}-exclude-countries`}
                    name="exclude_countries"
                    type="text"
                    value={values.exclude_countries}
                    onChange={(event) =>
                      update('exclude_countries', event.target.value)
                    }
                    aria-invalid={
                      fieldErrors.exclude_countries ? true : undefined
                    }
                    aria-describedby={
                      fieldErrors.exclude_countries
                        ? `${idPrefix}-exclude-countries-error`
                        : `${idPrefix}-exclude-countries-hint`
                    }
                    className={`${INPUT_CLASS} mt-1`}
                    placeholder="例如：HK, SG"
                    autoComplete="off"
                  />
                  {fieldErrors.exclude_countries ? (
                    <p
                      id={`${idPrefix}-exclude-countries-error`}
                      className="mt-1 text-xs text-danger"
                    >
                      {fieldErrors.exclude_countries}
                    </p>
                  ) : (
                    <p
                      id={`${idPrefix}-exclude-countries-hint`}
                      className="mt-1 text-xs text-text-muted"
                    >
                      命中的节点会被剔除；地区未知的节点不会被排除（「其它地区」口靠这一条收口）。
                    </p>
                  )}
                </div>
                <div>
                  <label
                    htmlFor={`${idPrefix}-protocols`}
                    className={LABEL_CLASS}
                  >
                    协议
                  </label>
                  <input
                    id={`${idPrefix}-protocols`}
                    name="protocols"
                    type="text"
                    value={values.protocols}
                    onChange={(event) =>
                      update('protocols', event.target.value)
                    }
                    className={`${INPUT_CLASS} mt-1`}
                    placeholder="例如：vmess, trojan"
                    autoComplete="off"
                  />
                </div>
                <div>
                  <label
                    htmlFor={`${idPrefix}-sources`}
                    className={LABEL_CLASS}
                  >
                    来源 ID
                  </label>
                  <input
                    id={`${idPrefix}-sources`}
                    name="source_ids"
                    type="text"
                    inputMode="numeric"
                    value={values.source_ids}
                    onChange={(event) =>
                      update('source_ids', event.target.value)
                    }
                    aria-invalid={fieldErrors.source_ids ? true : undefined}
                    aria-describedby={
                      fieldErrors.source_ids
                        ? `${idPrefix}-sources-error`
                        : undefined
                    }
                    className={`${INPUT_CLASS} mt-1 font-mono`}
                    placeholder="例如：1, 2"
                    autoComplete="off"
                  />
                  {fieldErrors.source_ids ? (
                    <p
                      id={`${idPrefix}-sources-error`}
                      className="mt-1 text-xs text-danger"
                    >
                      {fieldErrors.source_ids}
                    </p>
                  ) : null}
                </div>
                <div>
                  <label
                    htmlFor={`${idPrefix}-max-latency`}
                    className={LABEL_CLASS}
                  >
                    延迟上限（ms）
                  </label>
                  <input
                    id={`${idPrefix}-max-latency`}
                    name="max_latency_ms"
                    type="number"
                    min={1}
                    max={600000}
                    step={1}
                    value={values.max_latency_ms}
                    onChange={(event) =>
                      update('max_latency_ms', event.target.value)
                    }
                    aria-invalid={fieldErrors.max_latency_ms ? true : undefined}
                    aria-describedby={
                      fieldErrors.max_latency_ms
                        ? `${idPrefix}-max-latency-error`
                        : `${idPrefix}-max-latency-hint`
                    }
                    className={`${INPUT_CLASS} mt-1 font-mono`}
                    placeholder="例如：500"
                  />
                  {fieldErrors.max_latency_ms ? (
                    <p
                      id={`${idPrefix}-max-latency-error`}
                      className="mt-1 text-xs text-danger"
                    >
                      {fieldErrors.max_latency_ms}
                    </p>
                  ) : (
                    <p
                      id={`${idPrefix}-max-latency-hint`}
                      className="mt-1 text-xs text-text-muted"
                    >
                      只纳入最近一次测速不高于该值的节点（未测速的节点不计入）；留空不限制。
                    </p>
                  )}
                </div>
                <div>
                  <span className={LABEL_CLASS}>出口 IP 版本</span>
                  <div className="mt-1 flex flex-wrap items-center gap-4">
                    {(['v4', 'v6'] as const).map((family) => (
                      <label
                        key={family}
                        className="flex items-center gap-2 text-sm"
                      >
                        <input
                          type="checkbox"
                          checked={values.ip_families.includes(family)}
                          onChange={() => toggleFamily(family)}
                          aria-label={
                            family === 'v4' ? '只纳入 IPv4 出口' : '只纳入 IPv6 出口'
                          }
                          className="h-4 w-4 accent-primary"
                        />
                        {family === 'v4' ? 'IPv4（v4）' : 'IPv6（v6）'}
                      </label>
                    ))}
                  </div>
                  {fieldErrors.ip_families ? (
                    <p className="mt-1 text-xs text-danger">
                      {fieldErrors.ip_families}
                    </p>
                  ) : (
                    <p className="mt-1 text-xs text-text-muted">
                      都不勾表示不限。只勾 IPv4 会剔除走 IPv6 出口的节点（有些程序用不了 IPv6）；勾选后未测出出口 IP 的节点也不计入。
                    </p>
                  )}
                </div>
                <div>
                  <span className={LABEL_CLASS}>质量层级</span>
                  <div className="mt-1 flex flex-wrap items-center gap-4">
                    {qualityTierChoices.map(({ tier, label }) => (
                      <label
                        key={tier}
                        className="flex items-center gap-2 text-sm"
                      >
                        <input
                          type="checkbox"
                          checked={values.quality_tiers.includes(tier)}
                          onChange={() => toggleQualityTier(tier)}
                          aria-label={`只纳入${label}节点`}
                          className="h-4 w-4 accent-primary"
                        />
                        {label}
                      </label>
                    ))}
                  </div>
                  {fieldErrors.quality_tiers ? (
                    <p className="mt-1 text-xs text-danger">
                      {fieldErrors.quality_tiers}
                    </p>
                  ) : (
                    <p className="mt-1 text-xs text-text-muted">
                      都不勾表示不限。按节点的质量评估层级筛选，未评估过质量的节点不计入（系统「高质量 T1」口就是只勾 T1）。
                    </p>
                  )}
                </div>
                <div className="sm:col-span-2">
                  <span className={LABEL_CLASS}>必需服务</span>
                  <div className="mt-1 flex flex-wrap items-center gap-4">
                    {serviceChoices.map(({ value, label }) => (
                      <label
                        key={value}
                        className="flex items-center gap-2 text-sm"
                      >
                        <input
                          type="checkbox"
                          checked={values.required_services.includes(
                            value as RequiredService,
                          )}
                          onChange={() => toggleService(value)}
                          className="h-4 w-4 accent-primary"
                        />
                        {label}
                      </label>
                    ))}
                  </div>
                  {fieldErrors.required_services ? (
                    <p className="mt-1 text-xs text-danger">
                      {fieldErrors.required_services}
                    </p>
                  ) : (
                    <p className="mt-1 text-xs text-text-muted">
                      全部通过才合格；未勾选不参与。检测只证明对应 API 入口可达，不代表账号有模型权限或额度；出口 IP 或生效国家变化后旧检测立即失效。
                    </p>
                  )}
                </div>
                <div>
                  <label htmlFor={`${idPrefix}-tags`} className={LABEL_CLASS}>
                    标签
                  </label>
                  <input
                    id={`${idPrefix}-tags`}
                    name="tags"
                    type="text"
                    value={values.tags}
                    onChange={(event) => update('tags', event.target.value)}
                    className={`${INPUT_CLASS} mt-1`}
                    placeholder="例如：hk, iptv"
                    autoComplete="off"
                  />
                </div>
              </div>

              {zones.length > 0 ? (
                <>
                  <datalist id={`${idPrefix}-zone-countries`}>
                    {zones.map((zone) => (
                      <option key={zone.country} value={zone.country}>
                        {zone.zone}
                      </option>
                    ))}
                  </datalist>
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="text-xs text-text-muted">
                      国家分区快捷添加：
                    </span>
                    {zones.map((zone) => (
                      <button
                        key={zone.country}
                        type="button"
                        onClick={() => addCountry(zone.country)}
                        aria-label={`添加国家 ${zone.country}（${zone.zone}）`}
                        className="rounded-full border border-border bg-surface-muted px-2 py-0.5 text-xs hover:border-primary"
                      >
                        {zone.country} · {zone.zone}
                      </button>
                    ))}
                  </div>
                  <details className="text-xs text-text-muted">
                    <summary className="cursor-pointer">
                      国家分区摘要（{zones.length}）
                    </summary>
                    <ul className="mt-1 grid gap-1 sm:grid-cols-2">
                      {zones.map((zone) => (
                        <li key={zone.country}>
                          {zone.country} → {zone.zone}
                        </li>
                      ))}
                    </ul>
                  </details>
                </>
              ) : zonesQuery.isError ? (
                <p className="text-xs text-text-muted">
                  国家分区加载失败（不影响手动输入国家代码）。
                </p>
              ) : null}
            </fieldset>
          ) : null}

          {showFailover ? (
            <fieldset className="space-y-3 rounded-md border border-border p-4">
              <legend className="px-1 text-sm font-semibold">自动换绑</legend>
              <label className="flex items-center gap-2 text-sm">
                <input
                  type="checkbox"
                  checked={values.failover_enabled}
                  onChange={(event) =>
                    update('failover_enabled', event.target.checked)
                  }
                  className="h-4 w-4 accent-primary"
                />
                账号异常自动换绑
              </label>
              <p className="text-xs text-text-muted">
                新绑定/替补需 ≤ max_latency_ms；已绑定延迟 ≥ 2× 阈值才换绑；未设置延迟门槛时不因延迟换绑；未启用时旧 specify 账号严格固定。
              </p>
              {values.failover_enabled ? (
                <>
                  <fieldset className="space-y-1.5">
                    <legend className={LABEL_CLASS}>替补排序方式</legend>
                    <div className="flex flex-wrap items-center gap-4">
                      {FAILOVER_RANK_OPTIONS.map((option) => (
                        <label
                          key={option.value}
                          className="flex items-center gap-2 text-sm"
                        >
                          <input
                            type="radio"
                            name={`${idPrefix}-failover-rank`}
                            value={option.value}
                            checked={values.failover_rank_by === option.value}
                            onChange={() =>
                              update('failover_rank_by', option.value)
                            }
                            className="h-4 w-4 accent-primary"
                          />
                          {option.label}
                        </label>
                      ))}
                    </div>
                    <p className="text-xs text-text-muted">
                      {FAILOVER_RANK_OPTIONS.find(
                        (option) => option.value === values.failover_rank_by,
                      )?.hint ?? '只使用一个主排序。'}
                      每个端口只选一个主排序。
                    </p>
                  </fieldset>
                  <label className="flex items-center gap-2 text-sm">
                    <input
                      type="checkbox"
                      checked={values.failover_minimize_reuse}
                      onChange={(event) =>
                        update('failover_minimize_reuse', event.target.checked)
                      }
                      className="h-4 w-4 accent-primary"
                    />
                    尽量分散出口 IP（最低重复率）
                  </label>
                  <p className="text-xs text-text-muted">
                    开启后优先占用本端口已绑定账号最少的出口，再用主排序；只在分配和自动替补时生效，不会立刻搬动正常账号。手动选已有出口时仍可保存。
                  </p>
                  <div>
                    <label
                      htmlFor={`${idPrefix}-failover-country-order`}
                      className={LABEL_CLASS}
                    >
                      国家优先顺序（可选）
                    </label>
                    <input
                      id={`${idPrefix}-failover-country-order`}
                      name="failover_country_order"
                      type="text"
                      value={values.failover_country_order}
                      onChange={(event) =>
                        update('failover_country_order', event.target.value)
                      }
                      aria-invalid={
                        fieldErrors.failover_country_order ? true : undefined
                      }
                      aria-describedby={
                        fieldErrors.failover_country_order
                          ? `${idPrefix}-failover-country-order-error`
                          : `${idPrefix}-failover-country-order-hint`
                      }
                      className={`${INPUT_CLASS} mt-1 font-mono`}
                      placeholder="例如：JP, HK, SG"
                      autoComplete="off"
                    />
                    {fieldErrors.failover_country_order ? (
                      <p
                        id={`${idPrefix}-failover-country-order-error`}
                        className="mt-1 text-xs text-danger"
                      >
                        {fieldErrors.failover_country_order}
                      </p>
                    ) : (
                      <p
                        id={`${idPrefix}-failover-country-order-hint`}
                        className="mt-1 text-xs text-text-muted"
                      >
                        {countryOrderHint}
                      </p>
                    )}
                  </div>
                  {hasLatencyLimit ? (
                    <p className="text-xs text-text-muted">
                      当前触发线：候选 ≤ {latencyLimit} ms；已绑定账号延迟 ≥{' '}
                      {latencyLimit * 2} ms 时换绑。
                    </p>
                  ) : (
                    <p className="text-xs text-text-muted">
                      未设置延迟门槛：不因延迟换绑，仍处理路径不可用或硬条件不满足。
                    </p>
                  )}
                </>
              ) : (
                <p className="text-xs text-text-muted">
                  当前未启用：specify 账号严格固定；开启后可在此设置排序与分散策略。
                </p>
              )}
            </fieldset>
          ) : null}

          {serverError ? (
            <div className="space-y-1">
              <ErrorBanner message={serverError} />
              {conflict ? (
                <p className="text-xs text-text-muted">
                  请关闭对话框后重新打开编辑，以基于最新 revision 修改。
                </p>
              ) : null}
            </div>
          ) : null}

          <div className="flex justify-end gap-2 border-t border-border pt-4">
            <Button onClick={handleClose} disabled={saving}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={saving}>
              {saving ? '保存中…' : '保存'}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
