import { useId, useMemo, useState, type FormEvent } from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import {
  Badge,
  Button,
  Dialog,
  FormField,
  Input,
  Select,
  StatusBadge,
  Textarea,
} from '@proxy-pool/ui';
import {
  chainNodesQueryOptions,
  chainsQueryOptions,
  createChain,
  describeError,
  isPreconditionFailed,
  patchChain,
  preconditionMessage,
  type Chain,
  type ChainCreate,
  type ChainFilter,
  type ChainMode,
  type ChainNode,
  type ChainPatch,
} from './api';

interface ChainFormDialogProps {
  /** null = create; chain = edit that exact revision. */
  chain: Chain | null;
  /** Mode preselected when creating from a tab / deep link. */
  initialMode?: ChainMode;
  /** Landing node preselected from `/chains?mode=node&landing_node_key=...`. */
  initialLandingNodeKey?: string;
  onClose: () => void;
  onSaved: (chain: Chain) => void;
  onConflict: () => void;
}

interface FormValues {
  name: string;
  enabled: boolean;
  mode: ChainMode;
  landingNodeKey: string;
  landingSearch: string;
  hopsText: string;
  countries: string;
  protocols: string;
  sourceIds: string;
  tags: string;
  minHops: string;
  maxHops: string;
  candidateLimit: string;
  probeUrl: string;
}

const HEALTH_LABELS: Record<string, string> = {
  unknown: '未知',
  healthy: '健康',
  degraded: '降级',
  down: '不可用',
};

const NODE_CHAIN_BUDGET = 4096;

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

function parseInteger(
  raw: string,
  label: string,
  min: number,
  max: number,
): number {
  const text = raw.trim();
  if (!/^-?\d+$/.test(text)) {
    throw new Error(`${label}必须是整数`);
  }
  const value = Number(text);
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`${label}必须在 ${min}–${max} 之间`);
  }
  return value;
}

function isHttpUrl(value: string): boolean {
  try {
    const url = new URL(value);
    return url.protocol === 'http:' || url.protocol === 'https:';
  } catch {
    return false;
  }
}

function chainToFormValues(chain: Chain | null, initialMode?: ChainMode): FormValues {
  const filter = chain?.filter;
  return {
    name: chain?.name ?? '',
    enabled: chain?.enabled ?? true,
    mode: chain?.mode ?? initialMode ?? 'fixed',
    landingNodeKey: chain?.landing_node_key ?? '',
    landingSearch: '',
    hopsText: (chain?.hops ?? []).join(', '),
    countries: filter?.countries.join(', ') ?? '',
    protocols: filter?.protocols.join(', ') ?? '',
    sourceIds: filter?.source_ids.join(', ') ?? '',
    tags: filter?.tags.join(', ') ?? '',
    minHops: String(chain?.min_hops ?? 1),
    maxHops: String(chain?.max_hops ?? 2),
    candidateLimit: String(chain?.candidate_limit ?? 8),
    probeUrl: chain?.probe_url ?? '',
  };
}

export function ChainFormDialog({
  chain,
  initialMode,
  initialLandingNodeKey,
  onClose,
  onSaved,
  onConflict,
}: ChainFormDialogProps) {
  const idPrefix = useId();
  const isEdit = chain !== null;
  const [values, setValues] = useState<FormValues>(() => ({
    ...chainToFormValues(chain, initialMode),
    ...(chain === null && initialMode === 'node' && initialLandingNodeKey
      ? { landingNodeKey: initialLandingNodeKey }
      : {}),
  }));
  const [formError, setFormError] = useState<string | null>(null);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});

  const nodesQuery = useQuery({
    ...chainNodesQueryOptions,
    enabled: values.mode === 'node',
  });
  const chainsQuery = useQuery(chainsQueryOptions);
  const nodes = useMemo(() => nodesQuery.data ?? [], [nodesQuery.data]);

  const baseBudgetUsed = useMemo(() => {
    const chains = chainsQuery.data ?? [];
    return chains
      .filter(
        (item) =>
          item.mode === 'node' &&
          item.enabled &&
          (chain === null || item.id !== chain.id),
      )
      .reduce(
        (sum, item) =>
          sum + (item.candidate_limit ?? 8) * (item.max_hops ?? 2),
        0,
      );
  }, [chainsQuery.data, chain]);

  type SavePayload =
    | { kind: 'create'; body: ChainCreate }
    | { kind: 'patch'; body: ChainPatch };

  const saveMutation = useMutation({
    mutationFn: (payload: SavePayload) => {
      if (payload.kind === 'patch') {
        if (!chain) throw new Error('missing chain for patch');
        return patchChain(chain.id, chain.revision, payload.body);
      }
      return createChain(payload.body);
    },
    onSuccess: (saved) => {
      onSaved(saved);
      onClose();
    },
    onError: (error) => {
      if (isPreconditionFailed(error)) {
        setFormError(preconditionMessage('链路', error));
        onConflict();
      } else {
        setFormError(describeError(error));
      }
    },
  });

  const saving = saveMutation.isPending;
  const title = isEdit ? '编辑链路' : '新建链路';

  function update<K extends keyof FormValues>(key: K, value: FormValues[K]): void {
    setValues((prev) => ({ ...prev, [key]: value }));
    setFieldErrors((prev) => {
      if (!(key in prev)) return prev;
      const next = { ...prev };
      delete next[key];
      return next;
    });
  }

  function handleClose(): void {
    if (!saving) onClose();
  }

  function validate(): {
    name: string;
    enabled: boolean;
    mode: ChainMode;
    landingNodeKey?: string;
    hops?: string[];
    filter?: ChainFilter;
    min_hops?: number;
    max_hops?: number;
    candidate_limit?: number;
    probe_url?: string;
  } {
    const nextErrors: Record<string, string> = {};
    const name = values.name.trim();
    if (!name) nextErrors.name = '请输入链路名称';

    if (isEdit && chain) {
      const wasNode = (chain.mode ?? 'fixed') === 'node';
      const willBeNode = values.mode === 'node';
      if (wasNode !== willBeNode) {
        nextErrors.mode = 'node 链模式不可转换，需更换语义或落地请新建链路';
      }
    }

    if (values.mode === 'fixed') {
      const hops = csvTokens(values.hopsText);
      if (hops.length < 1 || hops.length > 4) {
        nextErrors.hopsText = '固定链路需要 1–4 个节点，多个 node_key 用逗号或换行分隔';
      } else if (new Set(hops).size !== hops.length) {
        nextErrors.hopsText = '节点不能重复';
      }
      if (Object.keys(nextErrors).length > 0) {
        setFieldErrors(nextErrors);
        throw new Error('validation');
      }
      return { name, enabled: values.enabled, mode: 'fixed', hops };
    }

    const isNode = values.mode === 'node';
    let landingNodeKey: string | undefined;
    if (isNode) {
      if (isEdit && chain) {
        landingNodeKey = chain.landing_node_key ?? '';
        if (!landingNodeKey) {
          nextErrors.landingNodeKey = '该 node 链缺少落地节点，请新建链路';
        }
      } else {
        landingNodeKey = values.landingNodeKey.trim();
        if (!landingNodeKey) {
          nextErrors.landingNodeKey = '请选择落地节点（必填）';
        } else if (nodesQuery.isError) {
          nextErrors.landingNodeKey = '节点列表加载失败，无法校验落地节点，请重试';
        } else if (nodesQuery.isSuccess) {
          const selected = nodes.find((node) => node.key === landingNodeKey);
          if (!selected) {
            nextErrors.landingNodeKey = '落地节点不存在，请重新选择';
          } else if (selected.disabled) {
            nextErrors.landingNodeKey = '落地节点已停用，不可选择';
          }
        }
      }
    }

    const sourceIds = parseSourceIds(values.sourceIds);
    if (sourceIds === null) {
      nextErrors.sourceIds = '来源 ID 必须是用逗号分隔的正整数';
    }
    let minHops = 1;
    let maxHops = 2;
    let candidateLimit = 8;
    try {
      minHops = parseInteger(values.minHops, '最少跳数', 1, 4);
      maxHops = parseInteger(values.maxHops, '最多跳数', 1, 4);
      candidateLimit = parseInteger(
        values.candidateLimit,
        '候选数上限',
        2,
        isNode ? 16 : 32,
      );
      if (minHops > maxHops) {
        nextErrors.maxHops = '最多跳数不能小于最少跳数';
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (message.includes('最少跳数')) nextErrors.minHops = message;
      else if (message.includes('最多跳数')) nextErrors.maxHops = message;
      else nextErrors.candidateLimit = message;
    }
    const probeUrl = values.probeUrl.trim();
    if (probeUrl && !isHttpUrl(probeUrl)) {
      nextErrors.probeUrl = '探测 URL 必须是 http 或 https 地址';
    }
    if (Object.keys(nextErrors).length > 0) {
      setFieldErrors(nextErrors);
      throw new Error('validation');
    }
    return {
      name,
      enabled: values.enabled,
      mode: isNode ? 'node' : 'auto',
      ...(isNode ? { landingNodeKey } : {}),
      filter: {
        countries: csvTokens(values.countries),
        protocols: csvTokens(values.protocols),
        source_ids: sourceIds ?? [],
        tags: csvTokens(values.tags),
      },
      min_hops: minHops,
      max_hops: maxHops,
      candidate_limit: candidateLimit,
      probe_url: probeUrl,
    };
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    setFormError(null);
    setFieldErrors({});
    let validated: ReturnType<typeof validate>;
    try {
      validated = validate();
    } catch {
      return;
    }
    if (chain) {
      const patch: ChainPatch = {
        name: validated.name,
        enabled: validated.enabled,
        mode: validated.mode,
      };
      if (validated.mode === 'fixed') {
        patch.hops = validated.hops;
      } else {
        patch.filter = validated.filter;
        patch.min_hops = validated.min_hops;
        patch.max_hops = validated.max_hops;
        patch.candidate_limit = validated.candidate_limit;
        patch.probe_url = validated.probe_url;
      }
      saveMutation.mutate({ kind: 'patch', body: patch });
    } else {
      const create: ChainCreate = {
        name: validated.name,
        enabled: validated.enabled,
        mode: validated.mode,
      };
      if (validated.mode === 'fixed') {
        create.hops = validated.hops;
      } else {
        create.filter = validated.filter;
        create.min_hops = validated.min_hops;
        create.max_hops = validated.max_hops;
        create.candidate_limit = validated.candidate_limit;
        create.probe_url = validated.probe_url;
        if (validated.mode === 'node') {
          create.landing_node_key = validated.landingNodeKey;
        }
      }
      saveMutation.mutate({ kind: 'create', body: create });
    }
  }

  const isAuto = values.mode === 'auto';
  const isNode = values.mode === 'node';
  const isCandidateMode = isAuto || isNode;
  const selectedLanding = isNode
    ? nodes.find((node) => node.key === values.landingNodeKey)
    : undefined;
  const filteredNodes = useMemo(() => {
    const query = values.landingSearch.trim().toLowerCase();
    if (!query) return nodes;
    return nodes.filter((node) =>
      [node.name, node.key, node.server, node.country]
        .join(' ')
        .toLowerCase()
        .includes(query),
    );
  }, [nodes, values.landingSearch]);
  const modeOptions = [
    { value: 'fixed', label: '固定路径（显式 hops）' },
    { value: 'auto', label: '整路径自动（末跳可变）' },
    {
      value: 'node',
      label: '节点链路优化（落地固定）',
      disabled: isEdit && chain?.mode !== 'node',
    },
  ];

  function nodeOptionLabel(node: ChainNode): string {
    const health = HEALTH_LABELS[node.health.state] ?? node.health.state;
    const quality =
      node.quality_tier != null ? ` · T${node.quality_tier}` : '';
    return `${node.name}（${node.key}） · ${health}${quality}${
      node.disabled ? ' · 已停用（不可选）' : ''
    }`;
  }

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) handleClose();
      }}
      title={title}
      description={
        isEdit
          ? '保存时携带当前 revision 作为 If-Match；冲突（412）时请重新加载列表后再试。'
          : '固定路径使用显式 hops；整路径自动按实测选择末跳；节点链路优化固定落地节点，只优化中转前缀。'
      }
      size="lg"
      closeOnOverlayClick={!saving}
    >
      <form onSubmit={handleSubmit} noValidate className="space-y-4">
        {formError ? (
          <div
            role="alert"
            className="rounded-md border border-danger/40 bg-danger/10 px-3 py-2 text-sm text-danger"
          >
            {formError}
          </div>
        ) : null}

        {isCandidateMode ? (
          <p className="rounded-md border border-info/40 bg-info/10 px-3 py-2 text-xs text-info">
            估算只决定候选顺序，实测才决定路径；优化只换中转，不改落地。
          </p>
        ) : null}

        <div className="grid gap-3 sm:grid-cols-2">
          <FormField label="名称" htmlFor={`${idPrefix}-name`} required>
            <Input
              id={`${idPrefix}-name`}
              value={values.name}
              onChange={(event) => update('name', event.target.value)}
              placeholder="例如：自动日本链路"
              autoComplete="off"
              aria-invalid={fieldErrors.name ? true : undefined}
              aria-describedby={fieldErrors.name ? `${idPrefix}-name-error` : undefined}
            />
            {fieldErrors.name ? (
              <p
                id={`${idPrefix}-name-error`}
                role="alert"
                className="text-xs text-danger"
              >
                {fieldErrors.name}
              </p>
            ) : null}
          </FormField>
          <FormField
            label="模式"
            htmlFor={`${idPrefix}-mode`}
            hint={isEdit && chain?.mode === 'node' ? 'node 链模式固定，需更换请新建链路。' : undefined}
          >
            <Select
              id={`${idPrefix}-mode`}
              value={values.mode}
              disabled={isEdit && chain?.mode === 'node'}
              onChange={(event) => update('mode', event.target.value as ChainMode)}
              options={modeOptions}
              aria-invalid={fieldErrors.mode ? true : undefined}
              aria-describedby={fieldErrors.mode ? `${idPrefix}-mode-error` : undefined}
            />
            {fieldErrors.mode ? (
              <p
                id={`${idPrefix}-mode-error`}
                role="alert"
                className="text-xs text-danger"
              >
                {fieldErrors.mode}
              </p>
            ) : null}
          </FormField>
        </div>

        <label className="flex items-center gap-2 text-sm text-text">
          <input
            type="checkbox"
            checked={values.enabled}
            onChange={(event) => update('enabled', event.target.checked)}
            className="h-4 w-4 accent-primary"
          />
          启用该链路
        </label>

        {isCandidateMode ? (
          <div className="space-y-3 rounded-md border border-border bg-surface p-4">
            <div>
              <h3 className="text-sm font-semibold">
                {isNode ? '节点链路优化（落地固定）' : '整路径自动（末跳可变）'}
              </h3>
              <p className="mt-1 text-xs text-text-muted">
                {isNode
                  ? '落地节点是唯一出口身份且创建后不可修改；系统只组合并优化到达它的中转前缀，落地不可用时不切换其他出口。'
                  : '系统按过滤条件选择节点、组合 1–4 跳候选路径，并通过端到端探测选择延迟最低且健康的路径；估算只用于决定先探测谁。'}
              </p>
            </div>

            {isNode ? (
              <div className="space-y-2 rounded-md border border-border bg-surface-muted/40 p-3">
                <div className="text-sm font-medium">落地节点（必填）</div>
                {isEdit ? (
                  <div className="space-y-1">
                    <p className="break-all text-sm">
                      落地节点：
                      <code className="font-mono">{chain?.landing_node_key || '—'}</code>
                      （固定）
                    </p>
                    <p className="text-xs text-text-muted">落地固定，需更换请新建链路。</p>
                  </div>
                ) : (
                  <>
                    <FormField
                      label="搜索落地节点"
                      htmlFor={`${idPrefix}-landing-search`}
                    >
                      <Input
                        id={`${idPrefix}-landing-search`}
                        value={values.landingSearch}
                        onChange={(event) => update('landingSearch', event.target.value)}
                        placeholder="按名称 / key / server / 国家搜索"
                        autoComplete="off"
                      />
                    </FormField>
                    <FormField
                      label="落地节点"
                      htmlFor={`${idPrefix}-landing`}
                      required
                      hint="仅可选启用中的节点；落地节点不参与下方中转过滤。"
                    >
                      <Select
                        id={`${idPrefix}-landing`}
                        value={values.landingNodeKey}
                        onChange={(event) => update('landingNodeKey', event.target.value)}
                        disabled={nodesQuery.isPending}
                        invalid={Boolean(fieldErrors.landingNodeKey)}
                        placeholder={nodesQuery.isPending ? '节点加载中…' : '请选择落地节点'}
                        aria-invalid={fieldErrors.landingNodeKey ? true : undefined}
                        aria-describedby={
                          fieldErrors.landingNodeKey
                            ? `${idPrefix}-landing-error`
                            : undefined
                        }
                      >
                        {filteredNodes.map((node) => (
                          <option
                            key={node.key}
                            value={node.key}
                            disabled={node.disabled}
                          >
                            {nodeOptionLabel(node)}
                          </option>
                        ))}
                      </Select>
                      {fieldErrors.landingNodeKey ? (
                        <p
                          id={`${idPrefix}-landing-error`}
                          role="alert"
                          className="text-xs text-danger"
                        >
                          {fieldErrors.landingNodeKey}
                        </p>
                      ) : null}
                    </FormField>
                    {nodesQuery.isError ? (
                      <p role="alert" className="text-xs text-danger">
                        节点列表加载失败：{describeError(nodesQuery.error)}
                        <button
                          type="button"
                          onClick={() => void nodesQuery.refetch()}
                          className="ml-2 underline underline-offset-2"
                        >
                          重试
                        </button>
                      </p>
                    ) : null}
                    {selectedLanding ? (
                      <p className="flex flex-wrap items-center gap-2 text-xs text-text-muted">
                        <span>已选健康：</span>
                        <StatusBadge status={selectedLanding.health.state} />
                        {selectedLanding.disabled ? (
                          <Badge tone="danger">已停用（不可选）</Badge>
                        ) : null}
                      </p>
                    ) : null}
                  </>
                )}
              </div>
            ) : null}

            <p className="text-xs text-text-muted">
              {isNode
                ? '中转过滤：仅作用于中转，不作用于落地节点。'
                : '过滤条件用于选择候选节点。'}
            </p>
            <div className="grid gap-3 sm:grid-cols-2">
              <FormField label="国家/地区" htmlFor={`${idPrefix}-countries`} hint="留空不过滤；多个值用逗号分隔。">
                <Input
                  id={`${idPrefix}-countries`}
                  value={values.countries}
                  onChange={(event) => update('countries', event.target.value)}
                  placeholder="例如：JP, HK"
                  autoComplete="off"
                />
              </FormField>
              <FormField label="协议" htmlFor={`${idPrefix}-protocols`} hint="例如：vmess, trojan。">
                <Input
                  id={`${idPrefix}-protocols`}
                  value={values.protocols}
                  onChange={(event) => update('protocols', event.target.value)}
                  placeholder="留空不过滤"
                  autoComplete="off"
                />
              </FormField>
              <FormField
                label="来源 ID"
                htmlFor={`${idPrefix}-source-ids`}
                error={fieldErrors.sourceIds}
                hint="例如：1, 2；留空不过滤。"
              >
                <Input
                  id={`${idPrefix}-source-ids`}
                  inputMode="numeric"
                  value={values.sourceIds}
                  onChange={(event) => update('sourceIds', event.target.value)}
                  placeholder="留空不过滤"
                  autoComplete="off"
                />
              </FormField>
              <FormField label="标签" htmlFor={`${idPrefix}-tags`} hint="例如：edge, hk。">
                <Input
                  id={`${idPrefix}-tags`}
                  value={values.tags}
                  onChange={(event) => update('tags', event.target.value)}
                  placeholder="留空不过滤"
                  autoComplete="off"
                />
              </FormField>
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <FormField
                label="最少跳数"
                htmlFor={`${idPrefix}-min-hops`}
                error={fieldErrors.minHops}
                hint={isNode ? '总跳数含落地，1=直连（仅落地）。' : '1–4，默认 1。'}
              >
                <Input
                  id={`${idPrefix}-min-hops`}
                  type="number"
                  min={1}
                  max={4}
                  step={1}
                  value={values.minHops}
                  onChange={(event) => update('minHops', event.target.value)}
                />
              </FormField>
              <FormField
                label="最多跳数"
                htmlFor={`${idPrefix}-max-hops`}
                error={fieldErrors.maxHops}
                hint={
                  isNode
                    ? '总跳数含落地，1=直连；最多 4。'
                    : '1–4，默认 2；更多跳数通常增加延迟。'
                }
              >
                <Input
                  id={`${idPrefix}-max-hops`}
                  type="number"
                  min={1}
                  max={4}
                  step={1}
                  value={values.maxHops}
                  onChange={(event) => update('maxHops', event.target.value)}
                />
              </FormField>
              <FormField
                label="候选数上限"
                htmlFor={`${idPrefix}-candidate-limit`}
                error={fieldErrors.candidateLimit}
                hint={
                  isNode
                    ? `2–16，默认 8。候选预算 ΣK×h 现有启用 node 链已用约 ${baseBudgetUsed} / ${NODE_CHAIN_BUDGET}（服务端最终校验）。`
                    : '2–32，默认 8；越多候选探测成本越高。'
                }
              >
                <Input
                  id={`${idPrefix}-candidate-limit`}
                  type="number"
                  min={2}
                  max={isNode ? 16 : 32}
                  step={1}
                  value={values.candidateLimit}
                  onChange={(event) => update('candidateLimit', event.target.value)}
                />
              </FormField>
              <FormField
                label="探测 URL"
                htmlFor={`${idPrefix}-probe-url`}
                error={fieldErrors.probeUrl}
                hint="留空使用全局 probe_latency_url；仅支持 http/https。"
              >
                <Input
                  id={`${idPrefix}-probe-url`}
                  value={values.probeUrl}
                  onChange={(event) => update('probeUrl', event.target.value)}
                  placeholder="https://www.gstatic.com/generate_204"
                  autoComplete="off"
                />
              </FormField>
            </div>
          </div>
        ) : (
          <FormField
            label="节点 hops"
            htmlFor={`${idPrefix}-hops`}
            required
            error={fieldErrors.hopsText}
            hint="1–4 个 node_key，用逗号或换行分隔，不允许重复。"
          >
            <Textarea
              id={`${idPrefix}-hops`}
              rows={3}
              value={values.hopsText}
              onChange={(event) => update('hopsText', event.target.value)}
              placeholder="nk_tokyo, nk_osaka"
              className="font-mono text-xs"
            />
          </FormField>
        )}

        <div className="flex justify-end gap-2 border-t border-border pt-4">
          <Button onClick={handleClose} disabled={saving} variant="outline">
            取消
          </Button>
          <Button type="submit" loading={saving} loadingText="保存中…">
            保存
          </Button>
        </div>
      </form>
    </Dialog>
  );
}
