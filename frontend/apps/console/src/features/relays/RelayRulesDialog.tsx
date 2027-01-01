import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button, Dialog, Input } from '@proxy-pool/ui';
import type { components } from '@proxy-pool/api-client/schema';
import { useId, useState, type FormEvent } from 'react';
import {
  describeError, isPreconditionFailed, patchSettings, settingsQueryKey, settingsQueryOptions,
  type Settings, type SettingsPatch,
} from '../../shared/api/settings';

type RelayItem = components['schemas']['RelayItem'];
const fields = [
  { key: 'relay_pool_size', label: '中继池容量', unit: '个', initial: 10, min: 1, max: 16, hint: '最多保留多少个中继。' },
  { key: 'relay_max_latency_ms', label: '中继准入延迟上限', unit: 'ms', initial: 400, min: 1, max: 60_000, hint: '节点当前最优路径（直连或中转）延迟低于此值才能入池/留池，不含等于。' },
  { key: 'relay_landing_min_latency_ms', label: '优化触发延迟门槛', unit: 'ms', initial: 700, min: 1, max: 60_000, hint: '每轮先测当前最优路径；不在中继池且延迟达到此值、超端口延迟上限或测不通时，才测池内前 3 个中继链。' },
  { key: 'relay_scan_interval_s', label: '周期检测间隔', unit: '秒', initial: 14_400, min: 600, max: 86_400, hint: '默认每 4 小时测一次所有节点的当前最优路径（样本不过期）；新节点立即排队。' },
] as const;

type RuleKey = (typeof fields)[number]['key'];
type Rules = Record<RuleKey, number>;
type Draft = Record<RuleKey, string>;

function draftFrom(settings: Settings): Draft {
  return {
    relay_pool_size: String(settings.relay_pool_size ?? 10),
    relay_max_latency_ms: String(settings.relay_max_latency_ms ?? 400),
    relay_landing_min_latency_ms: String(settings.relay_landing_min_latency_ms ?? 700),
    relay_scan_interval_s: String(settings.relay_scan_interval_s ?? 14_400),
  };
}

function validate(draft: Draft): { rules: Rules } | { error: string } {
  const rules = {} as Rules;
  for (const field of fields) {
    const value = Number(draft[field.key]);
    if (!draft[field.key].trim() || !Number.isInteger(value) || value < field.min || value > field.max) {
      return { error: `${field.label}须为 ${field.min}–${field.max} 之间的整数。` };
    }
    rules[field.key] = value;
  }
  return { rules };
}

function RulesForm({ settings, items, onSaved, onReload }: {
  settings: Settings;
  items: RelayItem[] | undefined;
  onSaved: (settings: Settings) => void;
  onReload: () => void;
}) {
  const formId = useId();
  const [draft, setDraft] = useState(() => draftFrom(settings));
  // Keep the revision from the start of editing, even if another query refreshes the cache.
  const [baseline, setBaseline] = useState(settings);
  const [feedback, setFeedback] = useState('');
  const [showPreview, setShowPreview] = useState(false);
  const mutation = useMutation({
    mutationFn: (patch: SettingsPatch) => patchSettings(baseline.revision, patch),
    onSuccess: (updated) => {
      onSaved(updated);
      setBaseline(updated);
      setDraft(draftFrom(updated));
      setShowPreview(false);
      setFeedback('筛选规则已保存。');
    },
  });
  const original = draftFrom(baseline);
  const changed = fields.some(({ key }) => draft[key] !== original[key]);
  const checked = validate(draft);
  const conflict = isPreconditionFailed(mutation.error);
  const preview = showPreview && 'rules' in checked ? checked.rules : null;

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (mutation.isPending || conflict) return;
    setFeedback('');
    if ('error' in checked) { setFeedback(checked.error); return; }
    const patch: SettingsPatch = {};
    for (const { key } of fields) {
      if (checked.rules[key] !== Number(original[key])) patch[key] = checked.rules[key];
    }
    if (Object.keys(patch).length === 0) { setFeedback('没有需要保存的修改。'); return; }
    mutation.mutate(patch);
  }

  return (
    <form id={formId} onSubmit={submit} noValidate className="space-y-4">
      <div className="grid gap-3 sm:grid-cols-2">
        {fields.map(({ key, label, unit, initial, min, max, hint }) => (
          <div key={key} className="space-y-1">
            <label htmlFor={`${formId}-${key}`} className="block text-sm font-medium">{label} <span className="text-xs text-text-muted">({unit})</span></label>
            <Input id={`${formId}-${key}`} type="number" min={min} max={max} step={1} required disabled={mutation.isPending}
              value={draft[key]} aria-describedby={`${formId}-${key}-hint`}
              onChange={(event) => {
                setDraft({ ...draft, [key]: event.target.value });
                setFeedback('');
                setShowPreview(false);
              }} />
            <p id={`${formId}-${key}-hint`} className="text-xs leading-5 text-text-muted">{hint} 默认 {initial.toLocaleString('zh-CN')}。</p>
          </div>
        ))}
      </div>
      {preview && (
        <section aria-label="规则预览" className="space-y-2 rounded-lg border border-border bg-surface p-3 text-sm">
          <h3 className="font-medium">规则预览</h3>
          {items ? <p>当前 {items.length} 个在池节点中，有 {items.filter((item) => item.latency_ms !== null && item.latency_ms < preview.relay_max_latency_ms).length} 个满足延迟上限；新规则容量为 {preview.relay_pool_size} 个。</p> : <p>中继列表尚不可用，无法比较当前节点延迟。</p>}
          <p>每 {preview.relay_scan_interval_s.toLocaleString('zh-CN')} 秒先测当前最优路径；非中继池节点延迟 ≥ {preview.relay_landing_min_latency_ms} ms、超端口上限或测不通时用前 3 个中继链再比选，池内成员不再二次优化。</p>
          <p className="text-xs text-text-muted">仅对当前数据做阈值试算，不发起探测，也不预测实际池成员。</p>
        </section>
      )}
      {feedback && <p role={feedback === '筛选规则已保存。' ? 'status' : 'alert'} className="text-sm">{feedback}</p>}
      {mutation.isError && <div role="alert" className="space-y-2 text-sm text-danger">
        <p>{conflict ? '设置已更新，请重新加载最新规则后再保存。' : `保存失败：${describeError(mutation.error)}`}</p>
        {conflict && <Button onClick={onReload}>重新加载规则</Button>}
      </div>}
      <div className="flex flex-wrap justify-end gap-2 border-t border-border pt-4">
        <Button onClick={() => {
          setFeedback('');
          if ('error' in checked) { setFeedback(checked.error); return; }
          setShowPreview(true);
        }} disabled={mutation.isPending}>试算规则</Button>
        <Button type="submit" variant="primary" disabled={!changed || mutation.isPending || conflict}>
          {mutation.isPending ? '保存中…' : '保存规则'}
        </Button>
      </div>
    </form>
  );
}

export function RelayRulesDialog({ items, onClose, relaysKey }: {
  items: RelayItem[] | undefined;
  onClose: () => void;
  relaysKey: readonly string[];
}) {
  const query = useQuery(settingsQueryOptions());
  const client = useQueryClient();
  const [formVersion, setFormVersion] = useState(0);

  function reload() {
    void query.refetch().then((result) => { if (result.isSuccess) setFormVersion((version) => version + 1); });
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}
      title="中继筛选规则" description="修改服务端的自动选路和中继准入参数。试算不会修改配置。">
      {query.isPending ? <p role="status">正在加载规则…</p> : query.isError ? (
        <div role="alert" className="space-y-2"><p className="text-danger">加载规则失败：{describeError(query.error)}</p><Button onClick={reload}>重试</Button></div>
      ) : (
        <RulesForm key={formVersion} settings={query.data} items={items} onReload={reload} onSaved={(updated) => {
          client.setQueryData(settingsQueryKey, updated);
          void client.invalidateQueries({ queryKey: relaysKey });
        }} />
      )}
    </Dialog>
  );
}
