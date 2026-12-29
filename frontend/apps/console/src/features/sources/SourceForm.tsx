import { useMutation } from '@tanstack/react-query';
import { useState, type FormEvent } from 'react';
import {
  createSource,
  describeError,
  isPreconditionFailed,
  patchSource,
  type Source,
  type SourceCreate,
  type SourceKind,
  type SourceOptions,
  type SourcePatch,
} from './api';
import { INPUT_CLASS } from './styles';
import { Banner, Button, Field } from './ui';

interface SourceFormProps {
  /** When present the form edits this source (PATCH with If-Match); otherwise it creates. */
  source?: Source;
  onSaved: (source: Source) => void;
  onCancel: () => void;
}

function parseNumber(
  raw: string,
  label: string,
  opts: { integer?: boolean; min?: number; max?: number } = {},
): number {
  const text = raw.trim();
  if (text === '') return 0;
  const value = Number(text);
  if (!Number.isFinite(value)) throw new Error(`${label} 必须是数字`);
  if (opts.integer && !Number.isInteger(value)) throw new Error(`${label} 必须是整数`);
  if (opts.min !== undefined && value < opts.min) {
    throw new Error(`${label} 不能小于 ${opts.min}`);
  }
  if (opts.max !== undefined && value > opts.max) {
    throw new Error(`${label} 不能大于 ${opts.max}`);
  }
  return value;
}

function parseHeaders(text: string): { headers?: Record<string, string>; error?: string } {
  const headers: Record<string, string> = {};
  for (const rawLine of text.split('\n')) {
    const line = rawLine.trim();
    if (!line) continue;
    const separator = line.indexOf(':');
    if (separator <= 0) {
      return { error: `请求头格式应为 "名称: 值"，无法解析这一行：${line}` };
    }
    const name = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (!name) {
      return { error: `请求头缺少名称：${line}` };
    }
    headers[name] = value;
  }
  return Object.keys(headers).length > 0 ? { headers } : {};
}

export function SourceForm({ source, onSaved, onCancel }: SourceFormProps) {
  const isEdit = source !== undefined;
  const [name, setName] = useState(source?.name ?? '');
  const [url, setUrl] = useState(source?.url ?? '');
  const [content, setContent] = useState(source?.content ?? '');
  const [kind, setKind] = useState<SourceKind>(source?.kind ?? 'url');
  const [enabled, setEnabled] = useState(source?.enabled ?? true);
  const [intervalSeconds, setIntervalSeconds] = useState(
    String(source?.schedule.interval_seconds ?? 3600),
  );
  const [priority, setPriority] = useState(String(source?.priority ?? 0));
  const [userAgent, setUserAgent] = useState(source?.options.user_agent ?? '');
  const [timeoutMs, setTimeoutMs] = useState(String(source?.options.timeout_ms ?? 0));
  const [maxBytes, setMaxBytes] = useState(String(source?.options.max_bytes ?? 0));
  const [suspectRatio, setSuspectRatio] = useState(
    String(source?.options.suspect_min_ratio ?? 0.6),
  );
  const [headersText, setHeadersText] = useState('');
  const [dnsServersText, setDnsServersText] = useState(
    (source?.options.dns_servers ?? []).join('\n'),
  );
  const [formError, setFormError] = useState<string | null>(null);

  const isManual = kind === 'manual';

  function handleError(error: unknown): void {
    if (isPreconditionFailed(error)) {
      setFormError('来源已被其他操作修改（412），请关闭表单并重新加载列表后再保存。');
      return;
    }
    setFormError(describeError(error));
  }

  const createMutation = useMutation({
    mutationFn: createSource,
    onSuccess: onSaved,
    onError: handleError,
  });

  const patchMutation = useMutation({
    mutationFn: (args: { id: number; revision: string; patch: SourcePatch }) =>
      patchSource(args),
    onSuccess: onSaved,
    onError: handleError,
  });

  const pending = createMutation.isPending || patchMutation.isPending;

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    setFormError(null);
    const trimmedName = name.trim();
    const trimmedUrl = url.trim();
    if (!trimmedName) {
      setFormError('名称不能为空');
      return;
    }
    if (!isManual && !trimmedUrl) {
      setFormError('URL / 路径不能为空');
      return;
    }
    if (isManual && !content.trim()) {
      setFormError('节点内容不能为空');
      return;
    }

    let scheduleValue: number;
    let priorityValue: number;
    let timeoutValue: number;
    let maxBytesValue: number;
    let ratioValue: number;
    try {
      scheduleValue = parseNumber(intervalSeconds, '定时间隔（秒）', { integer: true, min: 0 });
      priorityValue = parseNumber(priority, '优先级', { integer: true });
      timeoutValue = parseNumber(timeoutMs, '超时', { integer: true, min: 0 });
      maxBytesValue = parseNumber(maxBytes, '大小上限', { integer: true, min: 0 });
      ratioValue = parseNumber(suspectRatio, '可疑比例阈值', { min: 0, max: 1 });
    } catch (error) {
      setFormError(error instanceof Error ? error.message : String(error));
      return;
    }

    const parsedHeaders = parseHeaders(headersText);
    if (parsedHeaders.error) {
      setFormError(parsedHeaders.error);
      return;
    }
    if (isManual) {
      scheduleValue = 0;
    }

    const options: SourceOptions = {
      user_agent: userAgent.trim(),
      timeout_ms: timeoutValue,
      max_bytes: maxBytesValue,
      header_names: source ? [...source.options.header_names] : [],
      suspect_min_ratio: ratioValue,
      dns_servers: dnsServersText
        .split('\n')
        .map((line) => line.trim())
        .filter((line) => line !== ''),
    };

    if (source) {
      const patch: SourcePatch = {
        name: trimmedName,
        url: isManual ? '' : trimmedUrl,
        content: isManual ? content : '',
        kind,
        enabled,
        schedule: { interval_seconds: scheduleValue },
        priority: priorityValue,
        options,
        ...(parsedHeaders.headers ? { headers: parsedHeaders.headers } : {}),
      };
      patchMutation.mutate({ id: source.id, revision: source.revision, patch });
    } else {
      const body: SourceCreate = {
        name: trimmedName,
        url: isManual ? '' : trimmedUrl,
        content: isManual ? content : '',
        kind,
        enabled,
        schedule: { interval_seconds: scheduleValue },
        priority: priorityValue,
        options,
        ...(parsedHeaders.headers ? { headers: parsedHeaders.headers } : {}),
      };
      createMutation.mutate(body);
    }
  }

  return (
    <form
      onSubmit={handleSubmit}
      aria-label={isEdit ? `编辑来源 ${source?.name ?? ''}` : '新建来源'}
      className="space-y-4 rounded-lg border border-border bg-surface p-4"
    >
      <div>
        <h2 className="text-base font-semibold">{isEdit ? '编辑来源' : '新建来源'}</h2>
        <p className="mt-1 text-xs text-text-muted">
          {isEdit
            ? '保存时会带上当前 revision 作为 If-Match；若期间被修改会返回 412。'
            : isManual
              ? '手动节点保存时立即校验并应用，不做定时抓取；修改内容保存即生效。'
              : '创建后可立即手动刷新，也可以等待定时抓取。'}
        </p>
      </div>
      {formError ? <Banner tone="danger">{formError}</Banner> : null}
      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="名称" htmlFor="source-name">
          <input
            id="source-name"
            className={INPUT_CLASS}
            value={name}
            onChange={(event) => setName(event.target.value)}
            required
          />
        </Field>
        <Field label="类型" htmlFor="source-kind">
          <select
            id="source-kind"
            className={INPUT_CLASS}
            value={kind}
            onChange={(event) => setKind(event.target.value as SourceKind)}
          >
            <option value="url">URL 订阅</option>
            <option value="file">本地文件</option>
            <option value="manual">手动节点</option>
          </select>
        </Field>
        {!isManual ? (
          <Field label="URL / 路径" htmlFor="source-url">
            <input
              id="source-url"
              className={INPUT_CLASS}
              value={url}
              onChange={(event) => setUrl(event.target.value)}
              placeholder={
                kind === 'file'
                  ? '/absolute/path/to/nodes.yaml'
                  : 'https://example.com/subscription'
              }
              required
            />
          </Field>
        ) : null}
        <div className="space-y-1">
          <span className="block text-xs font-medium text-text-muted">状态</span>
          <label
            htmlFor="source-enabled"
            className="flex h-[34px] items-center gap-2 text-sm text-text"
          >
            <input
              id="source-enabled"
              type="checkbox"
              checked={enabled}
              onChange={(event) => setEnabled(event.target.checked)}
            />
            {isManual ? '启用（保存时立即应用节点）' : '启用（参与定时抓取）'}
          </label>
        </div>
        {!isManual ? (
          <Field
            label="定时间隔（秒）"
            htmlFor="source-interval"
            hint="0 或留空使用后端默认间隔。"
          >
            <input
              id="source-interval"
              type="number"
              min={0}
              className={INPUT_CLASS}
              value={intervalSeconds}
              onChange={(event) => setIntervalSeconds(event.target.value)}
            />
          </Field>
        ) : null}
        <Field label="优先级" htmlFor="source-priority" hint="数值越小优先级越高。">
          <input
            id="source-priority"
            type="number"
            className={INPUT_CLASS}
            value={priority}
            onChange={(event) => setPriority(event.target.value)}
          />
        </Field>
        {!isManual ? (
          <>
            <Field
              label="User-Agent"
              htmlFor="source-user-agent"
              hint="留空：创建时使用全局默认 User-Agent，编辑时保持原值。"
            >
              <input
                id="source-user-agent"
                className={INPUT_CLASS}
                value={userAgent}
                onChange={(event) => setUserAgent(event.target.value)}
              />
            </Field>
            <Field
              label="超时（毫秒）"
              htmlFor="source-timeout"
              hint="0 或留空：创建时使用全局默认超时，编辑时保持原值。"
            >
              <input
                id="source-timeout"
                type="number"
                min={0}
                className={INPUT_CLASS}
                value={timeoutMs}
                onChange={(event) => setTimeoutMs(event.target.value)}
              />
            </Field>
            <Field
              label="大小上限（字节）"
              htmlFor="source-max-bytes"
              hint="0 或留空：创建时使用全局默认大小上限（默认 4 MiB），编辑时保持原值。"
            >
              <input
                id="source-max-bytes"
                type="number"
                min={0}
                className={INPUT_CLASS}
                value={maxBytes}
                onChange={(event) => setMaxBytes(event.target.value)}
              />
            </Field>
            <Field
              label="可疑比例阈值"
              htmlFor="source-suspect-ratio"
              hint="新节点数低于上一轮的该比例时标记为 suspect，范围 0–1；0 在创建时取默认、编辑时保持原值。"
            >
              <input
                id="source-suspect-ratio"
                type="number"
                min={0}
                max={1}
                step={0.01}
                className={INPUT_CLASS}
                value={suspectRatio}
                onChange={(event) => setSuspectRatio(event.target.value)}
              />
            </Field>
          </>
        ) : null}
      </div>
      {isManual ? (
        <Field
          label="节点内容"
          htmlFor="source-content"
          hint="支持分享链接（每行一条，如 vless://）、Clash 的 proxies: 段，或直接粘贴单个节点 YAML / 节点列表（可从 mihomo 配置复制 - name: ... 块）。mihomo 专有 dialer-proxy 不随节点导入，中转前缀由系统自动优化。"
        >
          <textarea
            id="source-content"
            className={`${INPUT_CLASS} min-h-56 font-mono text-xs`}
            rows={12}
            value={content}
            onChange={(event) => setContent(event.target.value)}
            placeholder={
              'vless://uuid@example.com:443?security=reality&type=tcp#my-node\n\n# 或直接粘贴 YAML：\n# - name: my-node\n#   type: vless\n#   server: 1.2.3.4\n#   port: 443'
            }
            spellCheck={false}
          />
        </Field>
      ) : null}
      <Field
        label="节点域名 DNS 服务器（可选）"
        htmlFor="source-dns-servers"
        hint="每行一个，按顺序使用第一个；留空继承全局设置。仅用于解析该来源下节点的域名，动态 IP 建议全局关闭 DNS 缓存。支持 udp://host[:port]、tcp://、tls://、https://host/path（DoH）、system。"
      >
        <textarea
          id="source-dns-servers"
          className={`${INPUT_CLASS} min-h-16 font-mono text-xs`}
          rows={2}
          value={dnsServersText}
          onChange={(event) => setDnsServersText(event.target.value)}
          placeholder={'https://dns.alidns.com/dns-query\nudp://223.5.5.5'}
          spellCheck={false}
        />
      </Field>
      {!isManual ? (
        <Field
          label="请求头（写一次，密钥不显示）"
          htmlFor="source-headers"
          hint={
            isEdit ? (
              <>
                当前已保存的请求头名称：
                {source.options.header_names.length > 0
                  ? source.options.header_names.join('、')
                  : '无'}
                。留空表示保留现有请求头；填写后会整体替换已存请求头（值不会被回显）。
              </>
            ) : (
              '每行一个 "名称: 值"，可选；保存后只回显请求头名称，值不再返回。'
            )
          }
        >
          <textarea
            id="source-headers"
            className={`${INPUT_CLASS} min-h-20 font-mono`}
            rows={3}
            value={headersText}
            onChange={(event) => setHeadersText(event.target.value)}
            placeholder={'Authorization: Bearer <token>\nX-Custom: value'}
          />
        </Field>
      ) : null}
      <div className="flex items-center gap-2">
        <Button type="submit" variant="primary" disabled={pending}>
          {pending ? '保存中…' : isEdit ? '保存修改' : '创建来源'}
        </Button>
        <Button onClick={onCancel} disabled={pending}>
          取消
        </Button>
      </div>
    </form>
  );
}
