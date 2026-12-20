import { useId, useState, type FormEvent } from 'react';
import { Button } from './ui';
import { useEscapeKey } from './useEscapeKey';

const INPUT_CLASS =
  'w-full rounded-md border border-border bg-surface px-3 py-1.5 text-sm text-text outline-none placeholder:text-text-muted/70 focus:border-primary focus:ring-2 focus:ring-primary/20 disabled:opacity-60';

export interface CategoryDialogProps {
  /** create = new category; rename = editing an existing one. */
  mode: 'create' | 'rename';
  /** Current name when renaming. */
  initialName?: string;
  pending: boolean;
  error: string | null;
  onSubmit: (name: string) => void;
  onCancel: () => void;
}

/** Small single-field dialog for creating or renaming an entry category. */
export function CategoryDialog({
  mode,
  initialName,
  pending,
  error,
  onSubmit,
  onCancel,
}: CategoryDialogProps) {
  const idPrefix = useId();
  const titleId = `${idPrefix}-title`;
  const inputId = `${idPrefix}-name`;
  const [name, setName] = useState(initialName ?? '');
  const [fieldError, setFieldError] = useState<string | null>(null);
  const title = mode === 'create' ? '新建分类' : '重命名分类';

  useEscapeKey(onCancel, !pending);

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    const trimmed = name.trim();
    if (!trimmed) {
      setFieldError('请输入分类名称');
      return;
    }
    if ([...trimmed].length > 64) {
      setFieldError('分类名称最多 64 个字符');
      return;
    }
    setFieldError(null);
    onSubmit(trimmed);
  }

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-text/30 p-4">
      <div
        className="absolute inset-0"
        aria-hidden="true"
        onClick={() => {
          if (!pending) onCancel();
        }}
      />
      <form
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        onSubmit={handleSubmit}
        noValidate
        className="relative z-10 w-full max-w-md rounded-lg border border-border bg-surface p-5 shadow-xl"
      >
        <h2 id={titleId} className="text-lg font-semibold">
          {title}
        </h2>
        <p className="mt-1 text-sm text-text-muted">
          分类只是面板上的分组，不改变条目的候选节点；候选仍由条目自己的过滤决定。
        </p>
        <div className="mt-3">
          <label htmlFor={inputId} className="block text-sm font-medium">
            名称
          </label>
          <input
            id={inputId}
            name="name"
            type="text"
            value={name}
            onChange={(event) => {
              setName(event.target.value);
              setFieldError(null);
            }}
            aria-invalid={fieldError ? true : undefined}
            aria-describedby={fieldError ? `${inputId}-error` : undefined}
            className={`${INPUT_CLASS} mt-1`}
            placeholder="例如：香港、低延迟备用"
            autoComplete="off"
            autoFocus
          />
          {fieldError ? (
            <p id={`${inputId}-error`} className="mt-1 text-xs text-danger">
              {fieldError}
            </p>
          ) : null}
          {error ? <p className="mt-1 text-xs text-danger">{error}</p> : null}
        </div>
        <div className="mt-5 flex justify-end gap-2">
          <Button onClick={onCancel} disabled={pending}>
            取消
          </Button>
          <Button type="submit" variant="primary" disabled={pending}>
            {pending ? '保存中…' : '保存'}
          </Button>
        </div>
      </form>
    </div>
  );
}
