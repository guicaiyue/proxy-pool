import { cn } from '../lib/cn';
import { CopyButton } from './copy-button';

export interface CodeBlockProps {
  code: string;
  language?: string;
  copyable?: boolean;
  copyLabel?: string;
  maxHeight?: number | string;
  wrap?: boolean;
  className?: string;
  'aria-label'?: string;
}

/**
 * Plain <pre> code block: text is rendered as a React text child (so it is
 * HTML-escaped automatically) with no syntax-highlight dependency.
 */
export function CodeBlock({
  code,
  language,
  copyable = false,
  copyLabel = '复制代码',
  maxHeight,
  wrap = false,
  className,
  'aria-label': ariaLabel,
}: CodeBlockProps) {
  return (
    <div className={cn('group relative', className)}>
      <pre
        aria-label={ariaLabel}
        data-language={language}
        style={maxHeight !== undefined ? { maxHeight } : undefined}
        className="m-0 overflow-auto rounded-md border border-border bg-surface p-3 font-mono text-xs leading-5 text-text"
      >
        <code className={wrap ? 'whitespace-pre-wrap break-words' : 'whitespace-pre'}>{code}</code>
      </pre>
      {copyable && (
        <CopyButton
          value={code}
          label={copyLabel}
          className="absolute right-1.5 top-1.5 bg-surface/80 backdrop-blur-sm"
        />
      )}
    </div>
  );
}

