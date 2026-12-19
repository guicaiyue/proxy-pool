import { useEffect, useRef, type Key, type ReactNode } from 'react';
import { cn } from '../lib/cn';
import { detectLogLevel, stripAnsi, type LogLevel } from '../lib/log';


export interface LogLine {
  id?: Key;
  text: string;
  level?: LogLevel;
  timestamp?: string;
  source?: string;
}

const LEVEL_CLASSES: Record<LogLevel, string> = {
  debug: 'text-text-muted',
  info: 'text-text',
  warn: 'text-warning',
  error: 'text-danger',
};

export interface LogViewerProps {
  /** Structured lines or plain strings; ANSI escapes are stripped, level auto-detected. */
  lines: ReadonlyArray<LogLine | string>;
  /** Scroll to the bottom whenever lines change. Caller-controlled. */
  autoScroll?: boolean;
  /** Pause auto-scroll without stopping the feed. Caller-controlled. */
  paused?: boolean;
  height?: number | string;
  className?: string;
  emptyState?: ReactNode;
  wrap?: boolean;
  showLineNumbers?: boolean;
  ariaLabel?: string;
}

interface NormalizedLine {
  key: Key;
  text: string;
  level: LogLevel;
  timestamp?: string;
  source?: string;
}

function normalize(entry: LogLine | string, index: number): NormalizedLine {
  if (typeof entry === 'string') {
    const text = stripAnsi(entry);
    return { key: index, text, level: detectLogLevel(text) ?? 'info' };
  }
  const text = stripAnsi(entry.text);
  return {
    key: entry.id ?? index,
    text,
    level: entry.level ?? detectLogLevel(text) ?? 'info',
    timestamp: entry.timestamp,
    source: entry.source,
  };
}

/**
 * Plain-text log viewer with level coloring. Auto-scroll and pause are
 * controlled by the caller (`autoScroll`/`paused`); the component only scrolls
 * the container when both allow it.
 */
export function LogViewer({
  lines,
  autoScroll = true,
  paused = false,
  height,
  className,
  emptyState,
  wrap = false,
  showLineNumbers = false,
  ariaLabel = '日志',
}: LogViewerProps) {
  const scrollRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!autoScroll || paused) return;
    const node = scrollRef.current;
    if (node) node.scrollTop = node.scrollHeight;
  }, [lines, autoScroll, paused]);

  const normalized = lines.map(normalize);

  return (
    <div
      ref={scrollRef}
      role="log"
      aria-label={ariaLabel}
      aria-live="polite"
      data-paused={paused || undefined}
      style={height !== undefined ? { height } : undefined}
      className={cn(
        'overflow-auto rounded-md border border-border bg-surface font-mono text-xs leading-5',
        height === undefined && 'min-h-32',
        className,
      )}
    >
      {normalized.length === 0 ? (
        <div className="p-4 text-text-muted">{emptyState ?? '暂无日志'}</div>
      ) : (
        <div className="py-1">
          {normalized.map((line, index) => (
            <div
              key={line.key}
              data-level={line.level}
              className={cn(
                'flex items-start gap-2 px-3 py-0.5',
                LEVEL_CLASSES[line.level],
                line.level === 'warn' && 'bg-warning/5',
                line.level === 'error' && 'bg-danger/5',
              )}
            >
              {showLineNumbers && (
                <span className="w-10 shrink-0 select-none text-right text-text-muted/60">
                  {index + 1}
                </span>
              )}
              {line.timestamp && <span className="shrink-0 text-text-muted">{line.timestamp}</span>}
              {line.source && <span className="shrink-0 text-info">[{line.source}]</span>}
              <span className={wrap ? 'whitespace-pre-wrap break-words' : 'whitespace-pre'}>{line.text}</span>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
