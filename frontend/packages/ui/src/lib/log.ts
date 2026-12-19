export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

/** Strip ANSI SGR / cursor escape sequences from a log line. */
export function stripAnsi(text: string): string {
  // eslint-disable-next-line no-control-regex
  return text.replace(/\u001b\[[0-9;?]*[ -/]*[@-~]/g, '');
}

const LEVEL_PATTERNS: Array<[LogLevel, RegExp]> = [
  ['error', /\b(ERROR|ERR|FATAL|PANIC|CRITICAL)\b/i],
  ['warn', /\b(WARN|WARNING)\b/i],
  ['debug', /\b(DEBUG|TRACE)\b/i],
  ['info', /\b(INFO|NOTICE)\b/i],
];

/**
 * Best-effort level detection for plain-text log lines when the producer does
 * not supply a structured level. Returns `undefined` when nothing matches.
 */
export function detectLogLevel(text: string): LogLevel | undefined {
  for (const [level, pattern] of LEVEL_PATTERNS) {
    if (pattern.test(text)) return level;
  }
  return undefined;
}
