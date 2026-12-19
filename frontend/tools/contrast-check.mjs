#!/usr/bin/env node
/**
 * Contrast check for the `--pp-color-*` design tokens in
 * packages/ui/src/styles/theme.css.
 *
 * Reads the dark (`:root` + `[data-theme='dark']`) and light
 * (`prefers-color-scheme: light` + `[data-theme='light']`) token sets and
 * verifies WCAG 2.1 contrast ratios for the text/background pairs the console
 * actually uses. No dependencies; exits 1 on any failing pair.
 *
 * Usage (from frontend/):
 *   node tools/contrast-check.mjs
 *   node tools/contrast-check.mjs --json
 */
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const here = dirname(fileURLToPath(import.meta.url));
const themePath = join(here, '..', 'packages', 'ui', 'src', 'styles', 'theme.css');
const jsonMode = process.argv.includes('--json');

/** Minimal WCAG AA pairs. All are normal-size text/controls (>= 4.5:1). */
const PAIRS = [
  { fg: 'text', bg: 'bg', min: 4.5, note: '正文 / 背景' },
  { fg: 'text', bg: 'surface', min: 4.5, note: '正文 / 卡片' },
  { fg: 'text', bg: 'surface-muted', min: 4.5, note: '正文 / 弱化面' },
  { fg: 'text-muted', bg: 'bg', min: 4.5, note: '次要文字 / 背景' },
  { fg: 'text-muted', bg: 'surface', min: 4.5, note: '次要文字 / 卡片' },
  { fg: 'text-muted', bg: 'surface-muted', min: 4.5, note: '次要文字 / 弱化面' },
  { fg: 'primary-contrast', bg: 'primary', min: 4.5, note: '主按钮文字 / 主色' },
  { fg: 'danger-contrast', bg: 'danger', min: 4.5, note: '危险按钮文字 / 危险色' },
  { fg: 'primary', bg: 'surface', min: 4.5, note: '链接 / 卡片' },
  { fg: 'primary', bg: 'bg', min: 4.5, note: '链接 / 背景' },
  { fg: 'success', bg: 'surface', min: 4.5, note: '成功状态文字 / 卡片' },
  { fg: 'warning', bg: 'surface', min: 4.5, note: '警告状态文字 / 卡片' },
  { fg: 'danger', bg: 'surface', min: 4.5, note: '危险状态文字 / 卡片' },
  { fg: 'info', bg: 'surface', min: 4.5, note: '信息状态文字 / 卡片' },
];

const css = readFileSync(themePath, 'utf8').replace(/\/\*[\s\S]*?\*\//g, '');

/** Collect `{ selector, body }` blocks that declare at least one --pp-color-*. */
function colorBlocks(source) {
  const blocks = [];
  const re = /([^{}]+)\{([^{}]*--pp-color-[^{}]*)\}/g;
  let match;
  while ((match = re.exec(source)) !== null) {
    blocks.push({ selector: match[1].trim().replace(/\s+/g, ' '), body: match[2] });
  }
  return blocks;
}

function declarations(body) {
  const tokens = {};
  for (const line of body.split(';')) {
    const declaration = line.trim();
    if (!declaration.startsWith('--pp-color-')) continue;
    const colon = declaration.indexOf(':');
    if (colon === -1) continue;
    const name = declaration.slice('--pp-color-'.length, colon).trim();
    const value = declaration.slice(colon + 1).trim();
    if (name) tokens[name] = value;
  }
  return tokens;
}

function parseColor(value) {
  if (!value) return null;
  const hex = value.match(/^#([0-9a-f]{3}|[0-9a-f]{6})$/i);
  if (hex) {
    let digits = hex[1];
    if (digits.length === 3) digits = digits.split('').map((ch) => ch + ch).join('');
    return {
      r: parseInt(digits.slice(0, 2), 16),
      g: parseInt(digits.slice(2, 4), 16),
      b: parseInt(digits.slice(4, 6), 16),
    };
  }
  const rgb = value.match(/^rgba?\(\s*([\d.]+)[ ,]+([\d.]+)[ ,]+([\d.]+)/i);
  if (rgb) {
    return { r: Number(rgb[1]), g: Number(rgb[2]), b: Number(rgb[3]) };
  }
  return null;
}

function luminance({ r, g, b }) {
  const channels = [r, g, b].map((channel) => {
    const v = channel / 255;
    return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2];
}

function contrast(fg, bg) {
  const a = luminance(fg);
  const b = luminance(bg);
  const [light, dark] = a >= b ? [a, b] : [b, a];
  return (light + 0.05) / (dark + 0.05);
}

const blocks = colorBlocks(css);
const sets = { darkDefault: {}, lightMedia: {}, lightExplicit: {}, darkExplicit: {} };

for (const block of blocks) {
  const tokens = declarations(block.body);
  if (block.selector.includes('prefers-color-scheme')) continue;
  if (/:root:not\(/.test(block.selector)) {
    Object.assign(sets.lightMedia, tokens);
  } else if (/data-theme=['"]?light['"]?/.test(block.selector)) {
    Object.assign(sets.lightExplicit, tokens);
  } else if (/data-theme=['"]?dark['"]?/.test(block.selector)) {
    Object.assign(sets.darkExplicit, tokens);
  } else if (/^:root$/.test(block.selector)) {
    Object.assign(sets.darkDefault, tokens);
  }
}

/**
 * The three snapshots the cascade actually produces:
 *  - dark: `:root` defaults + `[data-theme='dark']`
 *  - light via OS preference: defaults + the `prefers-color-scheme: light` block
 *  - light via explicit attribute (OS stays dark): defaults + `[data-theme='light']`
 * The last one is the trap: a token missing there silently inherits the dark
 * value even though the theme is light.
 */
const byTheme = {
  dark: { ...sets.darkDefault, ...sets.darkExplicit },
  'light (prefers-color-scheme)': { ...sets.darkDefault, ...sets.lightMedia },
  'light (data-theme=light)': { ...sets.darkDefault, ...sets.lightExplicit },
};

const failures = [];
const results = [];
const themeNames = Object.keys(byTheme);

for (const theme of themeNames) {
  for (const pair of PAIRS) {
    const fgValue = byTheme[theme][pair.fg];
    const bgValue = byTheme[theme][pair.bg];
    if (!fgValue || !bgValue) {
      failures.push({ theme, pair, reason: `缺少 token: ${!fgValue ? pair.fg : pair.bg}` });
      continue;
    }
    const fg = parseColor(fgValue);
    const bg = parseColor(bgValue);
    if (!fg || !bg) {
      failures.push({ theme, pair, reason: `无法解析颜色: ${fgValue} / ${bgValue}` });
      continue;
    }
    const ratio = contrast(fg, bg);
    const ok = ratio >= pair.min;
    results.push({ theme, ...pair, fgValue, bgValue, ratio, ok });
    if (!ok) failures.push({ theme, pair, ratio });
  }
}

// Every theme variant must define the complete token set (otherwise a token
// silently falls back to another theme's color).
const required = new Set(Object.keys(sets.darkDefault));
const coverageIssues = [];
for (const name of ['lightMedia', 'lightExplicit', 'darkExplicit']) {
  for (const token of required) {
    if (!(token in sets[name])) coverageIssues.push(`${name} 缺少 --pp-color-${token}`);
  }
}

if (jsonMode) {
  process.stdout.write(
    `${JSON.stringify({ themePath, results, failures, coverageIssues }, null, 2)}\n`,
  );
} else {
  process.stdout.write(`主题 token 对比度检查：${themePath}\n\n`);
  for (const theme of themeNames) {
    process.stdout.write(`== ${theme} ==\n`);
    for (const row of results.filter((item) => item.theme === theme)) {
      const status = row.ok ? 'PASS' : 'FAIL';
      process.stdout.write(
        `  [${status}] ${row.fg} on ${row.bg}: ${row.ratio.toFixed(2)}:1 (min ${row.min}) — ${row.note}\n`,
      );
    }
  }
  if (coverageIssues.length > 0) {
    process.stdout.write('\n主题覆盖问题：\n');
    for (const issue of coverageIssues) process.stdout.write(`  - ${issue}\n`);
  }
  if (failures.length > 0) {
    process.stdout.write(`\nFAILED: ${failures.length} 项对比度/解析问题\n`);
    for (const failure of failures) {
      if (failure.reason) {
        process.stdout.write(`  - [${failure.theme}] ${failure.pair.fg}/${failure.pair.bg}: ${failure.reason}\n`);
      } else {
        process.stdout.write(
          `  - [${failure.theme}] ${failure.pair.fg}/${failure.pair.bg}: ${failure.ratio.toFixed(2)}:1 < ${failure.pair.min}\n`,
        );
      }
    }
    process.stderr.write('contrast-check: 未通过\n');
    process.exitCode = 1;
  } else if (coverageIssues.length > 0) {
    process.stderr.write('contrast-check: token 覆盖不完整\n');
    process.exitCode = 1;
  } else {
    process.stdout.write(`\nOK: ${results.length} 组 token 对比度全部达标\n`);
  }
}

if (jsonMode && (failures.length > 0 || coverageIssues.length > 0)) {
  process.exitCode = 1;
}
