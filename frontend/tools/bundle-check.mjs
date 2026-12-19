#!/usr/bin/env node
/**
 * Bundle size report for the console build (`apps/console/dist`).
 *
 * - Reads JS/CSS emitted by Vite, reports raw + gzip sizes, and the largest
 *   chunks, ignoring `.map` source maps.
 * - Thresholds are advisory by default (exit 0, prints WARN lines). Pass
 *   `--strict` to exit 1 when any budget is exceeded.
 * - If `dist/` does not exist yet the script skips cleanly (exit 0).
 *
 * Usage (from frontend/):
 *   node tools/bundle-check.mjs
 *   node tools/bundle-check.mjs --strict
 *   node tools/bundle-check.mjs --json
 *
 * Env overrides (KiB):
 *   BUNDLE_MAX_JS_GZIP_KB     default 250
 *   BUNDLE_MAX_CSS_GZIP_KB    default 30
 *   BUNDLE_MAX_TOTAL_GZIP_KB  default 300
 */
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, extname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

const here = dirname(fileURLToPath(import.meta.url));
const distDir = join(here, '..', 'apps', 'console', 'dist');
const strict = process.argv.includes('--strict');
const jsonMode = process.argv.includes('--json');

const budgets = {
  jsGzipKb: Number(process.env.BUNDLE_MAX_JS_GZIP_KB ?? 250),
  cssGzipKb: Number(process.env.BUNDLE_MAX_CSS_GZIP_KB ?? 30),
  totalGzipKb: Number(process.env.BUNDLE_MAX_TOTAL_GZIP_KB ?? 300),
};

if (!existsSync(distDir) || !existsSync(join(distDir, 'index.html'))) {
  process.stdout.write(
    `bundle-check: 未找到 ${distDir}/index.html，跳过（先运行 pnpm build:web）\n`,
  );
  process.exit(0);
}

function walk(dir) {
  const files = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) files.push(...walk(full));
    else files.push(full);
  }
  return files;
}

const toKiB = (bytes) => bytes / 1024;
const files = walk(distDir);
const assets = files.filter((file) => !file.endsWith('.map'));

const totals = { jsRaw: 0, jsGzip: 0, cssRaw: 0, cssGzip: 0, otherRaw: 0, otherGzip: 0 };
const chunks = [];

for (const file of assets) {
  const buffer = readFileSync(file);
  const gzip = gzipSync(buffer, { level: 9 });
  const extension = extname(file);
  if (extension === '.js' || extension === '.mjs') {
    totals.jsRaw += buffer.length;
    totals.jsGzip += gzip.length;
    chunks.push({
      file: relative(distDir, file),
      rawKb: toKiB(buffer.length),
      gzipKb: toKiB(gzip.length),
    });
  } else if (extension === '.css') {
    totals.cssRaw += buffer.length;
    totals.cssGzip += gzip.length;
  } else {
    totals.otherRaw += buffer.length;
    totals.otherGzip += gzip.length;
  }
}

const totalGzip = totals.jsGzip + totals.cssGzip + totals.otherGzip;
const totalRaw = totals.jsRaw + totals.cssRaw + totals.otherRaw;
const mapFiles = files.length - assets.length;

const checks = [
  {
    name: 'JS gzip',
    valueKb: toKiB(totals.jsGzip),
    budgetKb: budgets.jsGzipKb,
  },
  {
    name: 'CSS gzip',
    valueKb: toKiB(totals.cssGzip),
    budgetKb: budgets.cssGzipKb,
  },
  {
    name: 'total gzip',
    valueKb: toKiB(totalGzip),
    budgetKb: budgets.totalGzipKb,
  },
];
for (const check of checks) check.exceeded = check.valueKb > check.budgetKb;

chunks.sort((a, b) => b.gzipKb - a.gzipKb);

const report = {
  distDir,
  fileCount: assets.length,
  mapFilesExcluded: mapFiles,
  js: { rawKb: toKiB(totals.jsRaw), gzipKb: toKiB(totals.jsGzip) },
  css: { rawKb: toKiB(totals.cssRaw), gzipKb: toKiB(totals.cssGzip) },
  total: { rawKb: toKiB(totalRaw), gzipKb: toKiB(totalGzip) },
  budgets,
  checks,
  largestChunks: chunks.slice(0, 8).map((chunk) => ({
    file: chunk.file,
    rawKb: Number(chunk.rawKb.toFixed(1)),
    gzipKb: Number(chunk.gzipKb.toFixed(1)),
  })),
};

const formatKb = (kb) => `${kb.toFixed(1)} KiB`;

if (jsonMode) {
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
} else {
  process.stdout.write(`console 构建包体：${distDir}\n`);
  process.stdout.write(`  文件 ${assets.length} 个（忽略 ${mapFiles} 个 .map）\n`);
  process.stdout.write(
    `  JS    原始 ${formatKb(report.js.rawKb)} / gzip ${formatKb(report.js.gzipKb)}（预算 ${budgets.jsGzipKb}）\n`,
  );
  process.stdout.write(
    `  CSS   原始 ${formatKb(report.css.rawKb)} / gzip ${formatKb(report.css.gzipKb)}（预算 ${budgets.cssGzipKb}）\n`,
  );
  process.stdout.write(
    `  其他  原始 ${formatKb(toKiB(totals.otherRaw))} / gzip ${formatKb(toKiB(totals.otherGzip))}\n`,
  );
  process.stdout.write(
    `  合计  原始 ${formatKb(report.total.rawKb)} / gzip ${formatKb(report.total.gzipKb)}（预算 ${budgets.totalGzipKb}）\n`,
  );
  process.stdout.write('\n最大 JS 分块（gzip）:\n');
  for (const chunk of report.largestChunks) {
    process.stdout.write(
      `  ${chunk.gzipKb.toFixed(1).padStart(7)} KiB  ${chunk.file}  (原始 ${chunk.rawKb.toFixed(1)} KiB)\n`,
    );
  }
  const exceeded = checks.filter((check) => check.exceeded);
  if (exceeded.length > 0) {
    process.stdout.write('\nWARN: 超过包体预算\n');
    for (const check of exceeded) {
      process.stdout.write(
        `  - ${check.name}: ${formatKb(check.valueKb)} > ${check.budgetKb} KiB\n`,
      );
    }
    if (strict) {
      process.stderr.write('bundle-check: strict 模式下超预算失败\n');
      process.exitCode = 1;
    } else {
      process.stdout.write('（默认不阻塞；加 --strict 可作为门禁）\n');
    }
  } else {
    process.stdout.write('\nOK: 所有包体预算达标\n');
  }
}

if (jsonMode && strict && checks.some((check) => check.exceeded)) {
  process.stderr.write('bundle-check: strict 模式下超预算失败\n');
  process.exitCode = 1;
}
