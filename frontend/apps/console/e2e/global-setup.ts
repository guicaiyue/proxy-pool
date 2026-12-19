import { existsSync } from 'node:fs';
import { chromium } from '@playwright/test';

const SYSTEM_CHROME_CANDIDATES = [
  '/usr/bin/google-chrome-stable',
  '/usr/bin/google-chrome',
  '/usr/bin/chromium',
  '/usr/bin/chromium-browser',
  '/snap/bin/chromium',
  '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
];

/**
 * Fail fast with an actionable message when no Chromium can be launched,
 * instead of a stack trace from browserType.launch. `playwright.config.ts`
 * already points Playwright at a system Chrome when the bundled browser is
 * missing, so this only triggers when neither is available.
 */
export default function globalSetup(): void {
  if (existsSync(chromium.executablePath())) return;

  const explicit = process.env.E2E_CHROME_PATH?.trim();
  if (explicit && existsSync(explicit)) return;

  if (SYSTEM_CHROME_CANDIDATES.some((candidate) => existsSync(candidate))) return;

  throw new Error(
    [
      '无法启动 E2E：未找到可用的 Chromium。',
      '解决方法（任选其一）：',
      '  1) 安装 Playwright 浏览器：pnpm --filter proxy-pool-frontend exec playwright install chromium',
      '  2) 使用本机 Chrome/Chromium：export E2E_CHROME_PATH=/usr/bin/google-chrome-stable',
      '  3) 如本机已安装但路径不同，同样用 E2E_CHROME_PATH 指向可执行文件。',
    ].join('\n'),
  );
}
