import { createServer, type Server } from 'node:http';
import { adminToken, expect, isMockMode, test } from './support/test';

/**
 * Full real-backend page checks. These tests mutate a disposable backend
 * (create a source, an entry, an account) and are opt-in via E2E_FULL=1 in
 * addition to E2E_BASE_URL + E2E_ADMIN_TOKEN, so the default real-backend
 * smoke run stays read-only.
 */
const CLASH_YAML = `proxies:
  - name: e2e-ss
    type: ss
    server: e2e-ss.example.com
    port: 8388
    cipher: aes-256-gcm
    password: e2e-secret
  - name: e2e-vmess
    type: vmess
    server: e2e-vm.example.com
    port: 443
    uuid: 11111111-1111-1111-1111-111111111111
    alterId: 0
    cipher: auto
    tls: true
    servername: e2e-vm.example.com
    network: ws
    ws-opts:
      path: /ws
`;

const REFRESH_TIMEOUT_MS = 15_000;

test.describe('真实后端页面闭环', () => {
  test.skip(isMockMode(), '设置 E2E_BASE_URL 指向已启动的 proxy-pool 服务后运行');
  test.skip(
    process.env.E2E_FULL !== '1',
    '该用例会写入测试数据；设置 E2E_FULL=1 后运行（请指向一次性数据目录的后端）',
  );

  test('来源/节点/端口/设置/诊断页面走真实数据', async ({ page, request }) => {
    const token = adminToken();
    test.skip(!token, '真实后端模式需要设置 E2E_ADMIN_TOKEN');

    const server: Server = createServer((_req, res) => {
      res.writeHead(200, { 'content-type': 'text/yaml; charset=utf-8' });
      res.end(CLASH_YAML);
    });
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const address = server.address();
    if (!address || typeof address === 'string') {
      server.close();
      throw new Error('fixture server did not bind a TCP port');
    }

    const headers = { Authorization: `Bearer ${token}` };
    const stamp = Date.now();
    const sourceName = `e2e-real-source-${stamp}`;
    const entryName = `e2e-real-entry-${stamp}`;
    const port = 30_000 + Math.floor(Math.random() * 10_000);
    let sourceId: number | undefined;
    let sourceRevision: string | undefined;
    let entryId: number | undefined;
    let entryRevision: string | undefined;

    try {
      // --- seed via the real API -------------------------------------------
      const srcResp = await request.post('/api/v1/sources', {
        headers,
        data: {
          name: sourceName,
          url: `http://127.0.0.1:${address.port}/clash.yaml`,
          kind: 'url',
        },
      });
      expect(srcResp.status(), await srcResp.text()).toBe(201);
      const source = (await srcResp.json()) as { id: number; revision: string };
      sourceId = source.id;
      sourceRevision = source.revision;

      const refreshResp = await request.post(`/api/v1/sources/${sourceId}/refresh`, {
        headers: { ...headers, 'Idempotency-Key': `e2e-refresh-${stamp}` },
        data: {},
      });
      expect(refreshResp.status(), await refreshResp.text()).toBe(202);
      const refreshOp = (await refreshResp.json()) as { id: string };

      await expect
        .poll(
          async () => {
            const r = await request.get(`/api/v1/operations/${refreshOp.id}`, { headers });
            const body = (await r.json()) as { state?: string };
            return body.state;
          },
          { timeout: REFRESH_TIMEOUT_MS, intervals: [100, 200, 300] },
        )
        .toBe('succeeded');

      const snapshotResp = await request.get('/api/v1/snapshot', { headers });
      expect(snapshotResp.status()).toBe(200);
      const snapshot = (await snapshotResp.json()) as {
        nodes?: { name?: string }[];
      };
      const nodeNames = (snapshot.nodes ?? []).map((n) => n.name);
      expect(nodeNames).toEqual(expect.arrayContaining(['e2e-ss', 'e2e-vmess']));

      const entryResp = await request.post('/api/v1/entries', {
        headers,
        data: {
          name: entryName,
          listen_host: '127.0.0.1',
          port,
          mode: 'random',
          strategy: 'rotate',
          enabled: true,
        },
      });
      expect(entryResp.status(), await entryResp.text()).toBe(201);
      const entry = (await entryResp.json()) as {
        id: number;
        revision: string;
        listener?: { state?: string };
      };
      entryId = entry.id;
      entryRevision = entry.revision;

      await expect
        .poll(
          async () => {
            const r = await request.get(`/api/v1/entries/${entryId}`, { headers });
            const body = (await r.json()) as {
              listener?: { state?: string };
              revision?: string;
            };
            if (body.revision) entryRevision = body.revision;
            return body.listener?.state;
          },
          { timeout: 10_000, intervals: [100, 200, 300] },
        )
        .toBe('running');

      const accountResp = await request.post(`/api/v1/entries/${entryId}/accounts`, {
        headers,
        data: { username: 'e2e-user' },
      });
      expect(accountResp.status(), await accountResp.text()).toBe(201);

      // --- browser checks against the real pages --------------------------
      await page.goto('/login');
      await page.getByLabel('管理员 token').fill(token!);
      await page.getByRole('button', { name: '登录', exact: true }).click();
      await expect(page).toHaveURL(/\/$/);
      await expect(page.getByRole('heading', { name: '概览', exact: true })).toBeVisible();

      await page.goto('/sources');
      await expect(page.getByRole('heading', { name: '来源', exact: true })).toBeVisible();
      await expect(page.getByText(sourceName, { exact: false }).first()).toBeVisible();

      await page.goto(`/sources/${sourceId}`);
      await expect(page.getByRole('heading', { name: sourceName, exact: true })).toBeVisible();
      await expect(page.getByRole('heading', { name: '刷新历史', exact: true })).toBeVisible();

      await page.goto('/nodes');
      await expect(page.getByRole('heading', { name: '节点', exact: true })).toBeVisible();
      await expect(page.getByText('e2e-ss', { exact: true }).first()).toBeVisible();
      const ssRow = page
        .getByRole('table', { name: '节点列表' })
        .getByRole('row')
        .filter({ hasText: 'e2e-ss' })
        .first();
      // The row must report its own current measurement state and the direct
      // baseline separately; neither may be borrowed from the other.
      await expect(ssRow.getByTestId('node-effective-latency')).toHaveText(
        '未测',
      );
      await expect(ssRow.getByTestId('node-direct-baseline')).toHaveText(
        /^直连基线\s+未测$/,
      );

      await page.goto('/ports');
      await expect(page.getByRole('heading', { name: '端口条目', exact: true })).toBeVisible();
      await expect(page.getByText(entryName, { exact: true }).first()).toBeVisible();
      await page.getByRole('button', { name: `管理 ${entryName} 的账号` }).click();
      await expect(page.getByText('e2e-user', { exact: false }).first()).toBeVisible();
      await page.getByRole('button', { name: '显示 e2e-user 的密码' }).click();
      await expect(
        page.getByRole('textbox', { name: 'e2e-user 的密码' }),
      ).toHaveValue(/.+/);

      await page.goto('/settings');
      await expect(page.getByRole('heading', { name: '设置', exact: true })).toBeVisible();
      await expect(page.getByRole('form', { name: '设置' })).toBeVisible();

      await page.goto('/diagnostics');
      await expect(page.getByRole('heading', { name: '诊断', exact: true })).toBeVisible();

      await page.goto('/events');
      await expect(page.getByRole('heading', { name: '事件', exact: true })).toBeVisible();

      await page.goto('/logs');
      await expect(page.getByRole('heading', { name: '日志', exact: true })).toBeVisible();
    } finally {
      // Best-effort cleanup so the test can be re-run against the same backend.
      try {
        if (entryId !== undefined) {
          const r = await request.get(`/api/v1/entries/${entryId}`, { headers });
          if (r.ok()) {
            const body = (await r.json()) as { revision?: string };
            await request.delete(`/api/v1/entries/${entryId}`, {
              headers: { ...headers, 'If-Match': `"${body.revision ?? entryRevision}"` },
            });
          }
        }
      } catch {
        // cleanup is best effort
      }
      try {
        if (sourceId !== undefined) {
          const r = await request.get(`/api/v1/sources/${sourceId}`, { headers });
          if (r.ok()) {
            const body = (await r.json()) as { revision?: string };
            await request.delete(`/api/v1/sources/${sourceId}`, {
              headers: { ...headers, 'If-Match': `"${body.revision ?? sourceRevision}"` },
            });
          }
        }
      } catch {
        // cleanup is best effort
      }
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
