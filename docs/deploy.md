# 部署指南（proxy-pool / poold）

`poold` 是单进程二进制：内嵌控制面 API、内嵌前端（构建时复制到 `backend/internal/web/dist`）、sing-box outbound 引擎、每个端口条目自持的 SOCKS5/HTTP CONNECT 监听、SQLite（单文件 WAL）、来源刷新与探测调度。没有独立数据库、Redis 或 sidecar。

本文覆盖 systemd（裸机/NAS 主机）与 Docker / docker-compose（含 NAS 容器管理器）两种方式，以及端口、网络、备份恢复、优雅关停与升级注意。

---

## 1. 运行参数与环境变量

| flag | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--listen` | `POOL_LISTEN_ADDR` | `127.0.0.1:8080` | 控制面 HTTP 监听地址。**默认只监听本机回环**，不要裸露到公网；需要远程访问时请走反向代理/Tailscale/WireGuard。 |
| `--data-dir` | `POOL_DATA_DIR` | `./data` | 数据目录：`pool.db`（含 settings/pepper）、`pool.db-wal`、`pool.db-shm`；目录权限 `0700`，数据库文件 `0600`。 |
| — | `POOL_ADMIN_TOKEN` | 空 | 管理端 Bearer token。为空时所有 `/api/**` 请求返回 401（仅 `/healthz`、`/readyz` 与静态前端可访问）。 |
| `--admin-token-file` | `POOL_ADMIN_TOKEN_FILE` | 空 | 从文件读取 token（去除首尾空白）。`POOL_ADMIN_TOKEN` 非空时优先。推荐用文件，避免出现在进程环境里。 |
| `--log-level` | `POOL_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error`。日志为 JSON 写 stderr。 |
| — | `POOL_CORS_ORIGINS` | 空（关闭） | 逗号分隔的允许来源（如 `https://pool.example.com`）；默认不启用 CORS。 |
| — | `POOL_HEALTHCHECK_URL` | 空 | 覆盖 `-healthcheck` 探测地址（默认由 `--listen` 推导出的 `http://127.0.0.1:<port>/healthz`）。 |
| `--version` | — | — | 打印版本、commit、Go 与 sing-box 版本后退出。 |
| `--healthcheck` | — | — | 本地 GET `/healthz`，成功退出 0，失败退出 1；供 distroless 镜像 HEALTHCHECK 使用。 |

鉴权：除 `/healthz`、`/readyz` 与前端静态资源外，`/api/v1/**` 全部要求 `Authorization: Bearer <token>`（常量时间比较）。不使用 cookie/CSRF。前端 token 存在内存/sessionStorage。

健康检查：

- `GET /healthz`：进程存活，始终 200。
- `GET /readyz`：能读取 settings 且引擎不处于 `failed` 时 200，否则 503（Problem JSON）。

---

## 2. 端口与网络

- **控制面**：默认 `127.0.0.1:8080`。API 本身不终止 TLS；对外暴露时放在 Caddy/Nginx/Tailscale Serve 之后，并确保代理对 SSE 关闭缓冲：
  - `GET /api/v1/stream` 使用 `text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`，服务端每 15s 发 `: ping`。Nginx 需 `proxy_buffering off; proxy_read_timeout 3600s;`（或更长），否则事件会被缓冲、连接会被提前切断。
  - 客户端断开或慢消费者（订阅缓冲 64 条满）会被服务端断开；前端用 `Last-Event-ID` 重连回放，落后超过 1000 条会先收到 `stream.gap`，随后应重新拉 `/snapshot` 与 `/node-status`。
- **代理入口端口**：每个端口条目（entry）创建一个自持 listener（混合 SOCKS5 + HTTP CONNECT，HTTP 绝对 URI 请求返回 405）。`listen_host` 决定绑定地址：
  - 仅本机使用：`127.0.0.1`（默认）。
  - 局域网/容器外访问：`0.0.0.0` 或具体网卡 IP。**Docker 中必须设为 `0.0.0.0` 才会被端口映射转发**；只填 `127.0.0.1` 时容器内可达、宿主机不可达。
  - 端口范围 `1..65535`，同一 host+port 不允许条目冲突（409 `port_in_use`）；绑定失败时条目进入 `listener.state=error` 并按 5s→60s 退避重试，不影响其他条目与引擎。
  - 运行在非 root 且无 `CAP_NET_BIND_SERVICE`（systemd 单元与 compose 都放弃了全部 capability）时，**只能绑定 ≥1024 的端口**。需要 80/443 等低端口时，二选一：条目改用高位端口再由 iptables/nginx 转发；或给 systemd 加 `AmbientCapabilities=CAP_NET_BIND_SERVICE`。
- **Docker 端口映射**：只映射实际使用的入口端口。NAS 上常用一段连续区间（例如 `21000-21099`），在 compose 的 `ports` 中按需取消注释。映射区间内的每个端口都要在条目里真实创建；未使用的端口会白占宿主端口。
- **IPv6**：`listen_host` 填 `0.0.0.0` 只监听 IPv4；需要双栈时给条目用 `::`（或分别建 IPv4/IPv6 条目），容器需启用 IPv6 网络。
- **时间同步**：健康冷却/退避与来源 `next_attempt_at` 依赖系统时钟，确保 NTP 正常。
- **DNS**：节点域名由 sing-box outbound 远端解析，poold 本机只需能解析订阅 URL 与探测地址（`settings.probe_latency_urls` 与 `settings.probe_ip_urls` 里的全部目标；单值 `probe_latency_url`/`probe_ip_url` 只是首项镜像）。

---

## 3. systemd（裸机 / 宿主机 / 群晖等带 systemd 的 NAS）

文件：`backend/deploy/proxy-pool.service`。要点：`ProtectSystem=strict`、唯一可写路径 `/var/lib/proxy-pool`、`StateDirectory=proxy-pool`、清空 capability、`TimeoutStopSec=30s`、`KillSignal=SIGTERM`、`LimitNOFILE=65536`。

```bash
# 1. 构建（前端产物已被内嵌；也可直接用 make build）
cd /path/to/proxy-pool
make build                     # 生成 backend/bin/poold，并把 web dist 拷进 backend/internal/web/dist
sudo install -m 0755 backend/bin/poold /usr/local/bin/poold

# 2. 专用用户与目录
sudo useradd --system --home-dir /var/lib/proxy-pool --shell /usr/sbin/nologin proxy-pool
sudo install -d -o proxy-pool -g proxy-pool -m 0700 /var/lib/proxy-pool
sudo install -d -o root -g root -m 0750 /etc/proxy-pool

# 3. 管理 token（root 所有、仅 proxy-pool 组可读；避免写进命令行历史）
printf '%s' "$(openssl rand -hex 32)" | sudo tee /etc/proxy-pool/admin-token >/dev/null
sudo chown root:proxy-pool /etc/proxy-pool/admin-token
sudo chmod 0640 /etc/proxy-pool/admin-token
cat <<'ENV' | sudo tee /etc/proxy-pool/poold.env >/dev/null
POOL_ADMIN_TOKEN_FILE=/etc/proxy-pool/admin-token
POOL_LOG_LEVEL=info
ENV
sudo chmod 0640 /etc/proxy-pool/poold.env
sudo chown root:proxy-pool /etc/proxy-pool/poold.env

# 4. 安装并启动
sudo install -m 0644 backend/deploy/proxy-pool.service /etc/systemd/system/proxy-pool.service
sudo systemctl daemon-reload
sudo systemctl enable --now proxy-pool
systemctl status proxy-pool

# 5. 验证
TOKEN=$(sudo cat /etc/proxy-pool/admin-token)
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/readyz
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/status
```

- 日志：`journalctl -u proxy-pool -f`（JSON 行）。
- 修改监听地址/日志级别：编辑 `/etc/proxy-pool/poold.env` 或 `ExecStart` 覆盖（注意 `EnvironmentFile` 中同名变量优先于单元里未写死的默认）。
- 只想对局域网开放控制面：`--listen 0.0.0.0:8080` + 防火墙白名单/反向代理鉴权，但务必保留 Bearer token 且不要暴露到公网。
- 升级：先 `systemctl stop proxy-pool` **冷备份整个数据目录**（含 `pool.db` 及可能存在的 `pool.db-wal`/`pool.db-shm` 和 `blobs/`），再替换 `/usr/local/bin/poold` → `systemctl start proxy-pool`。迁移在启动时自动执行（单一基线 `0001_init.sql`；v10 库首次启动由 `upgradeLegacySchema` 一次性删旧链三表并收敛表结构）；**第五步收敛后的库不含旧 `chains` 三表与 `entries.mode/chain_id` 等列，v2026.12.31 及更早的旧二进制无法打开；回滚旧二进制必须先停服务、用升级前冷备份的整个数据目录整体替换 `data`（含 WAL/SHM），再切回旧二进制启动，绝不能只换二进制**。v10 之前的老库不支持直接升级，需先跑 v2026.12.31 或重建。

---

## 4. Docker / docker-compose（含 NAS 容器管理器）

文件：`backend/deploy/Dockerfile`（构建上下文必须是**仓库根目录**）、根目录 `docker-compose.yml`、根目录 `.dockerignore`。

镜像构建：

- 阶段 1（`node:24`，`ARG NODE_VERSION` 与 `frontend/.nvmrc` 一致；corepack/pnpm 12.16.1 由 `frontend/package.json` 的 `packageManager` 固定）：先 COPY `frontend/package.json`、`pnpm-lock.yaml`、`pnpm-workspace.yaml`、`.npmrc` 以及全部 workspace 清单（`apps/console`、`packages/api-client`、`packages/config`、`packages/ui`），再 `pnpm install --frozen-lockfile`，随后 COPY 前端源码并 `pnpm build:web`，产物在 `frontend/apps/console/dist`。清单先拷贝是为了让依赖安装层与源码变更解耦。
- 阶段 2（`golang:1.26`，`ARG GO_VERSION` 来自 `backend/go.mod` 的 `go 1.26.0` 归一化值）：先 `COPY backend/go.mod backend/go.sum` + `go mod download`，再拷入 `backend/`，把阶段 1 的 `dist` 覆盖到 `backend/internal/web/dist`。`CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath`（现代 SQLite 驱动为纯 Go，无需 cgo）。sing-box build tags 的唯一来源是 `backend/deploy/singbox-tags.txt`（当前 `with_quic,with_utls,with_wireguard`）：Makefile 通过 `--build-arg SINGBOX_TAGS=...` 传入，Dockerfile 在 `build` 阶段**重新声明** `ARG SINGBOX_TAGS`（全局 ARG 只在 `FROM` 行可见，不重声明会导致 tags 为空），并在构建时与仓库内 tags 文件比对，不一致/为空直接失败。`VERSION`/`COMMIT`/`DATE` 通过 `-ldflags -X .../internal/buildinfo.*` 注入；`--version` 打印 version/commit/go/sing-box，`DATE` 通过 OCI label 查看。
- 阶段 3：`gcr.io/distroless/static-debian12:nonroot` + CA 证书 + tzdata，无 shell；`/data` 归非 root（65532:65532），`VOLUME /data`，`EXPOSE 8080`，`HEALTHCHECK` 调用 `poold -healthcheck`。默认 `POOL_LISTEN_ADDR=0.0.0.0:8080`、`POOL_DATA_DIR=/data`。最终阶段重新声明 `ARG VERSION/COMMIT/DATE/SOURCE_URL` 后写入 OCI labels：`org.opencontainers.image.{version,revision,created,source}`。

构建配置单一来源（`make check-build-config` 只读校验，CI 的 `check-build-config` job 也跑它）：

| 配置 | 唯一来源 | Dockerfile / Makefile / CI 对齐方式 |
| --- | --- | --- |
| Node 版本 | `frontend/.nvmrc`（`24`） | Makefile `NODE_VERSION`、Dockerfile `ARG NODE_VERSION`、CI `node-version-file` |
| Go 版本 | `backend/go.mod`（`go 1.26.0` → `1.26`） | Makefile `GO_VERSION`、Dockerfile `ARG GO_VERSION`、CI `go-version-file` |
| pnpm 版本 | `frontend/package.json` 的 `packageManager` | CI `pnpm/action-setup` 读取 `package_json_file: frontend/package.json` |
| sing-box tags | `backend/deploy/singbox-tags.txt` | Makefile `SINGBOX_TAGS`、Dockerfile `ARG SINGBOX_TAGS` 默认值与 build 阶段重声明 |

本地构建与冒烟（`image` 目标默认取当前 git 的完整 `COMMIT` 与提交时间 `DATE`，缺 git 信息会报错退出）：

```bash
# 默认：proxy-pool:dev，加载到本机 docker
make image
make image-smoke

# 显式参数（与 CI 冒烟传参一致）
make image IMAGE=proxy-pool TAG=verify VERSION=verify \
  COMMIT="$(git rev-parse HEAD)" DATE="$(git show -s --format=%cI HEAD)" \
  SOURCE_URL="https://github.com/guicaiyue/proxy-pool"
make image-smoke IMAGE=proxy-pool TAG=verify VERSION=verify \
  COMMIT="$(git rev-parse HEAD)" DATE="$(git show -s --format=%cI HEAD)" \
  SOURCE_URL="https://github.com/guicaiyue/proxy-pool"
```

`make image` 的变量：`IMAGE`/`TAG`/`VERSION`/`COMMIT`/`DATE`/`SOURCE_URL`/`PLATFORMS`（默认 `linux/amd64`）/`LOAD`（默认 1）/`PUSH`（默认 0）/`EXTRA_TAGS`（空格分隔的额外 tag）/`CACHE_FROM`/`CACHE_TO`（原样传给 buildx，如 `type=gha,scope=image`）。`PUSH=1` 与 `LOAD=1` 不能同时设置；`LOAD=1` 时不支持多平台。`image-smoke` 会以只读根文件系统、非 root 65532、`cap_drop ALL`、`no-new-privileges` 启动临时容器并验证 `/healthz`、`/readyz`、无 token 401 / 带 token 200、`poold --version` 与 OCI labels，结束后清理临时容器和卷。

本地构建默认把 `go env GOPROXY` 作为可选 build-arg 传给 Dockerfile（可用 `GOPROXY=... make image` 覆盖；空值回退 Go 默认代理），避免本机 Go 代理配置（如国内镜像）与容器内默认 `proxy.golang.org` 不一致导致 `go mod download` 失败。

```bash
# 1. 管理 token 写入项目目录的 .env（compose 读取；.env 已在 .gitignore）
printf 'POOL_ADMIN_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env
chmod 600 .env

# 2. 构建并启动
docker compose up -d --build
docker compose ps
docker compose logs -f proxy-pool

# 3. 验证
TOKEN=$(sed -n 's/^POOL_ADMIN_TOKEN=//p' .env)
curl -s http://127.0.0.1:8080/healthz
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/v1/status
```

compose 已配置：`read_only: true`、`tmpfs: [/tmp]`、`cap_drop: [ALL]`、`no-new-privileges`、`user: 65532:65532`、`init: true`、`stop_grace_period: 30s`、JSON 日志轮转。控制面仅发布到 `127.0.0.1:8080`。

**为什么 compose 用环境变量而不是 `secrets:` 文件**：非 Swarm 模式下 Docker Compose 的 file secret 是保留宿主属主/权限的 bind mount，`chmod 600` 的 root 文件对容器内 `65532` 用户不可读（`poold` 会报 `read admin token file: permission denied` 并重启）。因此根 compose 要求 `POOL_ADMIN_TOKEN`（可写入与 compose 同目录的 `.env` 或从执行环境传入）；`POOL_ADMIN_TOKEN_FILE` 仍适用于 systemd 等由服务用户拥有文件的场景。

compose 的可参数化项（均可选）：`PROXY_POOL_IMAGE`（默认 `proxy-pool`）、`PROXY_POOL_TAG`（默认 `dev`）、`PROXY_POOL_VERSION`（默认 `dev`）、`PROXY_POOL_COMMIT`（默认空）、`PROXY_POOL_DATE`（默认空）。不设置任何变量时 `docker compose up -d --build` 仍构建并使用本地 `proxy-pool:dev`。`NODE_VERSION`/`GO_VERSION`/`SINGBOX_TAGS` 不通过 compose 传入，沿用 Dockerfile 默认值（与单一来源对齐，由 `make check-build-config` 校验）。

需要拉取已发布镜像（GHCR）时，**必须**显式设置 `PROXY_POOL_IMAGE` 与 `PROXY_POOL_TAG`（完整 40 位 sha）；默认的 `proxy-pool:dev` 是本地构建 tag，不适用于 pull：

```bash
export PROXY_POOL_IMAGE=ghcr.io/<owner>/proxy-pool
export PROXY_POOL_TAG=<40-char-commit-sha>
docker compose pull proxy-pool
# 升级前如跨数据库结构变更（如第五步单基线收敛），先 down 停容器并冷备份整个 data 卷目录（含 -wal/-shm）
docker compose up -d proxy-pool
```

NAS / 容器管理器注意：

- **命名卷权限**：镜像中 `/data` 已是 65532:65532，新建命名卷会继承该权限，非 root 可写。若改用宿主机绑定挂载（如 `/volume1/docker/proxy-pool/data:/data`），先在宿主机执行 `chown -R 65532:65532 /volume1/docker/proxy-pool/data`，否则 SQLite 无法建库（启动失败并报 open store 错误）。
- **端口范围**：默认只映射 8080。在 Web UI 里为实际使用的入口端口加端口映射（例如宿主 `21000` → 容器 `21000`）；条目 `listen_host` 必须是 `0.0.0.0`。宿主机端口被占用时容器启动不会失败，而是该条目 `listener.state=error`、`code=port_in_use` 并自动退避重试。
- **网络模式**：bridge 模式下按端口映射发布；host 模式（群晖可用）则直接暴露条目端口，注意与宿主机其他服务冲突。不要用 `network_mode: service:...` 共享网络栈后再映射端口。
- NAS 的 Container Manager 对 `read_only`/`cap_drop`/`user` 支持程度不同：若 UI 不识别 compose 字段，可在“项目/Compose”方式导入根目录 `docker-compose.yml`，或只用镜像默认（非 root）+ 手动指定卷和端口。
- 反向代理（NAS 自带反代、Caddy、Nginx）：只反代 `127.0.0.1:8080`；SSE 需关闭响应缓冲并设置足够长的读超时；保持 `Authorization` 头透传，不要改成 Cookie 鉴权（API 不读 Cookie）。
- 不要给容器加 `SYS_ADMIN`/`NET_ADMIN` 等能力；代理协议在用户态实现，不需要改宿主网络栈。

反向代理示例（Caddy）：

```caddyfile
pool.example.com {
    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1
    }
}
```

Nginx 关键片段：

```nginx
location /api/v1/stream {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_buffering off;
    proxy_cache off;
    proxy_read_timeout 3600s;
}
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Authorization $http_authorization;
    proxy_set_header Host $host;
}
```

---

### 4.1 CI 与 GHCR 发布（无自动部署）

CI 合并为单文件 `.github/workflows/ci.yml`（旧 `backend.yml`/`web.yml` 已删除，且不设 `paths:` 过滤）：

- 触发：`push`（所有分支与 tag）、`pull_request`、每日 `schedule`（`0 18 * * *`，仅跑 e2e）、`workflow_dispatch`（`publish` 布尔输入，默认 `false`）。
- 检查 job：`check-build-config`（`make check-build-config` + `make check-skill`）、`check-go`（gofmt/vet/golangci-lint v2.16.0/archtest/unit + `make check-api` + `make build-backend`）、`check-web`（`pnpm install --frozen-lockfile` + `make check-web` + `make build-web`）、`image`（needs 前三个）、`e2e`（schedule 或 workflow_dispatch）。
- 发布策略（保守）：
  - 普通分支 push、默认分支 push、PR、`workflow_dispatch` 且 `publish=false`：只构建镜像 + 跑 `image-smoke`，**不推送、不移动 `latest`**。
  - 仅 `push` 的 `v*` tag，或 `workflow_dispatch` 且 `inputs.publish == true` 才推送；必须先通过冒烟，之后才登录并推送。
  - 推送 tag 始终包含**完整 40 位 commit SHA**（不可变、用于回滚）；release 时额外推 `latest`，`v*` tag 事件再推 `${{ github.ref_name }}` 版本 tag。非 `v*` tag 的 dispatch publish 只推完整 sha + `latest`（不把 12 位截短作为唯一 tag）。
- 镜像名：默认 `ghcr.io/<owner>/<repo>`（自动转小写）；可用仓库变量 `REGISTRY`、`IMAGE_NAME` 覆盖（同样转小写）。仅 release 时用 `github.actor` + `github.token` 登录默认 GHCR，不新增自定义 secret；fork PR 为只读 token 且不推送。**若把 `REGISTRY` 改为非 ghcr.io 的仓库，需自行调整 workflow 的登录凭据（当前不引入额外 secrets）。**
- 构建参数：`VERSION`（`v*` tag 时为 tag 名；否则为完整 commit sha）、`COMMIT`（`git rev-parse HEAD` 完整 40 位）、`DATE`（`git show -s --format=%cI HEAD`）、`SOURCE_URL`（`${{ github.server_url }}/${{ github.repository }}`）；平台 `linux/amd64`；`CACHE_FROM=type=gha,scope=image`，非 PR 才写 `CACHE_TO=type=gha,mode=max,scope=image`。冒烟与构建使用同一组参数。
- 权限：顶层 `contents: read`；`image` job 额外需要 `packages: write` 才能推 GHCR。
- **无自动部署**：CI 只产出镜像；上线需人工执行（设置 `PROXY_POOL_IMAGE` / `PROXY_POOL_TAG` 后 `docker compose pull proxy-pool && docker compose up -d proxy-pool`），默认 `proxy-pool:dev` 不适用于 pull。
- 回滚：**第五步之后新镜像把数据库收敛到单基线形状（删除旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表、`entries.mode`/`chain_id`、`accounts.target_chain_id` 与 `target_health('chain')` 行），v2026.12.31 及更早旧镜像的 SQL 仍引用这些表/列，打不开收敛后的库**。因此跨这一步回滚 = 恢复升级前 `data` 冷备份，只改回旧镜像/旧 tag 必然报错或失败。另外第五步镜像只支持从 v10 库或基线库启动，更老（pre-v10）库会直接报错拒绝。正确 SOP：
  1. 升级前就在 `docker compose down` 停容器后**冷备份整个 `data` 目录/卷**（含 `pool.db` 与 `pool.db-wal`/`pool.db-shm`、`blobs/`）。
  2. 回滚时先 `docker compose down` 停容器，**用该冷备份整个 `data` 目录整体替换数据目录**（恢复时也含备份内的 `-wal`/`-shm`；严禁只拷 `pool.db` 而留着新版产生的 `-wal`/`-shm` 混用），再 `chown -R 65532:65532 <data dir>`（如需）。
  3. 最后把 `.env` 的 `PROXY_POOL_TAG` 改回旧 tag（完整 40 位 sha）并 `docker compose up -d proxy-pool`，核对 `/readyz` 与 `/api/v1/snapshot`。
- 分支保护 required checks：当前仓库未启用 branch protection；若以后启用，required checks 应设为 `check-build-config`、`check-go`、`check-web`、`image`（按需加 `e2e`），旧 `backend`/`web` workflow 的检查名称已不存在。

---

## 5. 数据目录与备份恢复

数据目录内容（`POOL_DATA_DIR`，默认 `/var/lib/proxy-pool` 或 compose 卷 `proxy-pool-data`）：

- `pool.db`：SQLite 唯一权威（settings、sources、source_runs/source_nodes、nodes、entries、accounts（密码可逆保存）、node_access_landings、node_access_paths、node_access_path_health、target_health、node_profiles、node_quality_state、node_reachability、entry_categories、account_failover_switches、operations、events、logs、zones、schema_migrations；旧 `chains`/`chain_candidates`/`chain_candidate_health` 三表已在第五步删除）。WAL + `synchronous=NORMAL`，`pool.db-wal`/`pool.db-shm` 是运行期伴随文件。
- **pepper 在 `pool.db` 的 settings 里**（首次启动随机生成）。`node_key` 由节点配置 + 以 pepper 为 key 的凭证 HMAC 派生；丢失/更换 pepper 会让所有节点 key 变化、旧 entry/account 目标失效。备份必须包含数据库本体。
- 订阅原文 blob 存储（`data/blobs/sha256/...`）由 source 层后续接入，备份时一并覆盖整个数据目录即可。

备份（一致性优先；停写最稳妥）：

```bash
# 方式 A（推荐）：短暂停机后整目录拷贝
sudo systemctl stop proxy-pool
sudo tar -C /var/lib -czf /backup/proxy-pool-$(date +%F).tar.gz proxy-pool
sudo systemctl start proxy-pool

# 方式 B：在线 SQLite 备份（需要 sqlite3 CLI）
sqlite3 /var/lib/proxy-pool/pool.db ".backup '/backup/pool-$(date +%F).db'"
```

Docker：

```bash
docker compose stop proxy-pool
docker run --rm -v proxy-pool-data:/data -v "$PWD/backup:/backup" alpine \
  tar -C /data -czf /backup/proxy-pool-$(date +%F).tar.gz .
docker compose start proxy-pool
```

恢复：

1. 停服务（`systemctl stop proxy-pool` / `docker compose down` 停容器，确保无进程再写 SQLite/WAL）。
2. 清空数据目录（或新建卷），把备份的整个目录内容整体还原回 `POOL_DATA_DIR`（不要只把旧 `pool.db` 盖进留着新版 `-wal`/`-shm` 的目录）。
3. 修正属主与权限：systemd `chown -R proxy-pool:proxy-pool /var/lib/proxy-pool && chmod 700 /var/lib/proxy-pool`；Docker `chown -R 65532:65532 <data dir>`（命名卷内运行时容器用户已是 65532，通常无需额外操作）。
4. 启动并核对 `GET /api/v1/status`、`/snapshot` 的 counts 与 entries 列表；再逐一检查条目 `listener.state`。
5. 不要把 `-wal`/`-shm` 文件单独还原到数据库不匹配的目录；要么整目录一起还原，要么只还原一个已 checkpoint 的 `pool.db`（正常停机会自动合并 WAL）。

**旧数据不迁移**：本版本从 mihomo-pool 重写而来，`master` 的旧状态文件（JSON 状态、旧面板配置等）**不读取、不转换、不兼容**。升级时请使用全新的空数据目录，然后重新创建来源、条目与账号；旧服务可并行运行到迁移完成（注意端口不冲突）。

---

## 6. 优雅关停与重启

`poold` 处理 `SIGINT`/`SIGTERM`，顺序为：

1. **停止接收并排空 HTTP**：`http.Server.Shutdown`（15s 上限），同时取消根 context 使长连接 SSE 立即返回；超时后强制关闭。
2. **停止调度器**：不再触发来源刷新与探测扫一轮；等待已在执行的刷新/扫描（受同一 15s 上限约束）。
3. **关闭全部入口 listener**：停止 accept、结束现有连接。
4. **排空并关闭引擎**：旧代引擎按引用计数 drain（空闲连接超时回收、活跃连接等待自然结束）；进程关停时强制关闭活动代与仍在 drain 的退休代，关闭 sing-box Box。
5. **关闭 SQLite**：关闭读/写连接池（WAL 自动 checkpoint 合并回主库）。

systemd 单元 `TimeoutStopSec=30s`、compose `stop_grace_period: 30s`，均大于内部 15s+15s 预算，正常不会被 SIGKILL。若在 60s 内未退出说明有异常阻塞（如来源抓取卡在超时内），可看日志中 `http shutdown`/`close app` 的 error。

重启不会中断未创建条目的数据；已启用条目在启动时重新绑定端口。端口被其他进程占用时该条目进入 error 并从 5s 起退避重试，端口释放后自动恢复 running。

---

## 7. 排障清单

| 症状 | 检查 |
| --- | --- |
| 所有 API 返回 401 | 是否设置了 `POOL_ADMIN_TOKEN` 或可读的 `POOL_ADMIN_TOKEN_FILE`；文件是否带换行/权限不可读；`Authorization: Bearer ...` 是否正确。 |
| `/readyz` 503 | 数据目录不可写/数据库打不开（看启动日志 `open store`）；引擎处于 failed（看 `GET /api/v1/engine` 的 `last_error` 与事件中的 `engine.build_failed`）。 |
| 前端 404/空白 | 二进制需用 `make build` 生成（内嵌 dist）；直接 `go build ./cmd/poold` 不含前端，此时 `/` 返回 503 "frontend not built"。 |
| 条目 listener error / port_in_use | 端口被占用、端口 <1024 但无绑定能力、或 `listen_host` 与预期不符；`GET /api/v1/diagnostics` 的 `listeners` 与条目 `listener` 字段给出 state/error。 |
| 容器外连不上代理端口 | 条目 `listen_host` 必须为 `0.0.0.0`，且 compose/UI 已映射该端口。 |
| SSE 不推送/频繁断开 | 反代未关闭 buffering 或读超时过短；`GET /api/v1/stream?channels=events` 直连 127.0.0.1 验证；慢消费者会被断开并需用 `Last-Event-ID` 重连。 |
| 日志不落盘 | 默认写 stderr（systemd → journald，Docker → json-file 轮转）。`/api/v1/logs` 是持久化控制面日志（调度/监听器/探测等），不包含访问日志与凭据。 |
| 来源刷新 304 或 suspect | 304 为未变化；suspect（节点数骤降超阈值）只保存 run，需在 API 中 approve；查看 `GET /api/v1/sources/{id}/runs/{runId}` 的 diff/skipped/error。 |

安全检查：`Authorization` 头、管理 token、账号密码、来源 secret headers 不进入普通日志/事件/SSE；账号密码只通过 `POST /entries/{id}/accounts/{aid}/reveal` 与 `rotate-password` 返回（`Cache-Control: no-store`），并写入审计事件（仅用户名/ID，不含密码）。

---

## 8. Agent skill（proxy-pool-ops）

仓库内 skill：`.dsh/skills/proxy-pool-ops/SKILL.md`，唯一实现是 `.dsh/skills/proxy-pool-ops/scripts/pp`（Python 3 标准库 CLI，只通过 HTTP API 读写节点、端口条目、分类与 Operation）。回归测试：`make check-skill`（`scripts/ci/test_skill_pp.py`）。

配置（不要把真实 token 写进仓库、文档或命令历史）：

- URL：`--url` > `PROXY_POOL_URL` > 配置文件中的 `PROXY_POOL_URL`；只接受 `http`/`https`，拒绝带凭据、query 或 fragment 的 URL。
- token（按顺序取第一个非空来源）：`PROXY_POOL_TOKEN` > `PROXY_POOL_TOKEN_FILE` > 配置文件里的 token > 配置文件里的 token 文件路径；CLI 不接受 `--token` 参数。
- 配置文件：`PROXY_POOL_CONFIG` 指定，或默认 `${XDG_CONFIG_HOME:-$HOME/.config}/proxy-pool/client.env`（逐行 `KEY=VALUE`，不执行 shell 展开；建议 `chmod 600`）。
- 请求使用系统 CA、不跟随重定向、默认忽略环境代理、默认超时 15s；token 不进入命令行参数、URL、stdout/stderr 或错误消息。

快捷命令安装（全部是软链，指向唯一的 `.dsh/skills/proxy-pool-ops/scripts/pp`；不改 shell rc、token 或配置）：

```bash
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh --dir /custom/bin
.dsh/skills/proxy-pool-ops/scripts/install-quick-commands.sh --dir /custom/bin --uninstall
```

默认安装到 `$HOME/.local/bin`；命令：`pp`、`pp-status`、`pp-nodes`、`pp-node`、`pp-node-probe`、`pp-node-profile`、`pp-ports`、`pp-port`、`pp-port-add`、`pp-port-probe`、`pp-port-candidates`、`pp-categories`、`pp-operation`。

退出码：`0` 成功；`2` 用法/参数错误；`3` 配置错误；`4` HTTP 401；`5` HTTP 404；`6` HTTP 409/412；`7` 其他 4xx；`8` 网络/DNS/TLS/超时/重定向/5xx 或响应非 JSON；`9` `--wait` 的 Operation 为 failed/canceled 或等待超时；`130` SIGINT。

仓库外使用 / 挂载：把 `.dsh/skills/proxy-pool-ops` 目录软链或只读挂载到 bot 的 skills 目录（保持 skill 目录内 `scripts/pp` 可执行）；URL/token 放在 bot 自身环境或仓库外的配置文件（`chmod 600`，可用 `PROXY_POOL_CONFIG` 指向仓库外文件）；快捷命令安装到仓库外目录并加入 `PATH`。`pp ports add` 是写操作，只在明确要求新增时执行，可先加 `--dry-run` 核对请求体；端口没有模式与链路选择。
