# 配置参考

完整带注释示例见项目根目录的 [`config.example.yaml`](../config.example.yaml)，复制为 `config.yaml` 后按需修改。所有字段都可被环境变量覆盖。配置只在启动时加载一次，修改后需要重启进程（或容器）才生效。

## groups

| 字段 | 说明 |
| --- | --- |
| `name` | 分组名，全局唯一 |
| `priority` | 分组优先级，数值越小越优先；自动判定歧义时按它决胜 |
| `aliases` | 路径首段别名，如 `ghcr`、`ghcr.io`；`hosts` 会自动追加 |
| `hosts` | 请求域名，如 `ghcr.mirror.example.com` |
| `libraryNamespace` | 单段仓库名补全，Docker Hub 填 `library` |
| `probeRepo` / `probeTag` | 健康探测用的真实镜像；留空只探测 `/v2/` |
| `default` | 兜底分组标记（只能有一个） |
| `notify.enabled` / `notify.minHealthy` | 分组监控通知，见[运行与运维](operations.md#监控通知) |
| `upstreams` | 组内镜像源列表，见下表 |

## groups[].upstreams

| 字段 | 说明 |
| --- | --- |
| `name` | 全局唯一的源名称 |
| `url` | 上游地址，如 `https://ghcr.io` |
| `priority` | 组内优先级，数值越小越优先 |
| `username` / `password` | 需要认证时填写，支持 `${ENV_VAR}` |
| `timeout` | 等待响应头超时，默认 `30s` |
| `headers` | 附加请求头 |
| `proxy` | 该源专用代理：`http(s)://`、`socks5://`，或 `direct`；留空沿用环境变量 |
| `proxyUsername` / `proxyPassword` | 代理认证信息；与地址里的 `user:pass@` 二选一 |

## routing

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `autoDetect` | `true` | 无前缀/域名线索时并发探测仓库归属 |
| `pathAliases` | `true` | 启用路径首段别名 |
| `strategy` | `priority` | 自动判定胜出规则：`priority` 或 `fastest` |
| `defaultGroup` | 第一个分组 | 兜底分组 |
| `detectTimeout` | `5s` | 单次自动探测总超时（各组并发） |
| `routeTTL` | `30m` | 「仓库 → 分组」缓存时长 |
| `negativeTTL` | `2m` | 「仓库不存在」负缓存时长 |

## 数据目录与持久化

`data.dir` 是统一的数据根目录，缓存（`cache.dir` 留空时为 `<data.dir>/cache`）和拉取监控记录（`<data.dir>/activity.json`）都在里面。Docker 部署只需挂载这一个目录：

```yaml
data:
  dir: /var/lib/docker-mirror-gateway
  persist: true
```

- `data.persist` 默认 `false`：不产生任何数据文件，适合下载可执行文件在本机直接运行。
- 开启后，拉取记录写入 `activity.json`，节流合并写入（2 秒），退出时再保存一次；文件最多保留 1000 条，控制台仍只显示最近 100 条。
- 写入采用「临时文件 + 原子改名」，文件损坏或目录不可写时只记一条警告，不影响拉取。
- 对应环境变量：`MIRROR_GATEWAY_DATA_DIR`、`MIRROR_GATEWAY_DATA_PERSIST`。

## server / cache / health / selection / access / search / notify

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `server.addr` | `:8080` | 镜像拉取监听地址，只提供 `/v2/*` |
| `server.adminAddr` | 空 | 管理后台独立监听地址；空表示与 `addr` 合并 |
| `server.publicURL` | 空 | 客户端访问地址，用于生成接入示例 |
| `server.adminToken` | 空 | 管理接口与 `/metrics` 的令牌；空表示不校验 |
| `server.maxManifestBytes` | `8MB` | 单个 manifest 大小上限 |
| `data.dir` | `./data` | 统一数据目录，缓存和拉取记录都在这里；Docker 挂载这一个目录即可 |
| `data.persist` | `false` | 是否把拉取监控记录写入 `data.dir/activity.json`。默认关闭：本地直接运行不会在磁盘留下数据文件；服务器/Docker 部署建议开启，重启后仍能查看历史记录 |
| `cache.enabled` | `false` | 缓存总开关 |
| `cache.backend` | `disk` | `disk` 或 `s3` |
| `cache.dir` | 空（= `data.dir/cache`） | 缓存目录，仅 `backend=disk`；显式配置则优先 |
| `cache.maxSizeGB` | `50` | 容量上限，超出后按最久未访问淘汰到 85% |
| `cache.tagTTL` | `5m` | tag → manifest 缓存有效期；digest 不受限 |
| `cache.gcInterval` | `10m` | 定期清理间隔 |
| `cache.manifestMaxAge` | `720h` | manifest 缓存自然过期时间 |
| `health.interval` | `1m` | 探测间隔 |
| `health.timeout` | `10s` | 单次探测超时 |
| `health.failThreshold` | `3` | 连续失败多少次判定不可用 |
| `health.trafficWindow` | `2m` | 窗口内有真实拉取的上游跳过定时探测 |
| `selection.strategy` | `speed` | 组内选源：`speed`、`priority` 或 `latency` |
| `selection.preferFresh` | `true` | 对 `latest` 等标签先比较构建时间 |
| `selection.freshTags` | `[latest]` | 参与新旧比较的标签 |
| `selection.freshnessTolerance` | `0s` | 差异小于该值视为一样新，继续按速度选 |
| `selection.freshnessTTL` | `10m` | 新旧结果缓存时长 |
| `notify.enabled` | `false` | 监控通知总开关 |
| `notify.interval` | `30m` | 持续异常时重复提醒的间隔（触发与恢复始终立即发） |
| `notify.webhooks[].method` | `POST` | `GET` / `POST`；GET 只替换 url 模板 |
| `notify.webhooks[].url` | - | 请求地址模板，支持变量替换 |
| `notify.webhooks[].body` | 空 | POST 消息体模板；留空发送结构化 JSON，GET 忽略 |
| `notify.webhooks[].contentType` | `application/json` | POST 的 Content-Type |
| `notify.email` | - | SMTP 邮件通道（465 隐式 TLS / 587 STARTTLS） |
| `groups[].notify.enabled` | `false` | 在该分组启用监控通知 |
| `groups[].notify.minHealthy` | `0` | 健康源少于该数量时告警；0 = 不通知 |
| `access.allow` | 空 | 允许拉取的 IP / CIDR；空表示不限制 |
| `access.deny` | 空 | 明确拒绝的来源，优先于 `allow` |
| `access.trustForwardedFor` | `false` | 是否采信 `X-Forwarded-For`（取链尾地址，即反代追加的真实客户端 IP） |
| `search.enabled` | `true` | 控制台镜像搜索 |
| `search.sources` | `[hub, quay, mcr]` | 搜索哪些仓库 |
| `search.timeout` | `8s` | 单次搜索总超时 |
| `search.enrichUpdated` | `true` | 是否补查 Quay 的更新时间 |
| `search.enrichTags` | `true` | 是否补查除 latest 外的最新版本号 |
| `search.expandCatalog` | `true` | 把 catalog 中命名空间下的其他 Hub 仓库补进 `/v2/_catalog`（群晖 Docker 搜索用） |

> `health.probeRepo` / `probeTag` 只对旧版单分组配置（`group:`）生效，多分组请用 `groups[].probeRepo`。

## 上游认证（按源配置）

认证方式属于**每个上游源**，不是全局开关，也不按分组推断。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `groups[].upstreams[].auth` | `config` | `config`：使用下面 `username`/`password` 自动完成上游认证；`passthrough`：把客户端 `docker login` 的凭证原样用于该源 |
| `groups[].upstreams[].username` | 空 | 仅 `auth: config` 使用 |
| `groups[].upstreams[].password` | 空 | 仅 `auth: config` 使用；支持 `${ENV_VAR}` 占位符 |

`auth: passthrough` 与 `username`/`password` 互斥，同时配置会在启动时报错。透传源不使用配置账号，也不复用网关的令牌缓存；客户端凭证只会发给该源自身。透传源的拉取不写共享缓存，避免私有内容进入匿名缓存。

工作方式：透传源返回 401 挑战时，网关把挑战的 `realm` 改写指向自己的 `/token` 端点（`service`/`scope` 保留上游原值）转给客户端；docker 用登录凭证到 `/token` 换取**该上游签发**的令牌后重试。`/token` 只接受配置为 `auth: passthrough` 的上游名，网关会先探测该上游的真实挑战以获得 `realm`/`service`，再把凭证发给它自己的令牌服务，防止被当作任意地址的凭证跳板。挑战 realm 按当前请求的 Host 与 `X-Forwarded-Proto` 推导，反代后请确保传对这两个值。

```yaml
groups:
  - name: dockerhub
    upstreams:
      # 本地部署推荐：官方源配置自己的账号，不启用透传
      - name: dockerhub-official
        url: https://registry-1.docker.io
        auth: config
        username: "${DOCKERHUB_USER}"
        password: "${DOCKERHUB_PASS}"

  - name: ghcr-public
    hosts: [ghcr.example.com]
    upstreams:
      # 公网部署：官方源可以启用透传，让用户用自己的账号拉取
      - name: ghcr-official
        url: https://ghcr.io
        auth: passthrough
```

### 安全提示

- 本地/内网单域名部署通常**不要**开 `passthrough`，只给需要的源配置 `username`/`password`。
- `passthrough` 支持配在任意源上，但三方镜像站也会收到用户的 `docker login` 凭证（Basic 原文或换取的 Bearer 令牌）。**除非完全信任该源，否则不要开启**；这不是程序能替你判断的风险。
- 如果多个分组里的源都启用了 `passthrough`，请按**多域名**部署：每个分组绑定独立域名并让 docker 登录对应域名。程序**不会**校验请求 Host，也不会阻止任意域名传入；凭证是否只到目标分组由部署者负责。单域名靠路径/自动探测区分分组时不要启用多组透传。
- 客户端接入：`docker login ghcr.example.com`（网关不校验凭证，账号密码在上游令牌服务才被真正使用），之后正常 pull；匿名拉取不受影响。

## 端口分离

```yaml
server:
  addr: ":8080"          # 只提供 /v2/*，对使用方开放
  adminAddr: ":8081"     # 控制台、/api/*、/metrics 只在这里
  adminToken: "换成随机串"
```

| 端口 | 提供的内容 |
| --- | --- |
| `addr` | `/v2/*`、`/healthz`、`/readyz` |
| `adminAddr` | 控制台 `/`、`/api/v1/*`、`/metrics`、健康检查 |

拆分后，拉取端口访问控制台与管理接口一律 404，不会泄露上游地址、凭据与缓存信息。`adminAddr` 留空则退回单端口模式。compose 示例已把管理端口绑到宿主机回环地址。

## 源级代理

每个上游可以单独指定代理，常见于「某个源需要翻墙、某个源必须直连」：

```yaml
groups:
  - name: dockerhub
    upstreams:
      - name: dockerhub
        url: https://registry-1.docker.io
        proxy: "socks5://127.0.0.1:1080"
        proxyUsername: "user"
        proxyPassword: "${PROXY_PASSWORD}"
      - name: dockerhub-daocloud
        url: https://docker.m.daocloud.io
        proxy: "direct"                    # 强制直连，忽略环境变量
```

| 写法 | 行为 |
| --- | --- |
| 不写 / `""` / `env` | 沿用 `HTTP_PROXY`、`HTTPS_PROXY`、`NO_PROXY` |
| `direct` | 强制直连（也可写 `none`、`off`） |
| `http://` / `https://` | 走指定的 HTTP 代理 |
| `socks5://` / `socks5h://` | 走指定的 SOCKS5 代理 |

凭据既可以拆成 `proxyUsername` / `proxyPassword`，也可以写在地址里（`http://user:pass@host:port`），两种只能选一种。密码含 `@`、`:`、`#` 时建议用独立字段。日志、`/api/v1/status` 和控制台中统一显示为 `***`。

健康探测与真实拉取共用同一个代理，不会出现「探测通过但拉不动」。

代理只作用于配置它的那个上游，改不了整个分组的走向：组内仍然按速度（或 `priority`）选源，挂了代理的官方源通常比境内加速源慢，只有在 `latest` 更新（`selection.preferFresh`）或其它源不可用时才会被选中。想让某个分组固定走代理，把组内其他上游删掉，或把 `selection.strategy` 改成 `priority` 并给它最小的 `priority`。

控制台的 Docker Hub 搜索会优先使用显式配了代理的上游，因为 `hub.docker.com` 在境内通常只有代理能访问；Docker Hub 分组按组名（`dockerhub` / `hub`）或组内 `registry-1.docker.io` 官方源识别，改过组名也能取到。Quay、MCR 仍走默认直连。

如果 Docker Hub 官方源（组名 `dockerhub` / `hub`，或组内有 `registry-1.docker.io` 的官方源——改过组名也能识别）配了 `username` + `password`（密码或 PAT，且 `auth` 为默认的 `config`），搜索会自动用它换取 API token 并带上，享受认证用户的限流配额——匿名搜索按出口 IP 限流，共享代理出口容易返回 403。换 token 失败时自动降级为匿名，不影响搜索；`auth: passthrough` 的源没有配置账号，不参与。

`hub.docker.com` 会对容器、机房、共享出口 IP 的 API 客户端返回 Cloudflare 人机校验页（`Just a moment...`，HTTP 403）。搜索遇到这类响应会自动改用 `docker search` 使用的旧版索引接口 `index.docker.io/v1/search`（该接口不做 JS 校验），标签补查改用 `registry.hub.docker.com`，日志只在首次提示「已自动改用旧版索引接口」。兜底是与主接口串行的第二次请求，`search.timeout` 不建议低于 `6s`（默认 `8s` 足够），否则可能来不及完成；两个端点都被拦时，给官方源配一个能出网的 `proxy`——搜索会复用这条代理。

群晖 DSM 7.1 及更早的 Docker 套件在「注册表」里搜索私有注册表时不会调用 `/v1/search`，而是拉 `/v2/_catalog` 后本地按关键字过滤。catalog 只包含网关代理过的仓库，搜自己的命名空间（如 `midaug`）时只能看到拉过的那几个。`search.expandCatalog`（默认开启）会把 catalog 中出现过的 Docker Hub 命名空间下的其他仓库也列出来：每个命名空间最多 500 个，结果缓存 10 分钟；只处理 Docker Hub 分组，Quay 等分组的别名不会误查；主接口被人机校验拦截时改用 `registry.hub.docker.com` 拉同一份列表（与搜索兜底一致）。关掉后 catalog 恢复为只列已代理仓库。

控制台的 `/api/v1/search` 与拉取端口兼容的 `/v1/search`（Registry v1）共用这套配置、来源与超时；`search.enabled=false` 时两者都返回 404。

## 内置加速源

`config.yaml` 已预置一批境内公共加速源，开箱即用。数据取自 [status.anye.xyz](https://status.anye.xyz/) 的实时状态，加上本机实测吞吐，只保留在线且无需登录的公共源。

| 分组 | 上游（初始顺序） | 实测吞吐 |
| --- | --- | --- |
| `dockerhub` | sparkcr → 1ms → daocloud → 1panel → 官方 | 3.4 MB/s |
| `ghcr` | 南京大学 → sparkcr → dockerproxy → 官方 | 19 MB/s |
| `quay` | 南京大学 → sparkcr → dockerproxy → daocloud → 官方 | 6.8 MB/s |
| `mcr` | sparkcr → dockerproxy → daocloud → 官方 | 22 MB/s |
| `k8s` | 南京大学 → sparkcr → daocloud → dockerproxy → 官方 | 4.1 MB/s |
| `gcr` | 南京大学 → sparkcr → daocloud → dockerproxy → 官方 | 1.6 MB/s |
| `elastic` | sparkcr → daocloud → 官方 | 9.0 MB/s |
| `nvcr` | 南京大学（`ngc.nju.edu.cn`）→ sparkcr → daocloud → 官方 | 30 MB/s |

- 表格只是出厂顺序，`speed` 策略会按实测吞吐动态重排，不用手改配置。
- 官方源一律放在 `priority: 100` 兜底：通常不可直连，但配上 `proxy` 后是内容绝对正确的退路。
- 这些都是第三方免费服务，可能限速或下线；健康检查会自动降级，也可以照格式换成自己的源或私有 registry。
