# memecoin-image-fetchd

独立的新发 memecoin 图片预热服务：监听 BSC / Solana / Robinhood Chain 的新币信号，尽快解析 metadata 和图片，把图片预热进本地 IPFS 节点。

当前没有 OSS/CDN 时，用户侧加速路径是：

```text
token/image CID 已提前 pin 到本地 Kubo
  -> 用户请求本地 IPFS gateway
  -> block 已在本地 repo，毫秒级返回
```

IPFS 不是 CDN；它解决的是**冷启动提前**和**本地热缓存**。生产环境仍建议在 gateway 前放 Nginx proxy cache 或未来接对象存储/CDN。

## 当前架构

![memecoin-image-fetchd architecture](docs/architecture.svg)

可编辑 drawio 源文件：[`docs/architecture.drawio`](docs/architecture.drawio)。

核心链路：

1. BSC / Solana / Robinhood 信号进入各自的 source adapter，统一转成 candidate。
2. candidate 进入有界内存队列，worker 解析 metadata、校验图片并做失败重试。
3. IPFS 图片走**双通道预热**：CID 一出来立刻后台 `ipfs pin add`（本地节点马上开始 bitswap 拉取，缓存抢先），同时本地 Kubo gateway、上游专用 gateway、fallback gateway 并发 race 求快速字节；成功以 pin 完成为准。race 全失败时 pin 通道还能兜底。
4. 普通 HTTPS 图片下载校验后 `ipfs add --pin`，生成本地 CID。
5. SQLite 记录 dedupe、token→CID、counters 和处理结果。
6. 消费方通过 fetchd `:8711` 查 token→CID；真实图片流量走 Kubo `:8088`，命中已预热 block。

## Kubo 节点调优

`compose.yaml` 里的 `ipfs-init` 一次性容器会在 daemon 启动前幂等写入以下配置（每次 `compose up` 都会重新 apply）：

| 配置 | 值 | 理由 |
|---|---|---|
| `Routing.AcceleratedDHTClient` | `true` | provider discovery 是冷启动大头，加速客户端 DHT 查询 |
| `Datastore.BloomFilterSize` | `134217728`（128MiB） | block 存在性走内存过滤器，本地读不查磁盘 |
| `Swarm.ConnMgr.HighWater/LowWater` | `2000/600` | 高并发预热下避免连接被剪后反复重连 |
| `Swarm.DisableNatPortMap` | `true` | 容器在 docker NAT 后，upnp 无意义 |

中期还能做：自建 [someguy](https://github.com/ipfs/someguy) delegated router 缓存 provider 查询结果；如果确认有稳定大 provider，再配 `Peering.Peers` 固定连接。

## 一键启动

```bash
cp .env.example .env
# 编辑 .env，填入自己的 BSC_WSS / PUMPPORTAL_WS 等 endpoint
docker compose up -d --build
```

查看状态：

```bash
docker compose logs -f fetchd
curl http://127.0.0.1:8711/health | jq
curl http://127.0.0.1:8711/images?limit=20 | jq
```

日志里应该持续看到三类行：新币 `candidate`、处理结果 `image ok/failed`、周期 `heartbeat`。如果长时间一行都没有，说明容器/进程异常，不是“没有新币”。

示例：

```text
2026-12-10 09:10:18 INFO fetchd bsc ws subscribed
2026-12-10 09:10:30 INFO fetchd candidate source=bsc-flap chain=bsc token=0xbd0e... symbol=羴羴 image=empty metadata=cid:bafkreidievn
2026-12-10 09:10:30 INFO fetchd image ok chain=bsc token=0xbd0e... symbol=羴羴 cid=bafkreidhcef bytes=248210 ms=155
2026-12-10 09:11:17 INFO fetchd heartbeat queue=0 candidates=143 images_ok=73 images_failed=0 retries=0 errors=0
```


停止：

```bash
docker compose down
```

停止并删除本地 IPFS repo 与 SQLite 状态（谨慎）：

```bash
docker compose down -v
```

## 服务组成

| 服务 | 作用 | 默认地址 |
|---|---|---|
| `ipfs` | 本地 Kubo 节点，负责 pin、本地 gateway、向外提供 blocks | `http://127.0.0.1:8088/ipfs/<cid>` |
| `fetchd` | 新币监听、metadata 解析、图片并发拉取、导入 IPFS、查询 API | `http://127.0.0.1:8711` |

默认不把 IPFS swarm `4001` 暴露到宿主机。取图只需要出向拨号；如果你明确要让外部 peer 回连，再打开 compose 里的端口映射，并自行处理安全策略。

## 数据源策略

| 链 | 优先路径 | 兜底路径 |
|---|---|---|
| BSC | `BSC_WSS` 订阅 Flap Portal `TokenCreated` | `BSC_RPC` HTTP 轮询；Four.meme API 可开关 |
| Solana | `PUMPPORTAL_WS` 订阅 new token（PumpPortal/PumpDev 兼容格式） | Chord `/v1/chains/solana/tokens?sort=new` 轮询 |
| Robinhood Chain | 暂无链上事件适配器 | Chord `/v1/rh/tokens` 轮询，默认只取 `meme` tag |

图片处理规则：

1. 如果 metadata/image 已经是 IPFS 引用：本地 gateway 与上游 gateway 并发 race，成功后 `pin/add` 原 CID。
2. 如果图片是普通 HTTPS URL：下载校验后用 `ipfs add --pin` 生成你们自己的 CID。
3. 同一 CID 去重；普通 URL 用 URL hash 去重。
4. 记录 token → CID 映射，消费方可以查询 `/tokens/<chain>/<token>`。

## 环境变量

`.env.example` 里都有。关键项：

| 变量 | 默认 | 说明 |
|---|---|---|
| `BSC_RPC` | `https://bsc-rpc.publicnode.com` | BSC HTTP RPC；未配置 WSS 时使用 |
| `BSC_WSS` | 空 | BSC WebSocket RPC；配置后优先于 HTTP polling |
| `PUMPPORTAL_WS` | 空 | Solana PumpPortal/PumpDev 兼容 WS；配置后启用实时订阅 |
| `CHORD_BASE_URL` | `https://api.getchord.xyz` | Solana/Robinhood 轮询兜底源 |
| `ROBINHOOD_TAGS` | `meme` | Robinhood token tag 过滤，逗号分隔；设空表示不过滤 |
| `ENABLE_BSC` / `ENABLE_SOLANA` / `ENABLE_ROBINHOOD` | `1` | 数据源总开关 |
| `ENABLE_FOURMEME` | `0` | Four.meme API 默认关闭：直连可能遇到 Cloudflare/地域 403 |
| `SOLANA_CHORD_POLL` | `1` | 即使配置了 Solana WS，也保留 Chord 补偿轮询 |
| `WORKERS` | `4` | 并发取图 worker 数 |
| `QUEUE_SIZE` | `500` | 内存队列长度，满了丢弃并计数 |
| `RETRY_MAX` / `RETRY_DELAY` | `2` / `15` | 取图失败后的内存重试次数与基础秒数 |
| `LOG_LEVEL` | `INFO` | 日志级别 |
| `LOG_HEARTBEAT_INTERVAL` | `60` | 无新币时也输出 heartbeat 的间隔秒数 |
| `FETCH_TIMEOUT` / `RACE_TIMEOUT` | `20` / `25` | 单源/并发 race 超时秒数 |
| `IPFS_FALLBACK_GATEWAYS` | `https://gateway.pinata.cloud` | IPFS 图片 race 的额外 gateway，逗号分隔；设空可关闭 |
| `PUBLIC_GATEWAY` | `http://127.0.0.1:8088` | `/tokens` API 返回 `gateway_url` 时使用 |

## 查询 API

### 健康与指标

```bash
curl http://127.0.0.1:8711/health
```

返回 counters、队列长度、启用/正在运行的数据源、最近错误。

### 最近图片

```bash
curl 'http://127.0.0.1:8711/images?limit=50'
```

### 按 token 查 CID

```bash
curl http://127.0.0.1:8711/tokens/solana/<mint>
curl http://127.0.0.1:8711/tokens/bsc/<token-address>
curl http://127.0.0.1:8711/tokens/robinhood/<token-or-id>
```

命中时示例：

```json
{
  "token_key": "solana:...",
  "symbol": "ABC",
  "cid": "bafy...",
  "status": "ok",
  "gateway_url": "http://127.0.0.1:8088/ipfs/bafy..."
}
```

消费方应优先使用 `gateway_url`，不要再去原站/CDN 拉图。

## 本地开发

```bash
python3 -m py_compile src/fetchd.py
uvx ruff check src tests
uv run --no-project --with pytest --with websockets==15.0.1 python -m pytest -q tests
```

## 安全说明

- 对普通 HTTPS metadata/image URL 做了基础 SSRF 防护：拒绝私网、环回、链路本地、组播等地址，并校验重定向目标。
- 这不是完整出口隔离。生产环境仍建议给 `fetchd` 配 egress firewall/proxy，只允许必要的公网 80/443 与 IPFS 容器网络。
- SVG 当前按图片放行；如果前端会直接内联渲染 SVG，消费侧应改用 `<img>` 或做额外 sanitization。

## 当前边界

- Four.meme 公开 API 可能被 Cloudflare 或地域策略拦截，所以默认关闭。
- Robinhood Chain 目前依赖 Chord 榜单轮询；如果后续有链上 contract/event 或官方 API，应新增独立 adapter。
- Kubo 默认没有跨节点集群协调。多台机器部署时，每台 fetchd 只会 pin 到本机 Kubo；要统一 pin 调度需要 IPFS Cluster 或在每台节点各跑一套。
- 当前没有自动 TTL/eviction：pin 会持续增长，生产部署需要按磁盘容量补 retention 策略或定时清理。
