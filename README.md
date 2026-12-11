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

1. BSC / Solana / Robinhood 信号进入各自的 source adapter，统一转成 candidate。发射台原生 WS 优先，链上事件和榜单轮询互补；同一 token 多路到达时只处理先到的那一路，后到的记录落后毫秒数（`/health` 的 `source_race`）。
2. candidate 进入有界内存队列，worker 解析 metadata、校验图片并做失败重试。
3. IPFS 两跳都预热：metadata CID → JSON 里的 `image` → 图片 CID。每一跳都是「后台 `pin add` + 并发取可校验字节直接写入 Kubo」，见下方「IPFS 预热流程」。
4. 普通 HTTPS 图片下载校验后 `ipfs add --pin`，生成本地 CID。
5. SQLite 记录 dedupe、token→CID、counters 和处理结果。
6. 消费方通过 fetchd `:8711` 查 token→CID；真实图片流量走 Kubo `:8088`，命中已预热 block。

## IPFS 预热流程

对每个无 path 的 CID（metadata 和图片都一样）：

1. 后台立即 `pin/add`：本地 Kubo 开始 bitswap 拉取；同一 CID 的在途 pin 跨 worker、跨重试复用。
2. 同时向上游 gateway 并发要**可校验的字节**，第一个通过校验的写进 Kubo：

   | CID 类型 | 请求 | 校验 | 写入 |
   |---|---|---|---|
   | raw（`bafkrei…`） | 任意 gateway 原文件 | sha256 等于 CID digest | `block/put` |
   | dag-pb（`Qm…` / `bafybei…`），上游专用 gateway | 原文件 | 按 CIDv0 / CIDv1+raw-leaves 参数 `add --only-hash` 重算，必须等于原 CID | `add` |
   | dag-pb，fallback gateway | `?format=car&dag-scope=all` | CAR 每个块 hash 校验，且包含目标 CID | `dag/import` |

3. 字节进了本地 blockstore，第 1 步的 pin 随即完成；不再等 bitswap 找 provider。
4. 上游都没有可校验字节时（多见于刚发射，内容还没传播），只给 bitswap `PIN_RESCUE_WAIT` 秒，然后按 `RETRY_FAST`（默认 0.5/1/2/4/8 秒）短重试，再回到 `RETRY_MAX × RETRY_DELAY`。
5. tokens 表同时记录 `meta_cid`、`meta_status`、图片 `cid` 和 `ready_ms`（收到信号到图片 pin 完成）。

上游内容不需要信任：所有写入 Kubo 的字节都按 CID 校验过。带 path 的引用（`CID/xx.png`）和非 IPFS URL 保持旧逻辑。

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
2026-12-10 09:10:30 INFO fetchd image ok chain=bsc token=0xbd0e... symbol=羴羴 cid=bafkreidhcef bytes=248210 ms=155 source=shrine-bnb meta_cid=bafkreidievn meta=raw/upstream/120ms image=raw/upstream/90ms pin_ms=4 ready_ms=215 attempt=0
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
| BSC | `SHRINE_BNB_WS` 发射台 launch 流（Flap，免 key，事件自带 metadata CID）+ `BSC_WSS` 订阅 Flap Portal `TokenCreated`，两路按 token 去重 | `BSC_RPC` HTTP 轮询；Four.meme API 可开关 |
| Solana | `PUMPPORTAL_WS` 订阅 new token（PumpPortal/PumpDev 兼容格式） | Chord `/v1/chains/solana/tokens?sort=new` 轮询 |
| Robinhood Chain | 暂无带 metadata 的实时流 | Chord `/v1/rh/tokens` 轮询，默认只取 `meme` tag |

调研过但没接入的发射台流：pump.fun 前端 NATS（`prod-v2.nats.realtime.pump.fun`）能鉴权但 `newCoinCreated.prod` 已无消息；pump.fun Socket.IO 返回 404/530；Shrine 的 Four.meme 事件和 Robinhood 事件不带 IPFS metadata（Four.meme 图片是 HTTPS）。

图片处理规则：

1. 如果 metadata/image 已经是 IPFS 引用：按上面的「IPFS 预热流程」校验后写入 Kubo 并 pin 原 CID。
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
| `SHRINE_BNB_WS` | Shrine BNB launch WS（`protocols=FLAP`） | 发射台原生流，设空关闭 |
| `RETRY_FAST` | `0.5,1,2,4,8` | IPFS 内容未就绪时的短重试间隔秒数 |
| `RETRY_MAX` / `RETRY_DELAY` | `2` / `15` | 短重试用完后的重试次数与基础秒数 |
| `META_TIMEOUT` | `5` | metadata 单轮 race 超时秒数 |
| `PIN_RESCUE_WAIT` | `3` | 上游无可校验字节时等 bitswap 的秒数 |
| `LOG_LEVEL` | `INFO` | 日志级别 |
| `LOG_HEARTBEAT_INTERVAL` | `60` | 无新币时也输出 heartbeat 的间隔秒数 |
| `FETCH_TIMEOUT` / `RACE_TIMEOUT` | `20` / `25` | 单源/并发 race 超时秒数 |
| `IPFS_FALLBACK_GATEWAYS` | `https://ipfs.filebase.io,https://gateway.pinata.cloud` | 可校验拉取用的 gateway，需支持 `?format=car`，逗号分隔 |
| `PUBLIC_GATEWAY` | `http://127.0.0.1:8088` | `/tokens` API 返回 `gateway_url` 时使用 |

## 查询 API

### 健康与指标

```bash
curl http://127.0.0.1:8711/health
```

返回 counters、队列长度、启用/正在运行的数据源、最近错误，以及：

- `latency`：`meta_ms` / `image_ms` / `pin_ms` / `ready_ms` 按链的 p50/p90/p99，`ready_ms.source.*` 按来源，`event_lag_ms.source.*` 是链上时间戳到收到信号的延迟；
- `source_race`：每个来源首到 token 的次数、作为重复到达的次数和平均落后毫秒；
- counters 里的 `ipfs_import_raw/car/readd/bitswap` 是每种写入方式的次数，`meta_pin_ok/failed` 是 metadata pin 结果。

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
