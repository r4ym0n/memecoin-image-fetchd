# Meme 发射台新币发现与 IPFS 取图研究

## 结论与建议

- **只给图片 CID：**本次 13 个跨平台 CID 中，`ipfs.filebase.io`、`meta.uxento.io` 和 `gateway.pinata.cloud` 都是 **13/13**。Filebase 最适合作首选；Uxento 响应也显示 Filebase，不应算成独立后端。用户指定的 CID 单测中，**4EVERLAND 子域式最快（111 ms）**，Filebase 次之（242 ms）；4EVERLAND 没参加 13-CID 对照，不能据此判定总体最快。
- **只做新币发现：**在本次 Portland VM 的共同样本里，GMGN 网页 WS 比 OKX 网页 WS 通常早 **0.27–0.36 秒**。但 GMGN 独立客户端被 Cloudflare 403 拦在握手，OKX 网页 WS 则已验证可直连。BNB Chain 的 Flap 仍以链上日志最常先到。保留链上核对和补漏，别把网页榜单上的新池当成新 mint。
- **发现与取图分开计时。**拿到创建指令里的 URI 不等于图片已经可取；拿到图片字节也不等于原 CID 已校验并 pin。建议分别记录 `detected → metadata → image bytes → pinned`，把队列、失败、短重试和来源覆盖也纳入统计。

## 1. 仓库基线与提前发现

检查的是 `c0deaf7` 的仓库默认配置，不代表生产环境；实现见 [fetchd.py](../src/fetchd.py)，流程见 [README](../README.md)。

| 平台 | 当前仓库发现与取图路径 | 能在交易执行前拿到什么 |
| --- | --- | --- |
| BSC · Flap | 默认 Shrine FLAP WS + BSC HTTP `eth_blockNumber` / `eth_getLogs`（每轮后等 350 ms）；配 `BSC_WSS` 后链上路径改为订阅 Portal `TokenCreated`。两条路拿 `meta` CID，再读 JSON 的 `image`。见 `flap_candidate_from_log`、`BscFlapWSSource`、`shrine_candidate`。 | [Portal 创建参数](https://docs.flap.sh/en/flap/developers/token-launcher-developers/launch-token-through-portal)有 `meta`。4 条实测交易中，2 条直调 Portal 含 CID；另 2 条顶层 calldata 未发现完整 CID 或 digest。可用 [bloXroute newTxs](https://docs.bloxroute.com/bsc/streams/newtxs-and-pendingtxs/newtxs-and-pendingtxs)筛选并解码已知直调入口，私下提交和中间合约路径仍需链上补漏。 |
| BSC · Four.meme Classic | 默认关闭；启用后每 15 秒 POST `/public/token/search`，直接拿 `imgUrl` / `image` / `logo`，没有 `TokenManager2` 订阅。现有 Shrine 解析会丢掉无 IPFS `meta` 的 Classic 事件。见 `FourMemeSource`、`shrine_candidate`。 | [上传流程](https://github.com/four-meme-community/fourmeme-docs/blob/main/docs/create-guide.md)先返回 `imgUrl`，再构造 `createToken(bytes,bytes)`。4 条实测 calldata 都能匹配 `requestId`，未发现字面图址；[Bitquery mempool](https://docs.bitquery.io/docs/blockchain/BSC/four-meme-mempool-API)可模拟发现候选地址，不代表能提前取图。[OpenFour](https://github.com/four-meme-community/openfour-docs/blob/main/docs/developer-guide.md)的 `tokenUri` 是另一条路径，本次未实测。 |
| Solana · Pump.fun | 默认 Chord `sort=new` 每 10 秒轮询，直接用 `image`；可开 PumpPortal WS，读 `uri` 或 `image`，两者都有时处理器仍先取 metadata。见 `SolanaChordSource`、`PumpPortalWSSource`。 | [create_v2](https://github.com/pump-fun/pump-public-docs/blob/main/docs/instructions/COIN_CREATION.md)能解出 mint、name、symbol、URI、creator；3 条真实交易的 mint、name、symbol、URI 与 WS 一致。[Helius preconfSubscribe](https://www.helius.dev/docs/pre-confirmations/overview)只在覆盖范围内提前，用 Preprocessed WS / LaserStream processed 补漏；付费流未实测。 |
| Solana · BONK / Bags | 没有专用 LaunchLab、DBC 或 ReStream 适配器；Chord 是否覆盖、归属是否正确均未核验。 | [LaunchLab](https://docs.raydium.io/products/launchlab/instructions)的 `InitializeV2` / `InitializeWithToken2022` 和 [Meteora DBC](https://github.com/meteoraag/dynamic-bonding-curve/blob/main/programs/dynamic-bonding-curve/src/instructions/initialize_pool/ix_initialize_virtual_pool_with_spl_token.rs)初始化参数均带 URI。BONK 按 `PlatformConfig` 归属；[Bags](https://docs.bags.fm/how-to-guides/partner-integration)按 launch authority / payer 或平台 PDA 核对，不靠 mint 后缀。 |

取图默认 4 workers、队列深度 500：本地 Kubo miss 后，`pin/add`（Bitswap）与 HTTP 上游竞速，不是只靠 DHT。Flap 专用网关、Filebase、Pinata 提供候选；raw CID 验 SHA-256，dag-pb 用原文件重算 CID 或校验 CAR 再导入。metadata / image 竞速默认 **5 / 25 秒**，Bitswap 额外补救默认 **3 秒**；带路径引用另走本地、原站和上游竞速（pin wait 默认 **45 秒**）；普通 HTTPS 下载默认 **20 秒**。失败快重试为 0.5/1/2/4/8 秒，再走 15/30 秒退避。见 `race_verified`、`worker`、`parse_args`。当前 `/health` 的 worker 分位数只统计成功样本，Pump 的 `event_ts` 是本机接收时间。

### 早期小样本：收到事件到拿到完整内容

| 数据源 | 实测 |
| --- | --- |
| PumpPortal | 5 条含 `signature/mint/traderPublicKey/name/symbol/uri`，没有直接图片字段。首个 JSON **8–2,522 ms**，中位 **72 ms**；3 张 IPFS 图 **16 / 146 / 2,028 ms**，Filebase 都最先到。另两张 Axiom 系 HTTPS 图后续直请求 **109 / 219 ms**，不是事件相对时间。 |
| Shrine · Flap | 4 条含 `token/txHash/blockNumber/timestamp/meta/metaUri`，没有直接图址；首个 JSON **8–147 ms**，完整图 **219–578 ms**（中位约 **325 ms**）。Flap Pinata 和 Filebase 各赢两次；一张 dag-pb 图的可验证 CAR 分别在事件后 **223 ms**（Filebase）和 **7,308 ms**（Pinata）返回。独立 19 条 race 中 RPC 日志先到 17 次、同毫秒 1 次、Shrine 先到 1 次；Shrine − RPC 中位 **+69 ms**。 |
| Shrine · Four.meme Classic | 4 条含 `token/txHash/requestId/engine/infoUri`，无直接图址或 metadata CID。4 个 `infoUri` 和 2 个公开历史 `static.four.meme` 图片均返回 `403`，发现已验证，取图未验证。 |
| Bags ReStream | 125 秒小样本订阅 ACK、4 次 pong，未收到 launch；后续 race 连接累计收到 47 次 pong，也没有 launch。 |

## 2. 网页订阅接口速查

以下是观察到的公开网页行为或公开数据服务，不是接口稳定性承诺。网页请求可以是快照、池状态或其它事件，不一定是新币创建。

| 平台 | URL、协议与可用性 |
| --- | --- |
| BONK / letsbonk.fun | `/advanced` 的 Newly Created 约每 5 秒 GET `https://launch-mint-v1.raydium.io/get/list`，使用 `sort=new&size=100&mintType=default&includeNsfw=true` 和三个 `platformId`。独立 GET `200`、100 条，包含 mint、name、symbol、creator、createAt、metadataUrl；样本未见创建签名。前端另连 `wss://cassandra-bq5oqs-fast-mainnet.helius-rpc.com/`，单配置 `confirmed` 的程序账号订阅独立握手 `101`、有 ACK，75 秒无通知。不是创建专用事件，不能把该配置与列表的三个配置等同。 |
| Bags | Bundle 有 `wss://nats.bags.fm`，NATS `INFO` 显示 `auth_required: true`，未见网页订阅主题。另有官方 `wss://restream.bags.fm`，免 key 订阅成功，事件协议是 `launchpad_launch:BAGS;` + varint 长度 + protobuf；文档 schema 有 `mint`，未获真实帧核实。 |
| Pump.fun | New 页实见 `https://frontend-api-v3.pump.fun/coins/boards/new` 返回 `200`，浏览器连 `wss://frontend-api-v3.pump.fun/stream`；独立握手 `101` 后 8 秒无主动帧，没有拿到创建订阅。Bundle 还有 `wss://prod-v2.nats.realtime.pump.fun`、`wss://multichain-prod.nats.realtime.pump.fun`，主 NATS 握手要求认证。可用的第三方替代是 [PumpPortal](https://pumpportal.fun/FAQ) 的 `wss://pumpportal.fun/api/data`，文档标注 processed。 |
| Flap | BNB 网页约每 5 秒轮询 `https://bnb.taxed.fun/v3/board`，浏览器曾返回 `200`，普通独立请求 Cloudflare `403`。Bundle 候选 `wss://flap.rcto.fun/latest` 独立握手 `502`，用途未验证。第三方 Shrine 可实收：`wss://api.shrine.trade/bnb/api/launches/ws?protocols=FLAP,FOURMEME`，通过查询参数选协议。 |
| Four.meme | 原站因地区限制 `403`，原生订阅未验证；可用链上 `TokenManager2.TokenCreate` 和第三方 Shrine，不把它们当作网页接口。 |
| GMGN | 浏览器实收 `wss://ws.gmgn.ai/trs_ws` 上的 `trenches_delta`。独立客户端 `403`；流程见下。 |
| OKX 扫链 | `wss://wsdexpri.okx.com/ws/v5/ipublic` 网页频道 `dex-market-memepump-new-token`，独立收到 ACK 和 Solana/BNB 实际新币数据，无 Cookie 或 API key。字段有 `ca/name/smbl/creator/createTime/protoId/logo`，`logo` 可能是占位图。另一个文档 v6 入口 `wss://wsdex.okx.com/ws/v6/dex`，无认证订阅返回 `60011: Please log in`。 |

已观察或验证的订阅帧（每行单独发送）：

```jsonl
{"method":"subscribeNewToken"}
{"type":"subscribe","event":"launchpad_launch:BAGS"}
{"type":"ping"}
{"op":"subscribe","args":[{"channel":"dex-market-memepump-new-token","chainIndex":"501"},{"channel":"dex-market-memepump-new-token","chainIndex":"56"}]}
{"jsonrpc":"2.0","method":"programSubscribe","params":["LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj",{"encoding":"base64","commitment":"confirmed","filters":[{"memcmp":{"offset":0,"bytes":"iUE1qg7KXeV","encoding":"base58"}},{"memcmp":{"offset":173,"bytes":"FfYek5vEz23cMkWsdJwG2oa6EphsvXSHrGpdALN4g6W1","encoding":"base58"}}]}],"id":1}
```

分别用于 PumpPortal、[Bags ReStream](https://docs.bags.fm/data-streaming/restream/connecting-with-ws)（`ping` 至少每 60 秒，实测 25 秒）、OKX（501 为 Solana，56 为 BNB Chain）及 BONK 的 Helius RPC。链上基线用 Solana RPC `logsSubscribe`（processed）和 BSC RPC `eth_subscribe` 日志，按实际创建指令或事件归属。

### GMGN 握手：浏览器成功，独立客户端未成功

1. 浏览器先 GET `https://gmgn.ai/trs/api/v1/trenches_rank` 的当前快照，从中取对应链的 `filter_id` 和 `version`。
2. 在 `wss://ws.gmgn.ai/trs_ws` 上以相同的快照参数发下列订阅。抓包中 Solana 和 BNB Chain 都确认了快照、订阅、下行的对应关系；`nc` 是新建榜，不包括 `ncp` / `cp`。同时观察到的 `/v2/ws` 和 `/rrs_ws` 并非这次承载新建增量的连接。

```json
{
  "action": "subscribe",
  "channel": "trenches_delta",
  "f": "w",
  "id": "<请求 UUID>",
  "rg": "or",
  "data": [
    {"chain": "sol", "filter_id": "<sol_nc_...>", "version": "<快照版本>"}
  ]
}
```

BNB Chain 用 `chain: "bsc"` 和对应 `bsc_nc_...`。下行 `data.fid/v/a/r/t` 分别用于列表 ID、版本、新增、移除和 token 行；token 行可见 `a/nm/s/ct/lpp`（地址、名称、符号、创建时间、平台）。

未登录浏览器握手 `101`，该请求没有 Cookie。普通独立客户端分别试了实际 URL 查询参数 + 普通头、只带普通头、裸连，三组全部在订阅前收到 Cloudflare `403`；具体边缘规则不明，没有绕过或测 Cookie 有效期。没有独立 GMGN 对跑。官方 [market skill](https://github.com/GMGNAI/gmgn-skills/blob/main/skills/gmgn-market/SKILL.md) 的 `POST /v1/trenches` 可查询 `new_creation`（`sol` / `bsc`），需要 [GMGN API key](https://docs.gmgn.ai/index/gmgn-agent-api.md)，是 REST 快照而非实时流；未查到官方公开新币 WS。

## 3. GMGN、OKX 和链上到达竞速

测量在 Portland, Oregon 开发 VM。两个浏览器 WS 用同一台机器的单调时钟记录帧到达，按链 + token 地址去重配对；OKX 两条 socket 取首帧。网页对跑 **20 分 40 秒**，共同样本 **593 个**：Solana 397 个，OKX − GMGN（最小 / 中位 / p90）**+170 / +364 / +627 ms**；BNB Chain 196 个，**−91 / +274 / +380 ms**。GMGN **592/593** 先到；任用一条 OKX socket，中位差仍分别为 365–366 ms 和 276–279 ms。

与链上基线重叠 **992.3 秒**。负值表示比本机收到 RPC 日志更早，不代表比链上执行更早，也不是交易进入 mempool 的时间。

| 平台 | GMGN / OKX 各匹配基线 | GMGN 相对 RPC 中位 | OKX 相对 RPC 中位 | OKX − GMGN 最小 / 中位 / p90 | 最早来源（含链上） |
| --- | ---: | ---: | ---: | --- | --- |
| Solana · Pump.fun（含 Mayhem） | 各 320/320 | −142 ms | +208 ms | +174 / +353 / +621 ms | GMGN 312；RPC 8 |
| BNB · Flap | 各 136/136 | +29 ms | +305 ms | +57 / +277 / +383 ms | RPC 110；GMGN 26 |
| BNB · Four.meme Classic | 各 32/32 | −13 ms | +271 ms | −91 / +276 / +389 ms | GMGN 18；RPC 14 |

PumpPortal 匹配 **99/320**（相对 RPC 中位 **+4 ms**）；Shrine 匹配 Flap **128/136**（**+139 ms**）、Four.meme **31/32**（**+99 ms**）。独立 OKX 对网页共同样本约快 **5 ms**，没有补上与 GMGN 的差距。有区块时间的样本，GMGN / OKX 相对区块时间的中位数是 Pump **+540 / +898 ms**（202 条），Flap **+590 / +905 ms**（135 条），Four.meme **+530 / +815 ms**（32 条）；区块时间粒度为秒，不用于精确 feed-to-feed 差值。LaunchLab 基线只成功解出 1 个唯一 mint，有交易补查超时；Bags 无实收 launch，均不能给可信时差。

| 服务 | 本窗口实收 | 配置或文档列出，未做同币竞速 |
| --- | --- | --- |
| GMGN | **Solana、BNB Chain**；含 Pump.fun、Mayhem、Meteora 曲线、Raydium LaunchLab、Flap、Four.meme 及部分 DEX 新池。 | 文档还列 Base、Ethereum、Arbitrum、HyperEVM、Robinhood、Arc、Stable、Avalanche、Elysium；Solana 列 BONK、Bags 等平台，不能从 LaunchLab 标记推定归属 BONK。 |
| OKX | **Solana、BNB Chain、Base、X Layer、Ethereum、Robinhood、Arc、Elysium**；实收有 Pump.fun、Mayhem、Dynamic BC、LaunchLab、Four.Meme、Flap Tax 等。 | TRON、HyperEVM 有订阅但未收新币帧；配置列 BONK、Bags，实际覆盖率未知。 |

匹配率只针对这次基线、重叠时间和成功解析的事件。上表的广义新币/新池链覆盖与同币竞速覆盖不是一回事；地理位置、RPC provider、过滤器和网络状态都可能改变到达顺序。

## 4. 前端实际用的 IPFS 网关和 CDN

Chrome CDP 共采集 17 个页面，记录 URL、状态、TTFB、`server`、`cf-cache-status`、`x-ipfs-path`、`age`，并搜索已加载 JS 中的 IPFS、Pinata、Filebase、w3s、4EVERLAND、Irys、Arweave 等引用。Bundle 中出现的域名不等于实际使用；前端 CDP TTFB 也可能受浏览器缓存影响，不与独立 GET 直接比。

| 平台 | Metadata JSON | 图片链路及证据 |
| --- | --- | --- |
| Pump.fun | 新币榜单给 metadata URI，多条指向 `ipfs.io`；还实见浏览器 GET `pump.mypinata.cloud/ipfs/<CID>`，JSON `200`，TTFB **176 ms**。 | 直读 `pump.mypinata.cloud/ipfs/<CID>?img-width=72&img-height=72`（共 132 条成功图，另有其它尺寸）；`images.pump.fun/coin-image/<mint>?src=<上游>` 是代理（36 条成功图，TTFB 中位 **95 ms**），上游实见 Pinata、GMGN、Axiom CDN、`imagedelivery.net`。 |
| Flap | [官方网关文档](https://docs.flap.sh/en/flap/v2/developers/flap-infrastructures/flap-ipfs-gateway)和独立 GET 确认 `flap.mypinata.cloud/ipfs/<CID>`；未见网页直读 JSON。 | 实见 22 条 `flap.sh/_next/image?url=<Flap Pinata URL>&w=96&q=75`（另见 `w=750`）返回 `200`；Cloudflare `DYNAMIC` 可能同时有缓存 `age`。`bnb.taxed.fun` 本轮 `403`。 |
| BONK | Raydium 榜单 `metadataUrl` 因币而异，含 Filebase、Pinata、Irys、LaunchBlitz、Uxento、`ipfs.io`。实测 LaunchBlitz `/async/<id>.json`、专用 Filebase `/ipfs/<CID>`、Irys `/<id>` 均 `200`。 | 实见 `meta.uxento.io/ipfs/<CID>`、Filebase、Pump Pinata、公共 Pinata，以及 Axiom DigitalOcean CDN、LaunchBlitz `/async/<id>.webp` 等。不是统一 BONK 网关。 |
| Bags | `api2.bags.fm` 榜单给 `icon`，未验证原始 JSON 网关。 | `cdn.bags.fm/images/<mint>.webp` 实见 16 条 `200`，按 mint 寻址，响应可见 Cloudflare `BYPASS`。Bundle 提及 `wsrv.nl`、Filebase、Pinata、`dweb.link`，未验证为实际图片上游。 |
| GMGN | 有 Trenches 列表快照，未验证原始 JSON 网关。 | 实见 `gmgn.ai/external-res[-asia 或 -va]/<hash>_v2.webp` 和 GIF，53 条 `200`，不少为 Cloudflare `HIT`；bundle 的 `gateway.ipfs.io` 不是已验证上游。 |
| OKX | WS 给 `logo`；原始 JSON 网关未验证。 | 浏览器中实见 `static.oklink.com/cdn/web3/currency/token/.../type=default_350_0` 报价币图；从历史真实 token 数据选取 `static.coinall.ltd/.../large/shared-logo-.../type=default_90_0`，独立 GET `200 image/jpeg`、**759 ms**。上游 IPFS 未验证。 |
| Four.meme Classic | 文档给上传 `imgUrl`，未验证前端 JSON CID。 | 文档路径 `static.four.meme/market/...`；当前 VM 地理限制 `403`，拦截页的 S3 品牌资源不是币图。 |
| Meteora / DBC | `launch.meteora.ag` 是 Launch Guide；未验证统一 DBC JSON 网关。 | Meteora App 实见 `static.datapi.jup.ag/token-icons/<hash>.webp`，16 条 `200`，TTFB 中位 **17 ms**；是 Jupiter CDN，不代表 DBC 通用上游。 |
| Axiom、Moonshot、Believe、Boop、Heaven | 未验证。 | Axiom Pulse、DEX Screener Moonshot 遇到 Cloudflare 验证；`moon.it` 显示 Back soon；Believe、Heaven 部署暂停（`402`）；Boop 只抓到品牌资源和 `/_next/image`。Axiom CDN 在 Pump/BONK 请求中实见，未证实是 Pulse 的直接路径。 |

## 5. 只给 CID 的网关对照

### 13 个 CID：跨平台 GET

取 13 个不同 CID（6 个 metadata JSON、7 张图片，来自 12 月 14 日的 Pump/Flap 新币及本轮浏览器样本），普通 HTTPS GET，记录完整响应和 TTFB。成功按样本预期验证 JSON 结构或图片 MIME 与非空字节，并比对同 CID 的 SHA-256 一致性；这不是 dag-pb CID 或 CAR 校验。以下中位仅基于成功响应，包含连接开销；无法判别冷、热命中，也不是首次可用时间。

| CID 路径 | 有效 / 状态 | 成功 TTFB 中位 | 结论 |
| --- | --- | ---: | --- |
| `ipfs.filebase.io/ipfs/<CID>` | 13/13 | 209 ms | 覆盖 Pump、Flap 和 BONK 样本。 |
| `meta.uxento.io/ipfs/<CID>` | 13/13 | 331 ms | 同样成功；响应也显示 Filebase。 |
| `gateway.pinata.cloud/ipfs/<CID>` | 13/13 | 5,687 ms | 有跨平台覆盖，速度明显较慢。 |
| `pump.mypinata.cloud/ipfs/<CID>` | 10/13；3×403 | 575 ms | 也返回了 2 张 Flap 和 2 张 BONK 样本图，不是通用接口保证。 |
| `flap.mypinata.cloud/ipfs/<CID>` | 6/13；7×403 | 533 ms | 5 个 Flap 样本和 1 张 Pump 图；官方仍要求 Flap pin。 |
| BONK 样本的 `chubby-amethyst-finch.myfilebase.com/ipfs/<CID>` | 1/13；12×404 | 154 ms | 自己的原始图片和另测 metadata 都能取，外部样本基本失败。 |
| `ipfs.io/ipfs/<CID>`、`<CID>.ipfs.dweb.link/` | 各 0/13，全 429 | — | 本 VM 受限；补测 `gateway.ipfs.io` 也是 6 次全 429。 |
| `ipfs.launchblitz.ai/ipfs/<CID>`、`dynamic-ipfs.raydium.io/ipfs/<CID>` | 各 0/13，全 404 | — | LaunchBlitz 的实际 `/async/<id>.{json,webp}` 可用；Raydium 只确认 bundle 有专用路径。 |
| `cloudflare-ipfs.com/ipfs/<CID>` | 0/13，DNS 无法解析 | — | 本 VM 不可用。 |

额外对照：Flap bundle 里的 `magenta-naval-penguin-822.mypinata.cloud` 返回 2/2 个 Flap 样本，对 4 个外部样本均 `403`。按 mint/hash 寻址的前端 CDN 没有用随机 CID 判断权限，因为它们不是通用 IPFS 接口。

### 指定图片 CID：4EVERLAND 子域式优先试

CID：`bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm`

直达：[4EVERLAND 子域式](https://bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm.ipfs.4everland.io/) · [Filebase](https://ipfs.filebase.io/ipfs/bafybeig4ixnfia6xo7uhwhgz3cap7prvq66q6oi7l3iulcx5wn2fj476qm)

| URL 形式或网关 | 单次 TTFB / 结果 |
| --- | --- |
| `https://<CID>.ipfs.4everland.io/` | **111 ms**，本样本最快 |
| `https://ipfs.filebase.io/ipfs/<CID>` | **242 ms** |
| `https://flap.mypinata.cloud/ipfs/<CID>` | **373 ms** |
| `https://pump.mypinata.cloud/ipfs/<CID>` | **504 ms** |
| `https://meta.uxento.io/ipfs/<CID>` | **650 ms**，经 302 到专用 `myfilebase.com` |
| IPFS Lens / Orbitor | **约 800 ms** |
| `https://gateway.pinata.cloud/ipfs/<CID>` | **约 4.8 s** |
| `https://ipfs.4everland.io/ipfs/<CID>` | HTTP 200，但 **20 秒**超时，响应体未完整，不能算成功 |
| ipfs.io / dweb / w3s / NFT.Storage | 429 |
| Lighthouse / DGET / Storry / Trustless Gateway | 分别 402 / 403 / 500 / 522 |
| cloudflare-ipfs / cf-ipfs | DNS 无法解析 |

实际使用给定 CID 时可先并跑 **4EVERLAND 子域式 + Filebase**，再按已知来源加入 Flap/Pump 专用网关。上架前用一批刚创建、已知上传来源的新 CID 验证冷命中率和长尾；不要因为一次 111 ms 就把 4EVERLAND 定为唯一主路。

## 6. 下一步

1. 发现侧先并跑 BSC 链上日志、一个 PumpPortal 连接和 OKX 网页流做对照，统一用交易签名/哈希和 mint/地址做匹配。向 GMGN 询问授权实时流；仅能接 REST 时单独测轮询，而不是把快照当实时推送。BONK/Bags 用真实创建样本验证 LaunchLab/DBC 归属后再估提前量。
2. 已知 CID 时用平台专用网关 + 通用网关竞速，按校验结果择优。产品如果可先展示再 pin，可以优先试明确给出的 CDN 图址，同时过滤占位图。`/_next/image` 或 `img-width` 可能改变字节，不能按原 CID 写入 Kubo；JSON CID 也不能当图片 CID，先解析 `image`。
3. Four.meme Classic 单独确认授权或官方数据源能否稳定给 `imgUrl`，再评估提前发现的采购价值。不要把地理限制或 Cloudflare 拦截算成无数据覆盖，也不要为调研绕过。

观测时间为 2026-12-14 至 2026-12-17（开发 VM 时间）；没有验证生产配置、付费提前流、交易落块前图片首次可用时间或生产负载。原始探针、CDP 记录和汇总保存在研究 VM 的 `~/.devin-files/`（`meme_launch_probe.jsonl`、`launchpad_ws/`、`launchpad_race/`、`gmgn_ws/`、`launchpad_gateways/`）；仓库仅提交报告，不提交原始日志、Cookie、token 或其他凭据。
