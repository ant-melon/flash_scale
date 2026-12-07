# Flash Sale 高并发秒杀系统 — 设计文档

> 项目路径：`/Users/melonwong/dev/Go/flash_scale`
> 定位：学习用高并发分布式系统，覆盖「高并发架构设计 + Go 并发编程 + 服务治理 + 容器化运维」。
> 原则：**核心并发原理全部原生手写，go-zero 只用在微服务通信层**，保证每一行关键代码都可追、可改、可测。
> 当前版本：Go 1.27.4 / go-zero v1.11.0 / Redis 7 / Kafka 3.7 / MySQL 8.0 / etcd v3.5。
>
> **项目内含四套系统**，共用同一套项目框架（module、Makefile、Docker/CI 约定与通用 pkg 工具），端口、配置前缀、Redis key 全部隔离：
> - **系统一 · 秒杀系统**：练「正确性与异步化」——原子扣减、削峰、幂等落库。
> - **系统二 · 广告平台侧**：练「低延迟与降级」——时延预算、兜底降级、频控、预算 pacing、异步计数。
> - **系统三 · 媒体侧**：练「跨服务边界与统一契约」——gRPC 契约、服务发现、两侧频控分离、幂等回传、可插拔平台接缝。
> - **系统四 · 游戏域**：练「游戏抽奖的正确性与可审计」——加权随机 + 保底原子判定、库存一致性、可重放 seed、连开幂等键设计。

---

## 1. 项目目标

| 目标 | 实现方式 |
|---|---|
| 掌握限流与削峰 | IP 令牌桶限流、Kafka 异步队列、Worker Pool 有界队列 |
| 掌握原子性与防超卖 | Redis Lua 脚本一次执行「查库存 + 查重 + 扣减」 |
| 掌握幂等与可靠消费 | Kafka `key=order_id` 保序、失败不标记 offset、MySQL 唯一键幂等 |
| 掌握 Go 并发原语 | `context` 透传、`singleflight`、原子计数、`errgroup` 思想、goroutine 退出路径 |
| 掌握微服务基础 | proto 契约、gRPC/zrpc、服务发现三模式（DNS / etcd / static） |
| 掌握部署运维 | Docker Compose、K8s Headless Service / Deployment / HPA / 探针、CI 流水线 |

---

## 2. 整体架构

完整架构图见 [architecture.svg](./architecture.svg)。

八条请求链路：

- **链路 A（抢购，全原生）**：`gateway:8000` → 反向代理 → `seckill:8080` → Redis Lua 原子扣减 → Kafka 生产 → `order` 消费者 → Worker Pool → MySQL 落库。
- **链路 B（查询，go-zero）**：`gateway:8000` → zrpc 客户端（服务发现）→ `orderquery:9000` → MySQL 查询 → gRPC 状态码映射 → HTTP 响应。
- **链路 C（平台侧取广告）**：`adgateway:8100` → 80ms 预算 → `adengine:9100.Decide` → 召回/eCPM/频控/预算 → 超时兜底。
- **链路 D（平台侧事件）**：`adgateway` → Kafka `ad.events` → `adworker` → MySQL 幂等落库与统计聚合。
- **链路 E（媒体侧取广告）**：壁纸 App → `mediagateway:8200` → 体验频控 → `AdPlatform.GetAd` RPC → `adengine` → creatives / 兜底。
- **链路 F（媒体侧事件回传）**：`mediagateway` → `AdPlatform.ReportEvent` RPC → Kafka `ad.events` → `adworker` → MySQL（event_id 幂等）。
- **链路 G（游戏开箱）**：`gamegateway:8300` → 限流 + 80ms 预算 → `gameengine:9200.Draw` → Redis Lua 加权随机 + 保底 + 扣库存 → 返回奖品 + seed。
- **链路 H（游戏发奖落库）**：每个开箱结果 → Kafka `game.draw` → `gameworker` → MySQL `game_draws`（draw_id + prize_seq 幂等）→ UPSERT `game_stats`。

### 服务清单

| 服务 | 端口 | 形态 | 职责 |
|---|---|---|---|
| gateway | 8000 | 原生 `net/http` + zrpc 客户端 | 统一入口、IP 限流、反向代理、`/api/order` 聚合 |
| seckill | 8080 | 原生 `net/http` | 抢购、查库存、健康检查、Prometheus 指标 |
| order | — | 原生 Kafka Consumer Group | 消费订单消息、Worker Pool 并发落库 |
| orderquery | 9000 | go-zero zrpc Server | 按订单 ID 查询，gRPC 接口 |
| redis | 6379 | 基础设施 | 库存计数、已购用户集合 |
| kafka | 29092(宿主)/9092(容器) | 基础设施 | 订单消息 `seckill.orders` |
| mysql | 3306 | 基础设施 | `orders` 订单表，唯一键保证幂等 |
| etcd | 2379 | 基础设施（可选） | 本地学习服务注册与 Watch 发现 |
| adgateway | 8100 | 原生 `net/http` + zrpc 客户端 | 平台对外 HTTP 入口：时延预算、降级兜底、事件上报 |
| adengine | 9100 | go-zero zrpc Server（**双 service**） | `ad.AdEngine.Decide` 内部决策 + `adplatform.AdPlatform.GetAd/ReportEvent` 媒体契约 |
| adworker | — | 原生 Kafka Consumer + Worker Pool | 广告事件幂等落库与统计聚合（平台侧/媒体侧事件共同下游） |
| mediagateway | 8200 | 原生 `net/http` + zrpc 客户端 | 媒体侧入口：体验频控、80ms 预算、兜底、事件回传 |
| gamegateway | 8300 | 原生 `net/http` + zrpc 客户端 | 游戏抽奖入口：限流、80ms 预算、开箱/保底查询、发奖事件 |
| gameengine | 9200 | go-zero zrpc Server | 抽奖决策：`Draw` / `GetPity`，Lua 原子判定 |
| gameworker | — | 原生 Kafka Consumer + Worker Pool | 开箱结果幂等落库与统计聚合 |

---

## 3. 核心链路详解

### 3.1 抢购链路

1. `cmd/gateway/main.go`：请求先进 `lim.Middleware`（IP 令牌桶），`/` 前缀走 `httputil.NewSingleHostReverseProxy` 转发到 `seckill:8080`。
2. `cmd/seckill/main.go:50~57`：路由 `POST /api/seckill` = `限流 → 指标埋点 → handler` 的中间件嵌套。
3. `internal/handler/seckill.go:20`：JSON 解码与参数校验，把业务错误映射为 `code:-1`（售罄）/`-2`（重复）。
4. `internal/service/seckill.go:45`：`SecKill` 先调 `store.SecKill` 扣库存，成功后生成 UUID 订单号，调 `producer.Send` 投递 Kafka。
5. `internal/repository/redis/client.go:36`：用 `go:embed` 预加载 `seckill.lua`，`script.Run` 一次往返完成原子操作。
6. `internal/repository/redis/seckill.lua`：

   ```lua
   local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
   local want = tonumber(ARGV[2])
   if stock < want then return -1 end
   if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -2 end
   redis.call('SADD', KEYS[2], ARGV[1])
   redis.call('DECRBY', KEYS[1], want)
   return stock - want
   ```

### 3.2 异步落库链路

- `cmd/order/main.go:38` 的 `ConsumeClaim` 不直接处理消息，而是 `pool.Submit` 交给 Worker Pool，拉取与 DB 写入解耦。
- 只有 `CreateOrder` 成功才 `sess.MarkMessage(m, "")`；失败不标记，依赖重投。
- `internal/repository/mysql/order.go:52`：捕获 MySQL 错误码 `1062`（唯一键冲突）并视为成功，实现幂等。
- `scripts/init.sql` 中 `UNIQUE KEY uk_activity_user (activity_id, user_id)` 是幂等的物理保证。

### 3.3 订单查询链路（go-zero 部分）

1. `api/proto/order.proto` 定义 `GetOrderReq/Resp` 与 `service OrderQuery`；`order/*.pb.go` 由 goctl 生成，不手改。
2. `cmd/gateway/main.go:57~59`：`zrpc.MustNewClient(rpcConf)` 建立连接，`order.NewOrderQueryClient(conn)` 复用连接构造 gRPC 客户端。
3. `cmd/gateway/main.go:145` 的 `orderHandler` 把 HTTP 查询映射为 gRPC 调用，并按 `codes.NotFound` / `DeadlineExceeded` 映射 HTTP 状态码。
4. `orderquery/order.go:38`：`zrpc.MustNewServer` 注册 `OrderQueryServer`；dev/test 模式注册 gRPC reflection。
5. `orderquery/internal/server` → `logic` → `svc`：goctl 三层结构。`logic` 做参数与错误码，`svc` 持有可复用的 MySQL Repo 与 `logx` 上下文日志。

---

## 4. 关键设计决策

| 设计 | 做法 | 原因 |
|---|---|---|
| 原子扣库存 | Redis Lua 单脚本 | 拆成 GET+DECRBY 会在两条命令间被并发插入，导致超卖 |
| 防重复抢购 | Lua 内 `SISMEMBER` + `SADD` 已购集合 | 与库存判断在同一原子块内，无竞态 |
| 缓存击穿防护 | `singleflight.Group` 合并同活动库存查询 | 大量并发查询同一 key 只回源一次 |
| 单机限流 | 每 IP 独立 `rate.Limiter` + 后台清理过期桶 | 保护服务不被单 IP 打满，同时避免 map 无限增长 |
| 削峰 | Kafka 同步生产（`WaitForAll`）+ 有界 Worker Pool | 瞬时流量写队列而非直接压 MySQL；队列满时 `Submit` 返回错误 |
| 可靠消费 | 失败不 `MarkMessage` + 唯一键幂等 | 重投不可避免，落库侧必须幂等 |
| 消息有序 | `key = order_id` 的哈希分区 | 同一订单的消息落同一分区，避免乱序 |
| 服务发现 | DNS 默认 / etcd 可选 / static 兜底 | K8s 用 Headless Service DNS 是主流；etcd 仅本地学习；static 供 CI |
| 原生 + go-zero 共存 | 核心链路手写，仅跨服务 RPC 用 go-zero | 学习原理优先；框架只用在真正需要生态的地方 |

### 服务发现三模式

`cmd/gateway/main.go:114` 的 `newRPCClientConf()` 按环境变量 `ORDER_QUERY_DISCOVERY` 切换：

| 模式 | 配置 | 适用场景 |
|---|---|---|
| `dns`（默认） | `conf.Target = "dns:///orderquery:9000"` | K8s Headless Service / Docker Compose 内置 DNS，服务端零注册，go-zrpc P2C+EWMA 负载均衡 |
| `etcd` | `conf.Etcd = discov.EtcdConf{Hosts, Key: "order.rpc"}` | 本地学习租约注册、优雅退出删 key、Watch 变更 |
| `static` | `conf.Endpoints = [...]string` | CI / 单测直连单实例，零外部依赖 |

---

## 4.5 系统二 · 广告系统（完全独立）

广告系统与秒杀系统**完全独立**，只共用 Go module、Makefile/Docker/CI 约定，以及 `internal/pkg/{limiter,workerpool,observability,response}` 等无状态工具包。隔离维度见架构图「隔离边界」表。

### 服务与链路

| 服务 | 端口 | 形态 | 职责 |
|---|---|---|---|
| adgateway | 8100 | 原生 `net/http` + zrpc 客户端 + Kafka 同步生产 | 广告请求入口：时延预算、降级兜底、曝光/点击事件上报 |
| adengine | 9100 | go-zero zrpc Server | 决策引擎：召回 → eCPM 粗排 → 频控 → 预算扣减 |
| adworker | — | 原生 Kafka Consumer Group + Worker Pool | 消费 `ad.events`，幂等落库 + 统计聚合 |

两条链路：

- **链路 C（广告决策）**：`GET /api/ad?slot=feed&uid=u1` → adgateway 建立 80ms 时延预算（`context.WithTimeout`）→ zrpc 调 adengine → 召回（`ad:candidates:feed`）→ eCPM 粗排（`bid × ctr / 10000`）→ 频控 Lua（`ad:freq:{uid}:{slot}`）→ 预算 Lua（`ad:budget:{adID}` 原子扣减）→ 返回 ads。**任一步超时或失败，gateway 返回兜底广告**（`fallback: true`），保证请求永不空手。
- **链路 D（事件回传）**：`POST /api/ad/event` 上报曝光/点击 → adgateway 写 Kafka `ad.events`（key=event_id 保序）→ adworker 消费 → Worker Pool → MySQL `ad_events` 按 event_id 唯一键幂等落库 → UPSERT `ad_stats` 聚合计数。

### 学习点（与秒杀互补）

| 学习点 | 实现 | 代码位置 |
|---|---|---|
| 时延预算 | gateway 用 `context.WithTimeout(budget)` 贯穿 gRPC 调用，下游每步检查 `ctx.Err()` | `cmd/adgateway/main.go:decide`、`adengine/internal/logic/decidelogic.go` |
| 降级兜底 | 超时/错误/空结果都返回内置 fallback 广告，HTTP 始终 200 | `cmd/adgateway/main.go:fallbackAd` |
| 频控滑动窗口 | Lua 原子 `GET → INCR → EXPIRE`，窗口内超次数拒绝 | `internal/ad/repository/redis/frequency.lua` |
| 预算 pacing | Lua 原子 `GET → 判足 → DECRBY`，防超预算 | `internal/ad/repository/redis/budget.lua` |
| eCPM 竞价 | 按 `bid × ctr` 降序，高 CTR 低出价可胜过低 CTR 高出价 | `adengine/internal/logic/decidelogic.go:Decide` |
| 异步计数幂等 | event_id 唯一键 + 1062 视为成功 + UPSERT 聚合 | `internal/ad/repository/mysql/event.go` |

### Lua 脚本

```lua
-- frequency.lua：KEYS[1]=ad:freq:{uid}:{slot}, ARGV[1]=窗口秒数, ARGV[2]=上限
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
if n >= tonumber(ARGV[2]) then return 0 end
redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ARGV[1])
return 1

-- budget.lua：KEYS[1]=ad:budget:{adID}, ARGV[1]=本次扣减（分）
local remain = tonumber(redis.call('GET', KEYS[1]) or '0')
if remain < tonumber(ARGV[1]) then return -1 end
redis.call('DECRBY', KEYS[1], ARGV[1])
return remain - tonumber(ARGV[1])
```

### 广告系统配置（`AD_` 前缀）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `AD_GATEWAY_ADDR` | `:8100` | adgateway 监听地址 |
| `AD_ENGINE_TARGET` | `dns:///adengine:9100` | 决策服务目标（DNS 模式） |
| `AD_DISCOVERY` | `dns` | `dns` / `etcd` / `static`，与秒杀同构 |
| `AD_REDIS_ADDR` | `127.0.0.1:6379` | Redis 地址 |
| `AD_MYSQL_DSN` | `root:root@tcp(127.0.0.1:3306)/flash_sale...` | MySQL 连接串 |
| `AD_KAFKA_BROKERS` | `127.0.0.1:9092` | Kafka broker |
| `AD_KAFKA_TOPIC` | `ad.events` | 广告事件主题 |
| `AD_KAFKA_GROUP` | `ad-worker` | 消费组 |
| `AD_DEADLINE_MS` | `80` | 决策链路时延预算（毫秒） |
| `AD_FREQ_LIMIT` / `AD_FREQ_WINDOW_SEC` | `3` / `3600` | 频控上限与窗口 |
| `AD_WORKER_NUM` / `AD_WORKER_QUEUE_SIZE` | `8` / `80` | Worker 数与队列容量 |

### 广告系统数据表

```sql
ad_events(event_id PK, ad_id, slot_id, user_id, event_type, created_at)  -- 事件明细，event_id 幂等
ad_stats(ad_id, stat_date, impressions, clicks)                          -- 日聚合，复合主键
```

广告候选池由 adengine 启动时自动 seed（`svc/servicecontext.go:seedDemoCandidates`，幂等），写入 Redis `ad:candidates:feed` 与 `ad:meta:*`。

---

## 4.6 系统三 · 媒体侧（壁纸 App 接入层）

> 完整设计见 [MEDIA_SIDE_DESIGN.md](./MEDIA_SIDE_DESIGN.md)，文件级执行计划见 [MEDIA_SIDE_EXECUTION_PLAN.md](./MEDIA_SIDE_EXECUTION_PLAN.md)。本节是实现后的落地说明。

### 服务与契约

媒体侧只新增 **1 个进程** `mediagateway:8200`，其余全部复用平台侧。两套系统之间是一条**纯 gRPC 链路**，由平台方定义并拥有契约：

```protobuf
// api/proto/adplatform.proto
service AdPlatform {
  rpc GetAd(GetAdReq) returns (GetAdResp);          // 取广告（复用 Decide 流水线）
  rpc ReportEvent(ReportEventReq) returns (ReportEventResp); // 事件回传
}
```

`adengine` 在同一个 `grpc.Server`（9100 端口）上注册**两个 service**：内部 `ad.AdEngine.Decide`（adgateway 用）与对外 `adplatform.AdPlatform`（mediagateway 用）。`adplatformserver.go` 是手写适配层：`GetAd` 直接调 `logic.NewDecideLogic(...).Decide(...)`，**不复制任何决策逻辑**；`ReportEvent` 把消息写入 `ad.events`，payload 格式与 `adgateway.reportEvent` 完全一致，`adworker` 零改动消费。

### 两条链路

- **链路 E（取广告）**：`GET /api/media/ad?slot=feed&uid=u1` → 媒体侧体验频控（`media:freq:{uid}:{slot}`）→ `context.WithTimeout(80ms)` → `AdPlatform.GetAd` → 平台侧 `Decide`（召回 → eCPM → 频控 → 预算）→ 非空返回 creatives（`platform:"self"`），超时/错误/空结果返回自有兜底广告，HTTP 始终 200 + `fallback`/`reason`。
- **链路 F（事件回传）**：`POST /api/media/event` → `event_id := uuid.NewString()` → `AdPlatform.ReportEvent` → `adengine` 生产 Kafka → `adworker` 幂等落库。App 重试必须**复用同一个 event_id**，1062 唯一键保证只计一次。

### 关键设计决策

| 决策 | 理由 |
|---|---|
| 媒体侧与平台侧**分别**做频控 | 语义不同：媒体侧是「用户体验频控」（`media:freq`），平台侧是「投放频控」（`ad:freq`），互不干扰 |
| 事件回传走 RPC 而非直接写 Kafka | 事件是「发给平台的计费依据」，走契约才符合同层语义；将来换第三方平台只改实现 |
| 契约归平台方定义 | 媒体侧只依赖 pb 包；加第二家平台时主链路零改动（可插拔接缝） |
| 兜底放媒体侧 | 流拍/超时时由 App 侧自有素材兜底，保证展示位不空，且不依赖平台可用性 |
| 同步回传是**已知妥协** | 生产应演进为「本地 Kafka + 批量 RPC 回传」，本期为简化保留同步版 |

### 媒体侧配置（`MEDIA_` 前缀）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `MEDIA_GATEWAY_ADDR` | `:8200` | 媒体侧 HTTP 入口 |
| `MEDIA_ENGINE_TARGET` | `dns:///adengine:9100` | DNS 模式目标 |
| `MEDIA_DISCOVERY` | `dns` | `dns` / `etcd` / `static`（etcd key 为 `adplatform.rpc`） |
| `MEDIA_REDIS_ADDR` | `127.0.0.1:6379` | 媒体侧频控 Redis |
| `MEDIA_FREQ_LIMIT` / `MEDIA_FREQ_WINDOW_SEC` | `5` / `3600` | 体验频控阈值与窗口 |
| `MEDIA_BUDGET_MS` | `80` | 取广告与回传的 RPC 时延预算 |
| `MEDIA_FALLBACK_TITLE` / `MEDIA_ID` | `兜底广告` / `wallpaper` | 兜底素材标题 / 媒体标识 |

平台侧新增 `AD_KAFKA_BROKERS` / `AD_KAFKA_TOPIC` 覆盖（`adengine/ad.go`），容器里连 `kafka:9092`。

### 复用的代码

| 现有代码 | 新用途 |
|---|---|
| `adengine.DecideLogic` | `AdPlatform.GetAd` 直接调用，决策逻辑零改动 |
| `adgateway.reportEvent` 的 payload 格式 | `ReportEvent` 用同样格式写 Kafka，`adworker` 零改动 |
| `internal/ad/repository/redis/frequency.lua` | 复制为媒体侧 `media:freq` 频控（脚本本身不写死 key） |
| `internal/pkg/{limiter,observability,response}` | 媒体侧网关直接复用 |

---

## 4.7 系统四 · 游戏域（抽奖/开箱）

游戏行业的高并发与秒杀**同构但更强状态**：秒杀是弱状态（扣库存 + 发消息），游戏是强状态（玩家保底进度、奖品库存、概率公平性、可审计）。本系统把秒杀的「原子 + 削峰 + 幂等」骨架迁移到抽奖场景，并新增游戏特有的**概率判定、保底机制、随机可审计**。

### 服务与链路

| 服务 | 端口 | 形态 | 职责 |
|---|---|---|---|
| `gamegateway` | 8300 | 原生 `net/http` + zrpc 客户端 | 开箱入口：限流、80ms 预算、发奖事件 |
| `gameengine` | 9200 | go-zero zrpc Server | 抽奖决策：`Draw` / `GetPity`，调 Lua 原子脚本 |
| `gameworker` | — | 原生 Kafka Consumer + Worker Pool | 开箱结果幂等落库 + 统计聚合 |

契约：`api/proto/game.proto` 定义 `GameEngine.Draw` / `GetPity`，消息含 `DrawResult`（奖品 + 是否触发保底）、`DrawResp`（结果列表 + draw_id + pity_count + **seed**）。

### 核心：抽奖 Lua（`internal/game/repository/redis/draw.lua`）

一次开箱的全部正确性都在一个 Lua 脚本里原子完成——**概率判定 + 保底 + 扣库存不可拆分**：

```lua
local force_rare = (pity + 1) >= threshold   -- 保底：连续未出高稀有达到阈值
-- 构造候选池：过滤库存为 0；保底时只留 epic/legendary
local roll = next_rand() % total             -- 加权随机，种子来自外部
-- 扣库存 HINCRBY，出现负数则回补并流拍（防超发）
-- 出高稀有清零 pity，否则 pity+1
```

**为什么随机种子从外部传入？** Redis Lua 没有原生 random。若用全局 INCR 做随机源，结果不可预测也不可复现。这里由 Go 侧 `crypto/rand` 生成 seed 传入 Lua，Lua 用确定性 LCG 消费，seed 随结果一路透传落库到 `game_draws.seed`——**给定 seed + 库存快照可完整重放**，满足游戏抽奖的审计要求（运营/玩家争议时可自证清白）。

### 保底机制

`game:pity:{pool}:{user}` 记录连续未出 epic/legendary 的次数。达到阈值（默认 10）时，下一次开箱强制从高稀有奖品中选，并把计数清零。`GET /api/game/pity` 可查询当前进度（前端展示「还差 N 抽必出」）。

### 幂等键设计（一个真实踩坑）

**初版唯一键是 `(draw_id, prize_id)`，连开 10 次只落库 4 条**——因为一次连开可能开出多个相同奖品（如 6 个金币），被唯一键错误合并，记录丢失、统计少计。

修正为 **`(draw_id, prize_seq)`**：每条开箱结果带批次内序号（1..count），payload → worker → MySQL 全链路透传 `prize_seq`。重投相同 `(draw_id, prize_seq)` 的消息，`CreateDraw` 返回 `inserted=false`，不重复落库也不重复累加统计。

> 已知限制：`game_draws` 插入与 `game_stats` 累加不在同一事务。若插入成功后统计 UPSERT 失败，整条消息重投时 `inserted=false` 会导致统计少计一次。生产环境应把两步包进事务，或用 outbox 模式。学习项目保留此简化并在文档中标注。

### 游戏域配置（`GAME_` 前缀）

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `GAME_ADDR` | `:8300` | 网关端口 |
| `GAME_ENGINE_DISCOVERY` | `dns` | `dns` / `etcd` / `static` 三模式 |
| `GAME_ENGINE_TARGET` | `dns:///gameengine:9200` | DNS 目标 |
| `GAME_DRAW_TOPIC` | `game.draw` | 发奖事件 topic |
| `GAME_PITY_THRESHOLD` | `10` | 保底阈值（engine 侧奖池配置为准） |
| `GAME_CONSUMER_GROUP` | `game-worker` | worker 消费组 |

`REDIS_ADDR` / `KAFKA_BROKERS` / `MYSQL_DSN` / `RATE_LIMIT` / `WORKER_NUM` 复用通用环境变量（每个容器独立）。

### 数据表

- `game_draws`：`(draw_id, prize_seq)` 联合主键，含 `seed` 审计字段、`pity_triggered` 标记。
- `game_stats`：`(pool_id, prize_id)` 主键，`total` / `pity_count` 聚合统计。

建表脚本：`scripts/game_init.sql`（数据卷已存在时需手动执行，init 脚本不会重跑）。

### 学习点小结

| 主题 | 代码位置 |
|---|---|
| 加权随机 + 保底原子脚本 | `internal/game/repository/redis/draw.lua` |
| 可审计随机种子 | `internal/game/repository/redis/client.go:newSeed`、`drawlogic.go` 透传 |
| 奖品池配置化 | `game/pool.go`（`PrizeConfig` + `Pool`） |
| 连开幂等键 | `internal/game/repository/mysql/draw.go`、`cmd/gamegateway/main.go` 的 `PrizeSeq` |
| 三模式服务发现 | `cmd/gamegateway/main.go:newRPCClientConf` |

---

## 5. 代码结构

```
flash_scale/
├── api/proto/
│   ├── order.proto                # gRPC 契约（orderquery）
│   ├── ad.proto                   # 平台内部契约（adengine.Decide）
│   ├── adplatform.proto           # 媒体侧统一契约（GetAd / ReportEvent）
│   └── game.proto                 # 游戏域契约（GameEngine.Draw / GetPity）
├── order/  ad/  adplatform/  game/ # 生成的 pb / grpc 代码（game/pool.go 为手写奖品池）
├── cmd/
│   ├── gateway/main.go            # 秒杀 HTTP 入口 + zrpc 客户端 + 三模式服务发现
│   ├── seckill/main.go            # 秒杀 HTTP 服务装配
│   ├── order/main.go              # 秒杀订单 Kafka 消费者 + Worker Pool + 落库
│   ├── adgateway/main.go          # 平台对外 HTTP 入口：时延预算 + 降级兜底 + 事件上报
│   ├── adworker/main.go           # 广告事件 Kafka 消费者 + 幂等落库
│   ├── mediagateway/main.go       # 媒体侧 HTTP 入口：体验频控 + 契约 gRPC + 兜底 + 回传
│   ├── gamegateway/main.go        # 游戏开箱入口：限流 + 80ms 预算 + 发奖事件
│   └── gameworker/main.go         # 开箱结果 Kafka 消费者 + 幂等落库 + 统计
├── internal/
│   ├── config/config.go           # 秒杀系统环境变量配置（无前缀）
│   ├── handler/seckill.go         # 秒杀 HTTP 参数校验与错误码映射
│   ├── service/seckill.go         # 秒杀业务编排 + singleflight
│   ├── repository/{redis,mysql}/  # 秒杀库存 Repo + Lua / 幂等落库
│   ├── ad/config/config.go        # 广告系统配置（AD_ 前缀）
│   ├── ad/repository/redis/       # 广告候选召回 + frequency.lua / budget.lua
│   ├── ad/repository/mysql/       # 广告事件幂等落库 + 统计聚合
│   ├── media/config/config.go     # 媒体侧配置（MEDIA_ 前缀）
│   ├── media/repository/redis/    # 媒体侧体验频控（media:freq:*）
│   ├── game/config/config.go      # 游戏域配置（GAME_ 前缀）
│   ├── game/repository/redis/     # 抽奖 draw.lua + 可审计 seed + 库存
│   ├── game/repository/mysql/     # 开箱记录幂等落库 + 统计聚合
│   └── pkg/                       # 共用无状态工具：limiter / kafka / workerpool / metrics / response
├── orderquery/                    # goctl 生成的订单查询 zrpc 服务骨架
├── adengine/                      # goctl 生成的广告决策 zrpc 服务骨架
│   ├── ad.go                      # 启动入口 + 环境变量覆盖 + 双 service 注册
│   ├── etc/{ad.yaml,ad-etcd.yaml} # DNS 默认 / etcd 示例
│   └── internal/
│       ├── server/                # adengineserver.go + 手写 adplatformserver.go
│       ├── logic/                 # DecideLogic（决策核心）+ 适配层测试
│       └── svc/                   # ServiceContext（AdRepo + Kafka Producer）
├── gameengine/                    # goctl 生成的抽奖 zrpc 服务骨架
│   ├── game.go                    # 启动入口 + seed 奖池库存 + 环境变量覆盖
│   ├── etc/{game.yaml,game-etcd.yaml}
│   └── internal/{server,logic,svc,config}  # DrawLogic / GetPityLogic + newDrawID
├── deploy/
│   ├── docker-compose.yml         # 15 个服务的本地编排（11 业务 + 4 基础设施）
│   ├── docker/Dockerfile          # CI 多阶段构建（ghcr 用）
│   ├── docker/Dockerfile.runtime  # 本地交叉编译 + distroless
│   └── k8s/                       # 含 ad-* / media-* / game-service / game-configmap / game-deployment
├── scripts/{init.sql,ad_init.sql,game_init.sql} # 秒杀 / 广告 / 游戏建表
├── docs/
│   ├── architecture.svg           # 四系统架构图
│   ├── DESIGN.md                  # 本文档
│   ├── MEDIA_SIDE_DESIGN.md       # 媒体侧设计方案（只讨论设计）
│   └── MEDIA_SIDE_EXECUTION_PLAN.md # 阶段 1-3 文件级执行计划
├── Makefile                       # 11 个二进制 build / bin / test / race / ci / precommit
└── .github/workflows/ci.yml       # GitHub Actions
```

---

## 6. 数据模型

### orders 表

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | VARCHAR(36) PK | 订单 ID（UUID） |
| `activity_id` | VARCHAR(64) | 活动 ID |
| `user_id` | VARCHAR(64) | 用户 ID |
| `quantity` | INT | 数量 |
| `status` | TINYINT | 1=已创建 |
| `created_at` | DATETIME | 创建时间 |
| `uk_activity_user` | UNIQUE(activity_id, user_id) | 幂等约束：同一活动同一用户只能一单 |
| `idx_created_at` | INDEX(created_at) | 按时间范围查询 |

### game_draws / game_stats 表（游戏域）

| 字段 | 类型 | 说明 |
|---|---|---|
| `game_draws.draw_id` | VARCHAR(64) PK 之一 | 开箱批次 ID |
| `game_draws.prize_seq` | INT PK 之一 | 批次内序号（1..count），与 draw_id 构成幂等键 |
| `game_draws.prize_id` / `rarity` | VARCHAR | 中奖奖品与稀有度 |
| `game_draws.pity_triggered` | TINYINT | 是否触发保底 |
| `game_draws.seed` | BIGINT | 随机种子，可重放审计 |
| `game_stats` | PK(pool_id, prize_id) | `total` / `pity_count` 聚合统计 |

> 幂等键必须是 `(draw_id, prize_seq)` 而非 `(draw_id, prize_id)`——连开可能开出重复奖品，后者会错误合并（详见 4.7 节踩坑记录）。

### Redis key

| Key | 类型 | 说明 |
|---|---|---|
| `seckill:stock:{activityID}` | String | 剩余库存，`DECRBY` 扣减 |
| `seckill:users:{activityID}` | Set | 已购用户 ID，防重复抢购 |
| `ad:candidates:{slot}` | List | 广告候选 ID 列表 |
| `ad:meta:{adID}` | Hash | 广告元数据（title/bid/ctr） |
| `ad:freq:{uid}:{slot}` | String | 频控计数，带 TTL 滑动窗口 |
| `ad:budget:{adID}` | String | 广告剩余预算（分） |
| `media:freq:{uid}:{slot}` | String | 媒体侧体验频控 |
| `game:pity:{pool}:{user}` | String | 游戏保底计数（连续未出高稀有次数） |
| `game:stock:{pool}` | Hash | 游戏奖池库存，field=prize_id |

四套系统的 key 前缀分别为 `seckill:`、`ad:`、`media:` 与 `game:`，物理隔离、互不覆盖。媒体侧只写 `media:freq:*`，游戏域只写 `game:*`，不直接访问其它系统 key。

游戏域的 `game:stock:{pool}` 由 gameengine 启动时用 `HSETNX` 幂等 seed（不覆盖运营调整），开箱时 Lua 用 `HINCRBY` 原子扣减，出现负数说明并发异常则回补并流拍。

---

## 7. 配置

### 环境变量（原生服务，`internal/config/config.go`）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `ADDR` | `:8080` | seckill 监听地址 |
| `REDIS_ADDR` | `127.0.0.1:6379` | Redis 地址 |
| `MYSQL_DSN` | `root:root@tcp(127.0.0.1:3306)/flash_sale...` | MySQL 连接串 |
| `KAFKA_BROKERS` | `127.0.0.1:9092` | Kafka broker 列表 |
| `KAFKA_TOPIC` | `seckill.orders` | 订单主题 |
| `RATE_LIMIT` / `BURST` | 1000 / 2000 | 令牌桶速率与容量 |
| `WORKER_NUM` / `WORKER_QUEUE_SIZE` | 16 / 160 | Worker 数与队列容量 |
| `SECKILL_TARGET` | `http://127.0.0.1:8080` | gateway 反代目标 |
| `ORDER_QUERY_DISCOVERY` | `dns` | `dns` / `etcd` / `static` |
| `ORDER_QUERY_TARGET` | `dns:///orderquery:9000` | DNS 模式目标 |
| `ETCD_HOSTS` | `127.0.0.1:2379` | etcd 地址列表 |
| `OTLP_ENDPOINT` | 空 | 链路追踪上报端点，为空则不启用 |

go-zero 服务用 YAML（`orderquery/etc/order.yaml`），容器内通过 `MYSQL_DSN` 环境变量覆盖（见 `orderquery/order.go:29`），使同一份 YAML 同时适配本地与容器。

---

## 8. 部署

### Docker Compose

`deploy/docker-compose.yml` 定义 15 个服务（11 个业务服务 + redis/mysql/kafka/etcd 基础设施）。MySQL 对外固定 **3306**（被占用时停止占用进程/容器，只 stop 不删除）。镜像使用本地交叉编译产物 + distroless runtime（`deploy/docker/Dockerfile.runtime`）。

启动：`docker compose -f deploy/docker-compose.yml up -d --build`

增量启动各系统（不动其它容器）：
- 广告：`docker compose -f deploy/docker-compose.yml up -d --build adengine adgateway adworker`
- 媒体侧：`... up -d --build adengine mediagateway`（adengine 需重启以注入 Kafka 配置）
- 游戏域：`... up -d --build gameengine gamegateway gameworker`

> 注意：MySQL 数据卷已存在时，新加的 `ad_init.sql` / `game_init.sql` 不会自动执行（init 脚本仅在空卷首次启动时运行）。对已有环境需手动补建：
> ```
> docker compose -f deploy/docker-compose.yml exec -T mysql mysql -uroot -proot flash_sale < scripts/ad_init.sql
> docker compose -f deploy/docker-compose.yml exec -T mysql mysql -uroot -proot flash_sale < scripts/game_init.sql
> ```
> 若表结构变更（如游戏域幂等键从 `(draw_id, prize_id)` 改为 `(draw_id, prize_seq)`），需先 `DROP TABLE` 再重建。

### Kubernetes

`deploy/k8s/` 包含：

- `namespace.yaml` / `secret.yaml` / `configmap.yaml`（秒杀系统）
- `seckill-deployment.yaml` / `order-deployment.yaml` / `orderquery-deployment.yaml`
- `service.yaml`：`orderquery-svc` 为 **Headless Service**（`clusterIP: None`），提供稳定 DNS 记录供 zrpc 解析全部 Pod IP
- `orderquery-configmap.yaml`：orderquery 的 YAML 配置
- `ad-service.yaml` / `ad-configmap.yaml` / `ad-deployment.yaml`：**广告平台侧独立清单**，`adengine-svc` 同为 Headless Service，adgateway 用 `AD_ENGINE_TARGET=dns:///adengine-svc...:9100` 发现
- `media-service.yaml` / `media-configmap.yaml` / `media-deployment.yaml`：**媒体侧独立清单**（ClusterIP + Deployment + HPA），`MEDIA_ENGINE_TARGET=dns:///adengine-svc...:9100`
- `game-service.yaml` / `game-configmap.yaml` / `game-deployment.yaml`：**游戏域独立清单**，`gameengine-svc` 为 Headless Service，gamegateway 用 `GAME_ENGINE_TARGET=dns:///gameengine-svc...:9200` 发现；含 gameengine(3 副本) / gamegateway(2+HPA) / gameworker(2)
- `hpa.yaml`：按 CPU 自动扩缩容
- `ingress.yaml`：外部入口

服务发现主线：K8s 内用 Headless Service DNS；etcd 仅作本地学习对照；static 用于 CI。

### CI / 工程化

- `.github/workflows/ci.yml`：setup-go(1.27.4) → `go vet` → `go test -race` → Buildx 构建并推送 GHCR。
- `Makefile`：`make build` / `make bin`（交叉编译**十一个**二进制到 `.bin/`）/ `make test` / `make race` / `make precommit` / `make install-hooks`，另有 `make run-adgateway/run-adengine/run-adworker/run-mediagateway/run-gameengine/run-gamegateway/run-gameworker` 单独启动服务。
- `.githooks/pre-commit`：提交前执行 `fmt-check` 与测试。

---

## 9. 可观测性

- **健康检查**：各服务 `/healthz`；Compose 为 redis/mysql/etcd 配置 healthcheck。
- **指标**：seckill / adgateway / mediagateway / gamegateway 都暴露 `/metrics`（`internal/pkg/observability/metrics.go`，工具包共用）。
- **日志**：原生服务用 zap 结构化日志；go-zero 服务用 `logx.WithContext(ctx)` 保留链路上下文。
- **链路追踪**：设置 `OTLP_ENDPOINT` 后 gateway / orderquery / adgateway / adengine / mediagateway / gameengine / gamegateway 均启动 go-zero trace agent，采样率 1.0。
- **广告决策可观测**：`/api/ad` 与 `/api/media/ad` 响应都含 `trace_id`、`budget_ms`、`fallback`、`reason`（timeout / decision_error / no_candidate / freq_limit），便于观察降级。
- **游戏抽奖可观测**：`/api/game/draw` 响应含 `draw_id`（幂等键）、`pity_count`（保底进度）、`seed`（审计种子）；`GET /api/game/pity` 可查当前保底进度。`game_draws.seed` 落库后可用同一 seed + 库存快照重放验证概率。

---

## 10. 已知限制与演进方向

| 限制 | 说明 | 演进方向 |
|---|---|---|
| 库存扣减与消息发送非原子 | 扣减成功但 Kafka 发送失败会留下「扣了库存无订单」 | 事务消息 / Outbox 模式 / 定时对账补偿 |
| 单机限流 | 令牌桶在每个进程内存，多副本时总量放大 | Redis 分布式限流或独立限流网关 |
| 热点库存 key | 单活动所有请求打同一个 Redis key | 库存分片 + 本地缓存 + 合并扣减 |
| 消费重投窗口 | 落库成功但未 `MarkMessage` 时崩溃会重投 | 依赖唯一键幂等，可接受；优化可缩小窗口 |
| etcd 仅学习 | 生产环境 K8s 用 DNS 即可 | 无需改动主线代码 |
| 无真实压测数据 | 未做 benchmark 与容量规划 | 加 `k6`/`wrk` 压测脚本与监控面板 |
| 广告频控是固定窗口 | `INCR + EXPIRE` 在窗口边界可能有临界突发 | 改用滑动窗口或 Redis ZSET 精确频控 |
| 广告预算扣减在扣减前 | 频控通过即扣预算，后续失败不退 | 预占 + 确认两段式，或对账回补 |
| 广告召回无多样性控制 | 纯按 eCPM 排序，同类广告可能霸榜 | 加去重 / 多样性打散 / 频控按广告主维度 |
| 媒体侧事件回传是同步 RPC | 回传耦合 adengine 可用性，超时即 500 | 演进为「本地 `media.events` Kafka + 批量 RPC 回传」，失败重试 + 幂等 |
| 单平台时比价能力空转 | 只有一个 `self` 平台，聚合层暂未真正比价 | 加第二家平台 Adapter 后启用 `errgroup` 并行竞价 |
| `image_url` 暂为空 | 现有 `ad.Ad` 无素材图字段，媒体侧用兜底 URL | 给 `Candidate`/`ad.Ad` 补字段并透传 |
| 游戏开箱与统计非事务 | `game_draws` 插入成功后 `game_stats` UPSERT 失败，重投时 `inserted=false` 导致统计少计一次 | 两步包进事务，或 outbox 模式 |
| 游戏奖品池硬编码 | 奖品配置在 `game/pool.go` 内存 map，改配置需重新编译 | 移到配置中心 / DB，支持热更新与运营后台 |
| 游戏随机用 LCG | 线性同余生成器可重放审计，但不是密码学安全随机 | 若涉及真实资产，换 crypto 级可验证随机（VRF / 链上随机数） |
| 游戏无每日限次/防刷 | 目前只有 IP 限流，未做玩家维度每日抽取上限 | 加 `game:daily:{pool}:{user}` 计数 Lua，与抽奖同脚本原子判定 |

---

## 11. 学习路径

建议按以下顺序读代码（对应「核心原理原生手写」的设计意图）：

1. `internal/repository/redis/seckill.lua` — 4 行，理解原子性与防超卖。
2. `internal/service/seckill.go` — 业务编排、错误码、`singleflight`。
3. `internal/handler/seckill.go` + `cmd/seckill/main.go` — HTTP 层与中间件顺序。
4. `internal/pkg/workerpool/pool.go` — `Submit` 的 ctx 竞态修复、`Close` 的优雅退出。
5. `cmd/order/main.go` + `internal/repository/mysql/order.go` — 消费、重投、幂等。
6. `cmd/gateway/main.go:114` — 三种服务发现模式如何共用同一个 zrpc 客户端。
7. `orderquery/` 整个目录 — goctl 的 `server → logic → svc` 分层，对照手写的 `handler → service → repository`。

**广告系统（低延迟与降级方向，建议在秒杀系统之后读）：**

8. `cmd/adgateway/main.go:decide` — 时延预算 `context.WithTimeout` 如何贯穿 gRPC 调用，以及超时/错误/空结果如何统一降级到兜底广告。
9. `internal/ad/repository/redis/{frequency.lua,budget.lua}` — 两个原子 Lua：频控窗口与预算扣减。
10. `adengine/internal/logic/decidelogic.go` — 召回 → eCPM 粗排 → 频控 → 预算的流水线，以及每步的 `ctx.Err()` 中断检查。
11. `cmd/adworker/main.go` + `internal/ad/repository/mysql/event.go` — 与秒杀订单链路对照：同为 Kafka + Worker Pool + 幂等，但多了 UPSERT 聚合统计。
12. 对照阅读：`cmd/gateway` vs `cmd/adgateway`（同构的三模式服务发现）、`orderquery` vs `adengine`（同构的 goctl 骨架）。

**媒体侧（跨服务边界与统一契约方向）：**

13. `api/proto/adplatform.proto` — 平台方定义的统一契约，`GetAd`/`ReportEvent` 是媒体侧看到的全部能力。
14. `adengine/internal/server/adplatformserver.go` — 手写适配层：`GetAd` 如何复用 `DecideLogic` 而不复制逻辑，`ReportEvent` 如何写 Kafka。
15. `cmd/mediagateway/main.go:decide` — 媒体侧体验频控与 80ms 预算如何短路 RPC，`writeFallback` 如何统一降级。
16. `internal/media/repository/redis/frequency.lua` — 与广告侧 Lua 对照：同一段脚本，不同 key 前缀体现职责分离。
17. 对照阅读：`adgateway` 直连 vs `mediagateway` 走契约，理解「加一层接口」的价值。

**游戏域（概率、保底与可审计方向）：**

18. `internal/game/repository/redis/draw.lua` — 加权随机 + 保底 + 扣库存的原子脚本，对照 `seckill.lua` 看「弱状态」与「强状态」的差异。
19. `internal/game/repository/redis/client.go:newSeed` + `gameengine/internal/logic/drawlogic.go` — `crypto/rand` 种子如何一路透传到响应与 Kafka，理解「可审计随机」。
20. `game/pool.go` + `cmd/gamegateway/main.go:draw` — 奖品池配置化、80ms 预算、逐个结果发奖事件（带 `PrizeSeq`）。
21. `internal/game/repository/mysql/draw.go` + `cmd/gameworker/main.go` — 连开幂等键 `(draw_id, prize_seq)` 的设计，以及 `inserted` 返回值如何避免重复计数。
22. 对照阅读：秒杀 `seckill.lua` vs 游戏 `draw.lua`——同样是 Redis 原子脚本，一个防超卖，一个保概率公平与可审计。

---

## 12. 常用命令

```bash
# 本地验证
make test
make race
make precommit

# 全量构建（交叉编译八个二进制到 .bin/）
make bin

# 启动整套环境
docker compose -f deploy/docker-compose.yml up -d --build

# 抢购
curl -X POST http://127.0.0.1:8000/api/seckill \
  -H 'Content-Type: application/json' \
  -d '{"activity_id":"a1","user_id":"u1","quantity":1}'

# 查询订单（走 zrpc + 服务发现）
curl "http://127.0.0.1:8000/api/order?order_id=<上一步返回的 order_id>"

# 库存
curl "http://127.0.0.1:8000/api/stock?activity_id=a1"

# 切到 etcd 服务发现对照（需在 compose 中调整环境变量）
# ORDER_QUERY_DISCOVERY=etcd  ETCD_HOSTS=etcd:2379

# ===== 广告系统（独立端口 8100）=====
# 广告决策：召回 → eCPM 粗排 → 频控 → 预算扣减（budget_ms 显示时延预算）
curl "http://127.0.0.1:8100/api/ad?slot=feed&uid=u1"
# 同一用户多次请求会触发频控（AD_FREQ_LIMIT=3），超限返回空 ads 由 gateway 兜底

# 上报点击事件（走 Kafka → adworker → MySQL）
curl -X POST "http://127.0.0.1:8100/api/ad/event" \
  -H 'Content-Type: application/json' \
  -d '{"ad_id":"ad-1001","slot_id":"feed","user_id":"u1","event_type":"click"}'

# 验证广告事件落库与统计聚合
docker compose -f deploy/docker-compose.yml exec -T mysql \
  mysql -uroot -proot flash_sale -e "SELECT * FROM ad_events; SELECT * FROM ad_stats;"

# 验证降级：停掉 adengine 后请求 /api/ad，应返回 fallback=true
# docker compose -f deploy/docker-compose.yml stop adengine

# ===== 媒体侧（独立端口 8200，通过 AdPlatform gRPC 调平台）=====
# 取广告：体验频控 → RPC → creatives（platform="self"）或兜底（fallback=true）
curl "http://127.0.0.1:8200/api/media/ad?slot=feed&uid=m1"

# 触发媒体侧频控（MEDIA_FREQ_LIMIT=5，超过后 reason="freq_limit"）
docker compose -f deploy/docker-compose.yml exec -T redis redis-cli SET media:freq:m1:feed 5
curl "http://127.0.0.1:8200/api/media/ad?slot=feed&uid=m1"

# 事件回传：mediagateway → ReportEvent RPC → Kafka → adworker → MySQL
curl -X POST "http://127.0.0.1:8200/api/media/event" \
  -H 'Content-Type: application/json' \
  -d '{"ad_id":"ad-1001","slot_id":"feed","user_id":"m1","event_type":"click"}'
# 返回的 event_id 是幂等键；App 重试必须复用同一个 ID

# 停掉 adengine 验证媒体侧降级（reason="decision_error"，HTTP 200 + 兜底）
# docker compose -f deploy/docker-compose.yml stop adengine

# ===== 游戏域（独立端口 8300）=====
# 查保底进度
curl "http://127.0.0.1:8300/api/game/pity?pool_id=newbie-carnival&user_id=g1"

# 开箱 1 次 / 连开 10 次（Lua 加权随机 + 保底，响应含 draw_id / pity_count / seed）
curl -X POST "http://127.0.0.1:8300/api/game/draw" \
  -H 'Content-Type: application/json' \
  -d '{"pool_id":"newbie-carnival","user_id":"g1","count":1}'
curl -X POST "http://127.0.0.1:8300/api/game/draw" \
  -H 'Content-Type: application/json' \
  -d '{"pool_id":"newbie-carnival","user_id":"g-batch","count":10}'

# 验证保底：把 pity 顶到 9，下次必出 epic/legendary 且 pity_triggered=true
docker compose -f deploy/docker-compose.yml exec -T redis redis-cli SET game:pity:newbie-carnival:g-pity 9
curl -X POST "http://127.0.0.1:8300/api/game/draw" \
  -H 'Content-Type: application/json' \
  -d '{"pool_id":"newbie-carnival","user_id":"g-pity","count":1}'

# 验证落库与统计（连开 10 次应落 10 条，统计 total 之和=10）
docker compose -f deploy/docker-compose.yml exec -T mysql \
  mysql -uroot -proot flash_sale -e "SELECT COUNT(*) FROM game_draws WHERE user_id='g-batch'; SELECT SUM(total) FROM game_stats;"
```

### 游戏域验证结果（实际跑通）

| 场景 | 结果 |
|---|---|
| `POST /api/game/draw` count=1 | 返回奖品 + `draw_id` + `pity_count` + `seed`，pity 正确累加 |
| 连开 count=10 | 10 条结果，落库 **10 条**（修复了初版唯一键 bug），统计 total=10 |
| 保底触发（pity=9） | 强制出 epic，`pity_triggered:true`，pity 清零 |
| 幂等重投相同 `(draw_id, prize_seq)` | 落库条数不变（10→10），统计不重复 |
| 随机可审计 | seed 从 crypto/rand → Lua → 响应 → Kafka → MySQL 全链路透传 |

### 媒体侧验证结果（实际跑通）

| 场景 | 结果 |
|---|---|
| `GET /api/media/ad` | 返回 `ad-1001`，`platform:"self"`，`fallback:false` |
| 媒体侧频控超限 | `fallback:true`，`reason:"freq_limit"`，RPC 被短路 |
| 停 adengine | `fallback:true`，`reason:"decision_error"`，HTTP 200 |
| `POST /api/media/event` | `ad_events` 新增记录，`ad_stats.clicks` +1 |
| 同一 `event_id` 重复回传 | `ad_events` 只有 1 条（1062 幂等） |
| key 隔离 | Redis 同时存在 `media:freq:*` 与 `ad:freq:*`，各自独立计数 |
| 回归 `POST /api/ad/event` | 平台侧原链路不受影响 |
