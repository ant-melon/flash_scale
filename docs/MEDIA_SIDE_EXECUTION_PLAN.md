# 媒体侧接入 — 阶段 1–3 可执行计划

> 状态：**执行计划（设计稿）**。本文只描述"未来落地时照着做"的步骤，当前不修改任何代码。
> 配套设计：[MEDIA_SIDE_DESIGN.md](./MEDIA_SIDE_DESIGN.md)（架构、契约、决策表）。
> 范围：阶段 1（契约与平台侧实现）→ 阶段 2（mediagateway 取广告）→ 阶段 3（事件回传同步版）。
> 环境：Go 1.27.4 / goctl 1.11.0 / module `flash-sale`。生成命令均在项目根目录执行。

---

## 0. 公共约定（三阶段都遵守）

1. **命名**：媒体侧前缀 `media:`（Redis）、`MEDIA_`（环境变量）、`media.events`（演进 topic）；平台侧前缀 `ad:` / `AD_` / `ad.events` 保持不变。
2. **端口**：`mediagateway` 用 8200，不碰 8000/8100/8080/9000/9100。
3. **契约包**：新生成的 pb 放 `adplatform/`（独立包），不改现有 `ad/` 和 `api/proto/ad.proto`。
4. **每阶段结束必须过**：`gofmt -l .`（空）、`go vet ./...`、`go test ./...`、`make race`。
5. **每阶段一个可回滚点**：用 git 提交（或打 tag）后再进下一阶段。

---

## 阶段 1：定义 AdPlatform 契约 + 平台侧实现

**目标**：生成契约代码；`adengine` 同时暴露 `GetAd` 与 `ReportEvent`，内部复用现有决策逻辑，事件写入 Kafka。

### 任务 1.1 — 编写契约 proto

新建 `api/proto/adplatform.proto`（完整内容见 DESIGN.md 第 3.2 节），关键点：

- `service AdPlatform { rpc GetAd; rpc ReportEvent; }`
- `option go_package = "./adplatform";`
- `GetAdResp.Creative` 必须含 `ecpm`（媒体侧比价依据）与 `platform`（来源标识）。

### 任务 1.2 — 生成 pb 代码

```bash
goctl rpc protoc api/proto/adplatform.proto --go_out=. --go-grpc_out=. --module=flash-sale
```

预期产物：`adplatform/adplatform.pb.go`、`adplatform/adplatform_grpc.pb.go`。

- 若 goctl 强制要求 `--zrpc_out`，则生成到临时目录 `tmpgen/`（`--zrpc_out=tmpgen`），只把 `adplatform/*.pb.go` 拷回项目根，删掉 `tmpgen/`。**不要**让 goctl 覆盖现有 `adengine/` 骨架。
- 验证：`go build ./adplatform/...`。

### 任务 1.3 — 扩展平台侧配置（ReportEvent 需要 Kafka）

修改 `adengine/internal/config/config.go`：

```go
type Config struct {
    zrpc.RpcServerConf
    RedisAddr     string `json:"RedisAddr"`
    RedisPassword string `json:"RedisPassword,optional"`
    FreqWindowSec int    `json:"FreqWindowSec"`
    FreqLimit     int    `json:"FreqLimit"`
    // 新增
    KafkaBrokers []string `json:"KafkaBrokers"`
    KafkaTopic   string   `json:"KafkaTopic"`
}
```

修改 `adengine/etc/ad.yaml`，追加：

```yaml
KafkaBrokers:
  - 127.0.0.1:9092
KafkaTopic: "ad.events"
```

修改 `adengine/ad.go` 的环境变量覆盖：仿照现有 `AD_REDIS_ADDR` 的写法，增加 `AD_KAFKA_BROKERS`（逗号分隔）与 `AD_KAFKA_TOPIC` 覆盖，保证容器里能连 `kafka:9092`。

### 任务 1.4 — 在 ServiceContext 注入 Kafka producer

修改 `adengine/internal/svc/servicecontext.go`：

- 增加字段 `Producer sarama.SyncProducer`（用 `github.com/IBM/sarama`，配置同现有 `internal/pkg/kafka/producer.go`：`RequiredAcks=WaitForAll`、`Return.Successes=true`、`HashPartitioner`）。
- `NewServiceContext` 里创建 producer，失败时 `panic`；`Repo.Seed` 照旧。
- 暴露 `Close()` 供 `adengine/ad.go` 在退出时关闭（现有 `defer s.Stop()` 附近加）。

### 任务 1.5 — 实现 AdPlatformServer（核心）

新建 `adengine/internal/server/adplatformserver.go`（手写，非 goctl 生成）：

```go
type AdPlatformServer struct {
    svcCtx *svc.ServiceContext
    adplatform.UnimplementedAdPlatformServer
}

func (s *AdPlatformServer) GetAd(ctx context.Context, in *adplatform.GetAdReq) (*adplatform.GetAdResp, error) {
    // 1. 参数校验：slot_id / user_id 非空
    // 2. 调 logic.NewDecideLogic(ctx, svcCtx).Decide(&ad.DecideReq{...})
    // 3. 把 DecideResp.Ads 映射为 []*adplatform.Creative：
    //    AdId/Title/LandingUrl/Ecpm 直接拷；ImageUrl 暂置空（见风险）
    // 4. Platform = "self"；TraceId 透传
    // 5. gRPC 错误码沿用 Decide（InvalidArgument / DeadlineExceeded / Internal）
}

func (s *AdPlatformServer) ReportEvent(ctx context.Context, in *adplatform.ReportEventReq) (*adplatform.ReportEventResp, error) {
    // 1. event_id 为空则用 uuid.NewString() 生成（幂等键）
    // 2. 构造 JSON payload（字段同现有 adgateway.reportEvent）
    // 3. svcCtx.Producer.SendMessage(&sarama.ProducerMessage{
    //       Topic: svcCtx.Config.KafkaTopic,
    //       Key:   sarama.StringEncoder(eventID),
    //       Value: sarama.StringEncoder(payload),
    //    })
    // 4. 成功返回 {Accepted:true}，失败返回 codes.Internal
}
```

**复用点**：`GetAd` 的执行体直接调现有 `DecideLogic`，不复制决策逻辑；`ReportEvent` 的 payload 格式与 `cmd/adgateway/main.go:179-180` 完全一致，保证 `adworker` 无需改动即可消费。

### 任务 1.6 — 注册新 service 到 gRPC Server

修改 `adengine/ad.go` 的 `zrpc.MustNewServer` 回调，在现有注册后追加：

```go
adplatform.RegisterAdPlatformServer(grpcServer, server.NewAdPlatformServer(ctx))
```

两个 service 共用同一个 `grpc.Server` 与 `ServiceContext`，端口不变（9100）。

### 任务 1.7 — 单测

新建 `adengine/internal/server/adplatformserver_test.go`：

- `TestGetAd_MapsDecideResp`：mock `DecideLogic` 返回固定 ads，断言 Creative 字段映射与 `platform="self"`。
- `TestReportEvent_UsesGivenEventID`：断言 Kafka key 等于传入的 `event_id`（幂等键不被覆盖）。

### 阶段 1 验收清单

- [ ] `go build ./...` 通过；`adplatform/` 下只有 pb 文件，无 goctl 骨架残留。
- [ ] 启动 adengine，用 `grpcurl -plaintext 127.0.0.1:9100 list` 能看到 `adplatform.AdPlatform` 与 `ad.AdEngine` 两个 service。
- [ ] `grpcurl ... adplatform.AdPlatform/GetAd` 返回 ads，字段与现有 `Decide` 一致。
- [ ] `grpcurl ... adplatform.AdPlatform/ReportEvent` 后，`ad.events` topic 收到消息（可用 `kafka-console-consumer` 验证）。
- [ ] `gofmt -l .` 为空、`go vet ./...`、`go test ./...`、`make race` 全过。

**风险点**：`image_url` 在现有 `ad.Ad` 里不存在——若媒体侧需要展示素材图，需在 `DecideLogic` 的 `Candidate` 与 `ad.Ad` 里补字段（小规模改动），否则阶段 1 先留空、阶段 2 用兜底 URL 占位。

---

## 阶段 2：新增 mediagateway，实现取广告主链路

**目标**：媒体侧 HTTP 入口上线，通过 gRPC 调 `adengine.GetAd`，带频控、超时预算与兜底降级。

### 任务 2.1 — 媒体侧配置

新建 `internal/media/config/config.go`，仿照 `internal/ad/config/config.go`：

| 字段 | 环境变量 | 缺省值 |
|---|---|---|
| `GatewayAddr` | `MEDIA_GATEWAY_ADDR` | `:8200` |
| `EngineTarget` | `MEDIA_ENGINE_TARGET` | `dns:///adengine:9100` |
| `RedisAddr` | `MEDIA_REDIS_ADDR` | `127.0.0.1:6379` |
| `FreqWindowSec` | `MEDIA_FREQ_WINDOW_SEC` | `3600` |
| `FreqLimit` | `MEDIA_FREQ_LIMIT` | `5` |
| `BudgetMs` | `MEDIA_BUDGET_MS` | `80` |
| `FallbackTitle` | `MEDIA_FALLBACK_TITLE` | `兜底广告` |
| `DiscoveryMode` | `MEDIA_DISCOVERY` | `dns`（dns/etcd/static 三模式） |
| `ShutdownTimeout` | `MEDIA_SHUTDOWN_TIMEOUT_SEC` | `10` |

### 任务 2.2 — 媒体侧体验频控

新建 `internal/media/repository/redis/frequency.lua`：复制 `internal/ad/repository/redis/frequency.lua`，key 改为 `media:freq:{uid}:{slot}` 语义（脚本本身不写死 key，由调用方传）。

新建 `internal/media/repository/redis/client.go`：用 `//go:embed` 加载脚本，提供 `AllowFrequency(ctx, uid, slot, windowSec, limit) (bool, error)`。与广告侧 Repo 结构相同，但 `media:` 前缀由方法内部拼。

### 任务 2.3 — 媒体侧 gRPC 客户端（服务发现三模式）

在 `cmd/mediagateway/main.go` 内实现 `newAdPlatformClientConf()`，复制 `cmd/adgateway/main.go:195-207` 的 `newRPCClientConf()`：

```go
// dns 默认: conf.Target = env("MEDIA_ENGINE_TARGET", "dns:///adengine:9100")
// etcd:     conf.Etcd = discov.EtcdConf{Hosts: etcdHosts(), Key: "adplatform.rpc"}
// static:   conf.Endpoints = []string{env("MEDIA_ENGINE_ENDPOINT", "127.0.0.1:9100")}
client := zrpc.MustNewClient(conf)
platformClient := adplatform.NewAdPlatformClient(client.Conn())
```

### 任务 2.4 — 取广告 Handler（核心）

新建 `cmd/mediagateway/main.go`，主体结构与 `cmd/adgateway/main.go` 同构：

1. `main()`：加载配置 → 建 Redis Repo → 建 zrpc client → 组装 `mediaGateway` → `http.NewServeMux` 注册 `GET /api/media/ad`、`GET /healthz`、`GET /metrics` → `http.Server` 四超时 → `select` 等信号 → `Shutdown`。
2. `decide(w, r)`：

```go
slot := r.URL.Query().Get("slot"); uid := r.URL.Query().Get("uid")
// 校验非空
// 体验频控：repo.AllowFrequency(ctx, uid, slot, ...) 不通过 → 直接兜底（reason="freq_limit"）
ctx, cancel := context.WithTimeout(r.Context(), budget) // 80ms
resp, err := g.client.GetAd(ctx, &adplatform.GetAdReq{
    Slot: &adplatform.Slot{SlotId: slot, UserId: uid, Count: 1},
    MediaId: "wallpaper", TimeoutMs: int32(budget.Milliseconds()),
})
// 成功且 len(resp.Creatives)>0 → 返回 {ads, trace_id, platform, fallback:false}
// 失败/超时/空 → 返回兜底广告 {fallback:true, reason: timeout|decision_error|no_candidate|freq_limit}
```

3. 兜底广告定义为包级变量 `var fallbackCreative = adplatform.Creative{AdId:"fallback", Title:"兜底广告", LandingUrl:"..."}`（与 `adgateway` 的 `fallbackAd` 同思路）。

**关键**：`context.WithTimeout` 从入口贯穿到 RPC，`deadline` 会随 gRPC metadata 传到 `adengine`，`DecideLogic` 里已有的 `ctx.Err()` 检查会自动生效——超时链路是现成的。

### 任务 2.5 — 单测

新建 `cmd/mediagateway/main_test.go`：

- `TestDecide_FallbackOnTimeout`：mock `AdPlatformClient.GetAd` 返回 `DeadlineExceeded`，断言 HTTP 200 + `fallback:true` + `reason="timeout"`。
- `TestDecide_FallbackOnFreqLimit`：mock Repo 频控返回 false，断言返回兜底且 `reason="freq_limit"`。

### 任务 2.6 — 部署配置（设计层面，实施时执行）

- `deploy/docker-compose.yml`：新增 `mediagateway` 服务（端口 8200:8200，环境变量 `MEDIA_*`，依赖 `adengine`）。
- `Makefile`：`bin` 目标加 `.bin/mediagateway` 交叉编译；新增 `run-mediagateway`。
- `deploy/docker/Dockerfile` 与 `Dockerfile.runtime`：加 `mediagateway` 二进制复制。
- K8s：`deploy/k8s/media-service.yaml`（ClusterIP）、`media-deployment.yaml`（探针 + HPA）。

### 阶段 2 验收清单

- [ ] `curl "127.0.0.1:8200/api/media/ad?slot=feed&uid=u1"` 返回真实 ads（`platform:"self"`）。
- [ ] 停止 `adengine` 后同样请求返回 `fallback:true`、`reason:"decision_error"`，HTTP 200。
- [ ] 同一 `uid` 连续请求超过 `MEDIA_FREQ_LIMIT` 次后返回 `reason:"freq_limit"`。
- [ ] Redis 里出现 `media:freq:*` key，且没有新的 `ad:freq:*`（频控职责分离）。
- [ ] `MEDIA_DISCOVERY=static` 时直连 `127.0.0.1:9100` 可用。
- [ ] `gofmt/vet/test/race` 全过。

**风险点**：`mediagateway` 与 `adengine` 的超时预算要协调——建议 `MEDIA_BUDGET_MS=80` 大于 `adengine` 的 RPC timeout（现有 500ms 太宽，建议阶段 2 把 `adengine` 侧超时调到 50ms，否则 80ms 预算形同虚设）。

---

## 阶段 3：事件回传（同步 RPC 版）

**目标**：App 曝光/点击经 `mediagateway` 回传平台，`adengine.ReportEvent` 写 Kafka，`adworker` 落库；端到端验证幂等。

### 任务 3.1 — 媒体侧事件上报 Handler

在 `cmd/mediagateway/main.go` 增加 `POST /api/media/event`：

1. 解析 JSON（`ad_id`/`slot_id`/`user_id`/`event_type`/`created_at`），校验 `event_type ∈ {impression, click}`。
2. 服务端生成 `event_id := uuid.NewString()`（幂等键，与 `adgateway.reportEvent` 一致）。
3. 调 `g.client.ReportEvent(ctx, &adplatform.ReportEventReq{...})`。
4. RPC 成功 → 返回 `{event_id, status:"queued"}`；失败 → 500（App 可重试，服务端幂等兜底）。

### 任务 3.2 — 端到端事件链路验证

`adengine.ReportEvent`（阶段 1 已实现）写 Kafka `ad.events` → `adworker` 消费 → `SaveEvent` 1062 幂等 → `ad_stats` UPSERT。此段**完全复用现有代码，无需改动**。

### 任务 3.3 — 幂等与失败测试

新建 `cmd/mediagateway/main_test.go` 补充：

- `TestReportEvent_GeneratesEventID`：断言传给 RPC 的 `event_id` 非空且格式合法。
- `TestReportEvent_RPCFailureReturns500`：mock `ReportEvent` 返回错误，断言 HTTP 500。

集成验证（手工）：

```bash
curl -X POST "127.0.0.1:8200/api/media/event" -H 'Content-Type: application/json' \
  -d '{"ad_id":"ad-1001","slot_id":"feed","user_id":"u1","event_type":"click"}'
# 查库确认
docker compose -f deploy/docker-compose.yml exec -T mysql mysql -uroot -proot flash_sale \
  -e "SELECT event_id, ad_id, event_type FROM ad_events ORDER BY created_at DESC LIMIT 3;"
```

### 任务 3.4 — 幂等语义文档化

在 DESIGN.md 补充说明：`ReportEvent` 的 `event_id` 由媒体侧生成，网络重试时若使用同一 `event_id`，`adworker` 的 1062 幂等保证只计一次。**这是媒体侧必须承担的责任**（不能用服务端每次新生成的 ID）。

### 阶段 3 验收清单

- [ ] 上报点击事件后，`ad_events` 新增记录，`ad_stats.clicks` 增加 1。
- [ ] 用相同 `event_id` 重复调用 `ReportEvent` 两次，统计只加 1。
- [ ] RPC 失败时媒体侧返回 500，`event_id` 随响应返回供 App 重试。
- [ ] 现有 `adgateway` 的事件上报链路不受影响（回归 `POST /api/ad/event`）。
- [ ] `gofmt/vet/test/race` 全过。

**风险点**：同步 RPC 回传让事件链路耦合于 `adengine` 可用性——这是阶段 3 的**已知妥协**，生产应演进为异步批量回传（DESIGN.md 第 4.2 节），不在本期范围。

---

## 三阶段依赖与提交策略

```
阶段 1（契约 + 平台侧实现）
   ↓ 提交点 A：adplatform/ + adengine 双 service
阶段 2（mediagateway 取广告）
   ↓ 提交点 B：新增 1 服务，取广告链路通
阶段 3（事件回传）
   ↓ 提交点 C：端到端闭环
```

- 每个提交点必须过验收清单再前进。
- 阶段 1 独立可测（grpcurl 直接打 adengine），不依赖阶段 2。
- 阶段 2 可在阶段 1 未完全就绪时先用 mock client 开发（单元测试不依赖真实 adengine）。
- 阶段 3 完全依赖阶段 1 的 `ReportEvent` 与阶段 2 的 HTTP 骨架。

---

## 实施前的检查清单（准备环境）

- [ ] Go 1.27.4 生效：`source ~/.bash_profile && go version`。
- [ ] goctl 1.11.0 在 `$HOME/dev/Go/bin`（生成文件头为 `goctl 1.11.0`，本会话 `goctl version` 子命令不可用，但 `goctl rpc protoc` 可用）。
- [ ] Docker Compose 当前 11 服务全绿，MySQL 3306 未被外部占用。
- [ ] 已通读 DESIGN.md 第 3.2 节 proto 草案与第 5 节决策表。
- [ ] 确认本期不接第三方平台（广点通/汇量 Adapter 留到阶段 7）。

---

## 一句话总结

阶段 1 把决策逻辑"升级"成对外契约（`GetAd` 复用 `Decide`），阶段 2 新增一个服务把它接成媒体入口（超时预算 + 兜底 + 频控），阶段 3 补上事件回传闭环（幂等 + 落库复用）。三阶段合起来，真正的新增只有 **1 个 proto + 1 个 server 实现 + 1 个 gateway 服务**，其余全是复用与接线。
