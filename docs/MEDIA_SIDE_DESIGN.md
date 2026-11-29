# 媒体侧接入方案 — 设计文档（仅设计，不落地代码）

> 项目路径：`/Users/melonwong/dev/Go/flash_scale`
> 状态：**设计稿**。本文只描述目标架构、契约、链路与演进路线，不修改任何现有代码。
> 背景：在现有广告系统（平台侧）基础上，新增"媒体侧"，模拟壁纸 App 这类流量方接入广告平台。
> 约束阶段：**本期只对接自研广告平台，不接广点通 / 汇量等第三方**。第三方以 Adapter 形式预留，不实现。

---

## 1. 目标与定位

### 1.1 为什么要做

现有广告系统站在**平台侧（SSP/AdServer）**：自己做召回、eCPM 排序、频控、预算扣减。本方案在同一套 Go module 里补上**媒体侧（Publisher）**：模拟壁纸 App 请求广告、渲染素材、回传事件、统计收益。两侧通过 gRPC 通信，形成一条真实的跨服务边界。

### 1.2 学习目标

| 目标 | 对应训练点 |
|---|---|
| 掌握"面向契约编程" | proto 契约独立定义，媒体侧只认接口不认实现 |
| 掌握微服务边界 | 服务发现、超时预算、错误码映射、幂等回传 |
| 掌握并行竞价思想 | `errgroup` + `context` 扇出，超时降级（本期单平台，结构预留） |
| 掌握事件回传模型 | 同步 RPC vs 异步批量回传的取舍 |
| 理解广告产业链 | 平台侧与媒体侧的角色反转与职责边界 |

### 1.3 与现有两套系统的隔离

沿用项目既定隔离规范，新增媒体侧使用 `media:` 前缀 / `MEDIA_` 环境变量 / 独立端口，**不碰** `seckill:*` 与 `ad:*` 的 key、topic 和表。

---

## 2. 总体架构

```
壁纸 App（媒体侧）
    │  HTTP :8200
    ▼
mediagateway（媒体侧入口，新增）
    │  gRPC（AdPlatform 契约，服务发现三模式）
    ▼
adengine（广告平台侧，现有，:9100）
    │  Redis Lua（频控/预算/召回）
    ▼
返回 ads → mediagateway 渲染/兜底 → 响应 App

事件链路：App 曝光/点击 → mediagateway → ReportEvent RPC → adengine → Kafka(ad.events) → adworker → MySQL(ad_events / ad_stats)
```

完整图见对话中的两张架构示意：统一平台抽象与三方同层架构、errgroup 并行竞价时序。

### 服务清单（本期）

| 服务 | 端口 | 归属 | 新增/复用 | 职责 |
|---|---|---|---|---|
| `mediagateway` | 8200 | 媒体侧 | **新增** | 广告位入口、体验频控、超时预算、兜底、事件上报 |
| `adengine` | 9100 | 广告平台侧 | 复用 | `GetAd`（=现有 `Decide`）、`ReportEvent`、召回/排序/频控/预算 |
| `adworker` | — | 广告平台侧 | 复用 | 消费 `ad.events`，幂等落库与统计聚合 |
| `adgateway` | 8100 | 广告平台侧 | 复用（保留） | 平台对外 HTTP 入口，作为"平台直连"对照 |
| Redis / Kafka / MySQL / etcd | — | 基础设施 | 复用 | key 加 `media:` 前缀隔离 |

**本期真正新增的微服务只有 1 个**（`mediagateway`），其余全部复用。这是最省代码、边界最清晰的拆法。

---

## 3. 契约设计（AdPlatform）

### 3.1 归属原则

契约由**平台方定义并拥有**，媒体侧只依赖契约包（生成的 pb 代码），不依赖平台内部实现。将来换实现或加平台，媒体侧零改动。

### 3.2 契约草案（proto）

```proto
syntax = "proto3";
package adplatform;
option go_package = "./adplatform";

service AdPlatform {
  // 取广告：媒体侧请求一个广告位，平台返回竞价胜出的广告。
  rpc GetAd(GetAdReq) returns (GetAdResp);
  // 回传事件：曝光/点击，作为平台计费与统计依据。
  rpc ReportEvent(ReportEventReq) returns (ReportEventResp);
}

message Slot {
  string slot_id   = 1;  // 广告位标识，如 feed / banner
  string user_id   = 2;
  int32  count     = 3;
}

message GetAdReq {
  Slot slot         = 1;
  string media_id   = 2;  // 媒体标识，用于分账与频控维度
  int32  timeout_ms = 3;  // 媒体侧剩余时延预算
}

message Creative {
  string ad_id      = 1;
  string title      = 2;
  string image_url  = 3;
  string landing_url= 4;
  int64  ecpm       = 5;  // 千次曝光收益（分），媒体侧比价依据
}

message GetAdResp {
  repeated Creative creatives = 1;
  string trace_id = 2;
  string platform = 3;  // 标明来源平台，便于对账
}

message ReportEventReq {
  string event_id   = 1;  // 幂等键
  string ad_id      = 2;
  string slot_id    = 3;
  string user_id    = 4;
  string event_type = 5;  // impression / click
  string created_at = 6;
  string media_id   = 7;
}
message ReportEventResp { bool accepted = 1; }
```

### 3.3 与现有 `ad.proto` 的关系

现有 `api/proto/ad.proto` 的 `Decide` 是平台内部决策接口。两种演进方式：

- **方案 A（推荐）**：把 `Decide` 提升/包装成 `AdPlatform.GetAd`，`decidelogic.go` 原样复用，只加一层 `Creative` 字段映射（补 `image_url`、`platform`）。好处：改动最小，平台侧核心不动。
- **方案 B**：新增独立 proto，`adengine` 同时注册两套 service。好处：彻底解耦，但代码重复。

`ReportEvent` 是新增方法，逻辑上把现有 `adgateway.reportEvent` 的"生成 event_id + 写 Kafka"下沉到 `adengine`，媒体侧只管调 RPC。

---

## 4. 核心链路设计

### 4.1 取广告（同步）

1. App 请求 `GET /api/media/ad?slot=feed&uid=u1` → `mediagateway`。
2. `mediagateway` 做参数校验、IP/媒体限流、**体验频控**（`media:freq:{uid}:{slot}` Lua，复用 `frequency.lua` 思路）。
3. 构造 `GetAdReq`，带剩余时延预算（80ms）。
4. 通过 zrpc 客户端调 `adengine.GetAd`（服务发现 `dns:///adengine:9100`）。
5. `adengine` 内部执行现有 `Decide` 流水线：召回 → eCPM 粗排 → 频控 → 预算扣减 → 返回。
6. `mediagateway` 收到 ads：非空则映射 `Creative` 返回；超时/错误/空结果 → 返回**兜底广告**（自有素材），HTTP 200 + `fallback: true` + `reason`。
7. 全链路 `context` 透传，任一步超时立即返回，与现有 `adgateway.decide` 同构。

### 4.2 事件回传（本期同步，演进为异步）

**本期（简化版）**：App 曝光/点击 → `mediagateway` → `ReportEvent` RPC → `adengine` → 生产 Kafka `ad.events` → `adworker` → MySQL `ad_events` + `ad_stats` UPSERT。复用现有幂等（1062）与统计逻辑。

**演进版（生产做法）**：同步 RPC 回传会给广告请求链路增加耦合与延迟。改为：
- `mediagateway` 本地先落 Kafka（`media.events`，独立 topic），立即 ack App；
- 独立回传进程消费 `media.events`，批量 `ReportEvent` RPC 给平台；
- 失败重试 + 幂等键保证不重复计费。

这一演进复用 Worker Pool + 1062 幂等骨架，只是把"写库"换成"RPC 回传"。

### 4.3 并行竞价的预留结构（本期单平台）

虽然本期只有一个平台，但 `mediagateway` 内部按**可插拔平台列表**组织，为将来接第三方留接缝：

```go
type AdPlatform interface {
    GetAd(ctx context.Context, req *GetAdReq) (*GetAdResp, error)
    ReportEvent(ctx context.Context, req *ReportEventReq) error
}

// 本期：platforms = []AdPlatform{selfRPC}
// 将来：platforms = []AdPlatform{selfRPC, gdtAdapter, mintegralAdapter}
```

取广告时用 `errgroup.WithContext` 并行扇出，每个平台独立超时，收齐后按 `ecpm` 降序取胜出者；超时者降级不参与比价。本期扇出度为 1，但代码结构与多平台完全一致——将来加平台只需往列表里塞 Adapter，`mediagateway` 主逻辑零改动。

---

## 5. 关键设计决策

| 决策 | 选择 | 理由 |
|---|---|---|
| 媒体侧是独立服务还是并入 adgateway | **独立 `mediagateway`** | 强制造真实跨服务边界，训练微服务课题；否则"拆分"名存实亡 |
| 事件回传走 RPC 还是直接写 Kafka | **走 RPC** | 事件是"发给平台的计费依据"，走 RPC 才符合同层语义；换第三方时只改实现 |
| 本期同步还是异步回传 | **先同步，后演进异步** | 同步先跑通主链路；异步版再练解耦与批量重试 |
| 兜底广告放哪侧 | **媒体侧** | 媒体侧最关心"不空手而归"，与平台侧兜底降级职责不同 |
| 频控放哪侧 | **两侧都做** | 平台侧 `ad:freq:*` 控预算/计费；媒体侧 `media:freq:*` 控用户体验 |
| 是否现在就接第三方 | **不接** | 第三方 SDK 有物理形态差异（端上 SDK / S2S API），会稀释本期"纯 RPC 边界"的学习目标 |
| 契约归属 | **平台方定义** | 媒体侧只依赖契约包，实现可替换 |

---

## 6. 数据隔离与存储

| 存储 | 键/表 | 归属 | 说明 |
|---|---|---|---|
| Redis | `media:freq:{uid}:{slot}` | 媒体侧 | 体验频控，复用 `frequency.lua` 思路 |
| Redis | `media:fallback:*` | 媒体侧 | 兜底广告素材缓存 |
| Kafka | `media.events` | 媒体侧 | 演进版异步回传用（本期可不启用） |
| Kafka | `ad.events` | 平台侧 | 现有事件 topic，复用 |
| MySQL | `ad_events` / `ad_stats` | 平台侧 | 现有表，复用；收益报表按 `media_id` 维度扩展 |

环境变量统一加 `MEDIA_` 前缀（`MEDIA_ADDR`、`MEDIA_AD_ENGINE_TARGET`、`MEDIA_BUDGET_MS` 等），与 `AD_` / 无前缀配置隔离。

---

## 7. 复用矩阵（现成代码 → 新用途）

| 现有代码 | 新用途 | 改动量 |
|---|---|---|
| `cmd/adgateway/main.go:decide` 超时预算+降级 | `mediagateway` 取广告主流程 | 复制骨架，改调用目标 |
| `adengine.Decide` / `decidelogic.go` | `AdPlatform.GetAd` 后端 | 仅加字段映射 |
| `internal/ad/repository/redis/frequency.lua` | 媒体侧体验频控 | 复用脚本，换 key 前缀 |
| `cmd/adgateway/reportEvent` 生成 event_id | `ReportEvent` 实现 | 下沉到 adengine |
| `cmd/adworker/main.go` + `mysql/event.go` | 事件落库与统计 | 原样复用 |
| `internal/pkg/workerpool` | 演进版异步回传 | 原样复用 |
| `cmd/gateway/main.go:newRPCClientConf` | 媒体侧调 adengine 的服务发现 | 复制三模式逻辑 |

---

## 8. 部署与工程化（设计层面）

- **端口**：`mediagateway` 用 8200，与 8000/8100/8080/9000/9100 不冲突。
- **Compose**：新增 `mediagateway` 服务，依赖 `adengine`；复用现有 distroless 镜像构建流程。
- **K8s**：新增 `media-service.yaml`（ClusterIP）、`media-deployment.yaml`（含探针与 HPA）。
- **Makefile**：新增 `run-mediagateway` 与 `bin` 中的交叉编译目标。
- **构建/测试/CI**：沿用现有 `make precommit` / `make race` / GitHub Actions，无需额外配置。
- **契约生成**：新增 `api/proto/adplatform.proto`，用 goctl 生成 `adplatform/` 下的 pb 代码。

---

## 9. 分阶段实施路线（未来落地时）

| 阶段 | 内容 | 学习产出 |
|---|---|---|
| 1 | 定义 `AdPlatform` proto，生成契约代码，`adengine` 实现 `GetAd`/`ReportEvent` | 面向契约编程、proto 版本 |
| 2 | 新增 `mediagateway`，实现取广告主链路（同步 RPC + 频控 + 兜底） | 跨服务调用、时延预算、降级语义 |
| 3 | 接入事件回传（同步 RPC 版），跑通事件 → Kafka → MySQL | 幂等、跨服务事件模型 |
| 4 | 演进异步回传（媒体侧 Kafka + 批量 RPC + 重试） | 解耦、批量、失败重试 |
| 5 | 把单平台调用改为 `errgroup` 并行 + eCPM 比价（仍只有自研一个实现） | 并行扇出、超时降级、比价结构 |
| 6 | 收益报表按 `media_id` 维度聚合，fill rate 监控 | 媒体侧收益视角 |
| 7（可选，本期外） | 新增广点通 / 汇量 Adapter，验证"加平台不改主逻辑" | Adapter 模式、第三方接入 |

---

## 10. 已知限制与演进方向

- **本期只有单平台**，`mediagateway` 的"比价"能力空转，价值在于预留扩展接缝，短期收益不明显。
- **同步 RPC 回传事件**存在耦合与延迟问题，生产应走异步批量回传（阶段 4）。
- **收益对账**本期只做本地统计，真正的"平台账单 vs 本地统计"差异告警属于运营复杂度，未纳入设计。
- **第三方接入**：广点通/汇量多为端上 SDK 或 S2S API，Adapter 未必是纯 gRPC；统一的是逻辑契约，不是物理传输。
- **合规**：隐私政策、个性化开关、未成年人保护等是上线硬门槛，与架构无关但不可省略。

---

## 11. 结论

只接自家广告平台时，"媒体侧 + RPC 拆分"是**高性价比的架构练兵**：真正新增的只有 1 个微服务（`mediagateway`）和 1 份 proto 契约，其余全部复用现有广告系统。它用最小代码增量换来了最完整的微服务边界训练——契约、服务发现、超时预算、降级、幂等回传、并行比价结构一应俱全，同时为将来接第三方平台留好了 Adapter 接缝。

**建议落地顺序**：先做阶段 1–3 跑通主链路，再按需推进阶段 4–6。第三步之前都属"看得见收益"的增量，第四步开始才进入深水区。
