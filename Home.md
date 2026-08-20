# 游戏风控系统架构

面向 `yaahlan-game-management` 的长期维护文档。前端对接见 [game-risk-frontend.md](./game-risk-frontend.md)。

| 项 | 值 |
|---|---|
| appKey | `momo.bpm.biz.gameplatform.overseas-yaahlan-game-management` |
| 内部 MOA | `/service/yaahlan-game-management/internal/risk` |
| CMS MOA | `/service/yaahlan/game-management/cms/risk` |
| 主交易索引 | ES `yaahlan_game_trade_order` |

---

## 1. 总体拓扑

```mermaid
flowchart TB
  subgraph Producer["上游"]
    GM[游戏交易服务<br/>game-match 等]
  end

  subgraph Ingest["接入层"]
    KF[Kafka trade topic]
    LST[GameTradeListener]
  end

  subgraph Storage["存储"]
    ES[(ES yaahlan_game_trade_order)]
    RE[(MySQL risk_event)]
    RB[(MySQL risk_baseline)]
    RC[(MySQL risk_case / risk_disposition)]
    RDS[(Redis gameClusterDao<br/>Dashboard 只读缓存 TTL 30min)]
  end

  subgraph Detect["检测层"]
    L1[GameTradeRiskService<br/>L1 实时规则]
    CB[Cube 定时任务]
    L2[GameRiskBatchScanServiceImpl<br/>L2 离线批扫]
    BL[buildRiskDailyBaseline<br/>日基线构建]
  end

  subgraph Query["查询层"]
    QRY[GameRiskQueryServiceImpl]
    DSH[GameRiskDashboardServiceImpl]
    MOA[GameRiskMoaServiceImpl]
    CMS[GameRiskCmsApiServiceImpl]
    MCP[yaahlan-game-risk-mcp]
  end

  subgraph Client["消费方"]
    FE[运营平台<br/>yaahlan-operation-manager-platform]
    OPS[运营 / MCP Agent]
  end

  GM --> KF --> LST
  LST --> ES
  LST --> L1
  L1 --> RE
  L1 --> DT[钉钉告警]

  CB --> L2
  CB --> BL
  ES --> L2
  ES --> BL
  L2 --> RE
  BL --> RB
  RB -.-> L2

  ES --> QRY
  RE --> QRY
  RC --> QRY
  DSH --> RDS
  RDS -.->|miss| RE
  RDS -.->|miss| RB
  RB -.-> RDS
  RE -.-> RDS

  QRY --> MOA
  DSH --> MOA
  QRY --> CMS
  DSH --> CMS
  MOA --> MCP
  CMS --> FE
  MCP --> OPS
```

**主路径**：交易事件 → Kafka → 写 ES → L1/L2 检测 → `risk_event`；日统计 → `risk_baseline`；调查接口直读 ES + MySQL；大盘 6 个只读接口先走 Redis（默认 30 分钟），未命中再读 MySQL。

---

## 2. 分层职责

```mermaid
flowchart LR
  subgraph L0["L0 数据接入"]
    A1[GameTradeListener]
    A2[ESGameTradeOrderDaoImpl]
  end

  subgraph L1["L1 实时检测"]
    B1[GameTradeRiskService]
    B2[RiskEventRecorderService]
  end

  subgraph L2["L2 离线检测"]
    C1[GameRiskBatchScanServiceImpl]
    C2[GameRiskEsQueryServiceImpl]
  end

  subgraph L3["查询编排"]
    D1[GameRiskQueryServiceImpl]
    D2[GameRiskDashboardServiceImpl]
    D3[QueryBettingSettlementStatsService]
    D4[GameRiskDashboardRedisDao]
  end

  subgraph L4["接口"]
    E1[GameRiskMoaService]
    E2[GameRiskApiService]
  end

  A1 --> A2 --> C2
  A1 --> B1 --> B2
  C1 --> C2
  C1 --> B2
  D1 --> C2
  D1 --> D3
  D2 --> D4
  D4 --> RDS2[(Redis TTL 30min)]
  D4 -.-> RB2[(risk_baseline / risk_event)]
  D1 --> E1
  D1 --> E2
  D2 --> E1
  D2 --> E2
```

| 层 | 核心类 | 职责 |
|---|---|---|
| 接入 | `GameTradeListener` | 消费 Kafka，解析交易事件，异步写 ES |
| L1 | `GameTradeRiskService` | 单笔/窗口实时规则，钉钉 + 写 `risk_event` |
| L2 | `GameRiskBatchScanServiceImpl` | Cube 批扫：高 ROI、RTP 突增、共谋 |
| 基线 | `buildDailyBaseline` | T-1 按游戏聚合 ES → `risk_baseline` |
| 查询 | `GameRiskQueryServiceImpl` | 画像、时间线、异常检测、案件 |
| 大盘 | `GameRiskDashboardServiceImpl` | 总览、收入趋势、热力图、共谋图（主读 MySQL） |
| 缓存 | `GameRiskDashboardRedisDao` | 大盘只读出口 Redis，默认 TTL 1800s，多实例共享 |
| 接口 | MOA / CMS | 对内调度 + 对外运营 API |

---

## 3. L1 实时链路

```mermaid
sequenceDiagram
  participant K as Kafka
  participant L as GameTradeListener
  participant ES as ES trade_order
  participant R as GameTradeRiskService
  participant RD as Redis
  participant E as risk_event
  participant D as 钉钉

  K->>L: 交易事件
  L->>ES: 写入订单（含 userId/deviceId/clientIp/eventTime）
  L->>R: 异步触发 L1 检测

  R->>R: 大奖 / 高 RTP / 零下注非零中奖
  R->>R: 连续中奖 N 次
  R->>RD: 滑动窗口胜率统计
  R->>R: 滑动窗口高胜率

  alt 命中且未在冷却期
    R->>D: 钉钉告警（可选）
    R->>E: RiskEventRecorderService.tryRecord
  end
```

| rule_id | 主体 | 说明 |
|---|---|---|
| `L1_BIG_WIN` | USER | 单笔大奖 / RTP 超阈 / 零下注非零中奖 |
| `L1_CONSECUTIVE_WIN` | USER | 连续 N 次 win > bet |
| `L1_SLIDING_WIN_RATE` | USER | 滑动窗口胜率超阈 |

配置来源：MSE 独立 key（如 `big_win_dingtalk_*`、`sliding_window_*`），与 `game_risk_config` 分离。

---

## 4. L2 离线批扫（runRiskBatchScan）

```mermaid
flowchart TD
  START[Cube: runRiskBatchScan] --> S1

  S1[① scanHighRoiUsers<br/>L2_HIGH_ROI_USER]
  S1 --> ES1[(ES: 近 highRoiDays 天<br/>terms userId Top 盈利)]
  ES1 --> F1{totalBet ≥ minBet<br/>且 RTP > threshold}
  F1 -->|是| EV1[risk_event]

  S1 --> S2[② scanGameRtpSpike<br/>L2_GAME_RTP_SPIKE]
  S2 --> ES2[(ES: T-1 按游戏聚合)]
  ES2 --> BL2[(risk_baseline T-2)]
  BL2 --> F2{RTP 环比涨幅 ≥ spike%}
  F2 -->|是| EV2[risk_event]

  S2 --> S3[③ 共谋 IP+设备<br/>L2_SAME_IP/DEVICE_MULTI_USER]
  S3 --> ES3[(ES: 近 scanDays 天<br/>terms IP + device)]
  ES3 --> EV3[risk_event]

  S3 --> S4[④ 新注册共谋<br/>L2_SAME_*_MULTI_NEW_REGISTER]
  S4 --> ES4[(ES: scanDays 交易窗口<br/>+ registerScanDays 新号过滤)]
  ES4 --> EV4[risk_event]

  START --> END[完成 / Hubble 告警]
  EV1 --> END
  EV2 --> END
  EV3 --> END
  EV4 --> END
```

### 默认扫描窗口（MSE `game_risk_config`）

| 步骤 | 配置项 | 默认 | 说明 |
|---|---|---|---|
| 高 ROI | `highRoiDays` | **7** | 近 N 天累计盈利 Top + RTP 过滤 |
| RTP 突增 | 固定 T-1 | 1 天 | 对比前一日 `risk_baseline` |
| 共谋 | `scanDays` | **1** | 同 IP/设备多用户 |
| 新注册共谋 | `scanDays` + `registerScanDays` | 1 + **7** | 交易 1 天，新号定义 7 天内注册 |

另有一路独立 Cube 任务 **`buildRiskDailyBaseline`**：T-1 ES 按游戏聚合 → 写入 `risk_baseline`（供大盘与 RTP 突增基线）。

---

## 5. 查询与调查链路

```mermaid
flowchart TB
  subgraph Online["在线查询（CMS / MOA）"]
    P1[queryUserRiskProfile]
    P2[detectUserAnomalies]
    P3[queryUserTradeTimeline]
    P4[compareGameBaseline]
    P5[queryGameOverview / 收入趋势 / 规则趋势<br/>热力图 / 漏斗 / 共谋图]
  end

  subgraph Cache["缓存层"]
    RDS[(Redis<br/>game:management:risk:dashboard:*<br/>TTL 默认 1800s)]
  end

  subgraph Data["数据源"]
    ES[(ES)]
    RE[(risk_event)]
    RB[(risk_baseline)]
    RC[(risk_case)]
  end

  P1 --> ES
  P1 --> RE
  P1 --> RC
  P2 --> P1
  P2 --> ES
  P3 --> ES
  P4 --> ES
  P4 --> RB
  P5 --> RDS
  RDS -->|hit 直接返回| P5
  RDS -->|miss| RB
  RDS -->|miss| RE
```

大盘 6 个接口在 `GameRiskDashboardServiceImpl` 出口走 Redis：`queryGameOverview`、`queryPlatformRevenueTrend`、`queryRuleHitTrend`、`queryRiskHeatmap`、`queryCaseFunnel`、`queryCollusionGraph`。调查类接口（画像、时间线、事件列表）不缓存。

| 接口 | ES 次数（典型） | 主要读库 | ES 压力 |
|---|---|---|---|
| `queryUserRiskProfile` | 2～3 | `risk_event` | 中（含共享 IP 二次聚合） |
| `detectUserAnomalies` | 3+ | `risk_event` | **高**（叠加 Top 盈利窗口聚合） |
| `queryUserTradeTimeline` | 1 | — | 低（单用户 + limit） |
| `compareGameBaseline` | 1 | `risk_baseline` | 低（单 gameId histogram） |
| `queryGameOverview` 等大盘 | 0 | Redis → miss 再读 `risk_baseline` / `risk_event` | **无 ES** |

---

## 6. 存储模型

```mermaid
erDiagram
  risk_event {
    bigint id PK
    varchar rule_id
    varchar subject_type
    varchar subject_id
    tinyint severity
    varchar game_id
    text metrics
    bigint detected_at
  }

  risk_baseline {
    bigint id PK
    varchar stat_date
    varchar game_id
    bigint total_bet
    bigint total_settle
    bigint platform_revenue
    decimal rtp
  }

  risk_case {
    bigint id PK
    varchar subject_type
    varchar subject_id
    tinyint case_status
    varchar related_event_ids
  }

  risk_disposition {
    bigint id PK
    bigint case_id FK
    varchar disposition_action
    tinyint approved
  }

  ES_trade_order {
    string userId
    string gameId
    long bettingAmount
    long settlementAmount
    string clientIp
    string deviceId
    long createTime
  }

  risk_case ||--o{ risk_disposition : has
  risk_event }o..o{ risk_case : related_event_ids
  ES_trade_order }o..o{ risk_baseline : daily_agg
  ES_trade_order }o..o{ risk_event : detect_source
```

---

## 7. 规则清单

| rule_id | 层级 | 触发 | 主体 | 实现入口 |
|---|---|---|---|---|
| `L1_BIG_WIN` | L1 | Kafka 实时 | USER | `GameTradeRiskService` |
| `L1_SLIDING_WIN_RATE` | L1 | Kafka 实时 | USER | `GameTradeRiskService` |
| `L1_CONSECUTIVE_WIN` | L1 | Kafka 实时 | USER | `GameTradeRiskService` |
| `L2_HIGH_ROI_USER` | L2 | Cube 批扫 | USER | `scanHighRoiUsers` |
| `L2_GAME_RTP_SPIKE` | L2 | Cube 批扫 | GAME | `scanGameRtpSpike` |
| `L2_SAME_IP_MULTI_USER` | L2 | Cube 批扫 | IP | `aggregateSameIpAndDeviceMultiUser` |
| `L2_SAME_DEVICE_MULTI_USER` | L2 | Cube 批扫 | DEVICE | 同上 |
| `L2_SAME_IP_MULTI_NEW_REGISTER` | L2 | Cube 批扫 | IP | `aggregateSameIpAndDeviceMultiNewRegister` |
| `L2_SAME_DEVICE_MULTI_NEW_REGISTER` | L2 | Cube 批扫 | DEVICE | 同上 |

---

## 8. 关键配置

### game_risk_config（整段 JSON）

| 字段 | 默认 | 用途 |
|---|---|---|
| `batchScanEnabled` | true | L2 批扫总开关 |
| `highRoiDays` | 7 | 高 ROI 扫描窗口 |
| `highRoiRtpThreshold` | 1.5 | 高 ROI RTP 下限 |
| `highRoiMinBet` | 50000 | 高 ROI 最小下注（钻） |
| `highRoiTopLimit` | 50 | 高 ROI Top N |
| `gameRtpSpikePercent` | 20 | RTP 日环比突增阈值（%） |
| `scanDays` | 1 | 共谋交易窗口 |
| `registerScanDays` | 7 | 新注册判定窗口 |
| `sameIpMinUsers` / `sameDeviceMinUsers` | 3 | 共谋最少关联用户数 |
| `eventDedupSeconds` | 3600 | 事件去重冷却 |

### 其他 MSE key

| key | 用途 |
|---|---|
| `risk_scan_terms_shard_size` | L2 批扫 ES terms shard_size（默认 500，上限 2000） |
| `risk_trend_top_games` | 收入趋势堆叠 Top N + OTHER（默认 10）；同时作为 Dashboard 缓存 key 维度 |
| `risk_dashboard_cache_enabled` | 大盘 Redis 缓存开关（默认 true） |
| `risk_dashboard_cache_ttl_seconds` | 大盘 Redis TTL（默认 1800，上限 7200） |
| `top_user_terms_shard_size` | CMS 下注 Top / 画像共享 IP 查询（默认 65535） |

---

## 9. ES 压力热点（运维参考）

```mermaid
flowchart LR
  subgraph Heavy["高"]
    H1[runRiskBatchScan<br/>高 ROI 7天 terms userId]
    H2[detectUserAnomalies<br/>Top 盈利聚合]
    H3[queryTopBettingUsers<br/>shard_size=65535 + map]
  end

  subgraph Medium["中"]
    M1[共谋 IP/device 聚合]
    M2[queryUserRiskProfile<br/>共享 IP 二次查询]
    M3[aggregateGameDayStats<br/>日基线 + RTP突增]
  end

  subgraph Light["低 / 无"]
    L1[单用户时间线 / 画像主聚合]
    L2[compareGameBaseline 单游戏]
    L3[Dashboard 大盘<br/>Redis 30min + MySQL]
  end
```

---

## 10. 代码索引

| 模块 | 路径 |
|---|---|
| Kafka 消费 | `service/.../mq/kafka/GameTradeListener.java` |
| L1 实时 | `service/.../GameTradeRiskService.java` |
| L2 批扫 | `service/.../impl/GameRiskBatchScanServiceImpl.java` |
| ES 查询 | `service/.../impl/GameRiskEsQueryServiceImpl.java` |
| 调查查询 | `service/.../impl/GameRiskQueryServiceImpl.java` |
| 大盘 | `service/.../impl/GameRiskDashboardServiceImpl.java` |
| 大盘 Redis | `dao/redis/GameRiskDashboardRedisDao.java` |
| 内部 MOA | `moa/internal/GameRiskMoaServiceImpl.java` |
| CMS MOA | `moa/cms/GameRiskCmsApiServiceImpl.java` |
| 表结构 | `resources/sql/game_risk.sql` |
| 规则常量 | `api/.../constants/RiskRuleIds.java` |

---

## 11. 相关文档

- [game-risk-frontend.md](./game-risk-frontend.md) — 运营平台 API 与页面对照
- Cursor Canvas（可视化副本）：`~/.cursor/projects/.../canvases/game-risk-architecture-20260819.canvas.tsx`

**维护说明**：架构变更时同步更新本文 Mermaid 与 §10 代码索引；规则增删改请同时更新 `RiskRuleIds` 与 §7 规则表。
