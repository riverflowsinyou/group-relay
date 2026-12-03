# 系统架构设计与高并发一致性细节

本文档详细阐述 **Group Relay（多账号群组消息平台）** 的整体技术架构、数据库模型、崩溃重启不变量（Crash-Recovery Invariants）、并发控制机制以及面向生产大规模流量的演进路径。

---

## 1. 整体系统拓扑

```mermaid
flowchart TB
  subgraph Client["操作员浏览器"]
    UI["React 18 控制台 (Port 5173)"]
    WB["场景验证与链路追踪台 (Port 4004)"]
  end

  subgraph Backend["核心后端 Node.js + TypeScript (Port 3000)"]
    API["Express REST API + RBAC + RequestId"]
    WSH["WsHub (WS 鉴权 + 单调 seq + sinceSeq 补发)"]
    ACC["AccountService (状态机 + CAS + 限流恢复)"]
    MSG["MessageService (Write-Ahead 出站队列 + 504 对账 + 媒体管理)"]
    SSE["GatewaySseConsumer (持久化游标 + 去重 + DLQ 自愈)"]
    GRP["GroupService (建群 / leave-all 异步 Job)"]
    SEQ["SequenceService (预检 + 继承溯源 + 延迟排期)"]
    AGT["AgentRunner (单活锁 + 租约心跳 + 审计重试 + 幂等恢复)"]
  end

  subgraph Storage["持久化层"]
    PG[("PostgreSQL 16 (Port 5432)")]
    FS[("本地存储 media/ & data/*.jsonl")]
  end

  subgraph External["外部服务 / 模拟与适配层"]
    GW["消息网关 Mock Gateway (Port 4001)\nHTTP + SSE"]
    AG["模拟 Agent 服务 (Port 4002)\n/agent/turn + /agent/audit"]
    LLM["真实 LLM Agent 服务 (Port 4003)\nClaude / Gemini 适配器"]
  end

  UI <-->|"REST + Cookie / WS"| API
  UI <-->|"WebSocket /ws"| WSH
  WB -->|"场景编排与断言"| API
  WB <-->|"故障注入 & 拉取 /admin/traces"| GW
  WB <-->|"场景配置 & 拉取 /admin/traces"| AG

  API --> ACC & MSG & GRP & SEQ & AGT
  SSE -->|"实时消费 /events?since="| GW
  ACC & MSG & GRP & AGT -->|"HTTP 调用"| GW
  AGT -->|"工具循环 & 审计"| AG
  AGT -.->|"切换 AGENT_URL"| LLM

  ACC & MSG & SSE & GRP & SEQ & AGT & WSH <--> PG
  MSG & SSE --> FS
```

### Monorepo 工作区划分
- `packages/shared`：前后端与模拟服务共享的严格类型、账号状态转移矩阵、Agent 4 工具 JSON Schema 与错误码定义。
- `backend`：无状态/可水平扩展设计的核心业务服务，所有关键运行态均落盘于 PostgreSQL。
- `frontend`：React 18 + TypeScript + Vite 控制台，内置并发 401 单飞刷新与 WebSocket 断线自动重连补齐。
- `services/mock-gateway`：完整实现 2.1 规范的外部消息网关模拟器（含故障注入与 HTTP/SSE 环形追踪）。
- `services/mock-agent`：完整实现 2.2 规范的外部 Agent 与内容审计模拟器（含 15 种正常/异常协议行为）。
- `services/llm-agent`：对接真实 Anthropic Claude / Google Gemini API 的独立适配器（C2），改 `AGENT_URL` 即可无缝切换。
- `services/test-workbench`：独立可视化场景验证与跨服务请求链路追踪台。

---

## 2. 数据库核心表模型与索引设计

数据库迁移位于 `backend/src/db/migrations.ts`，采用幂等事务执行，并在服务启动时通过 `assertSchemaUpToDate()` 强制校验 `schema_migrations` 版本（数据库版本落后于代码 `EXPECTED_SCHEMA_VERSION = 2` 时拒绝启动）。

### 2.1 核心业务表

| 表名 | 主键 / 唯一约束 | 作用说明 |
|---|---|---|
| `schema_migrations` | `PK(version)` | 记录已应用的迁移版本与时间 |
| `users` | `PK(id)`, `UNIQUE(username)` | 预置 `admin`（读写）与 `viewer`（只读）用户及 `scrypt` 密码哈希 |
| `auth_sessions` | `PK(id)` | 登录会话主表，`revoked_at` 非空时该会话下所有 Access/Refresh Token 立即失效 |
| `refresh_tokens` | `PK(id)`, `UNIQUE(token_hash)` | 存储 Refresh Token 的 SHA-256 哈希与轮换链 `replaced_by_id`，用于检测旧 Token 重用 |
| `accounts` | `PK(id)`, `UNIQUE(platform_user_id)` | 代管服务账号当前状态与 `rate_limited_until` |
| `groups` | `PK(id)`, `UNIQUE(gateway_group_id)` | 群元数据、`status (active/unreachable/left)`、`agent_enabled`、`auto_kick_enabled` |
| `group_members` | `PK(group_id, account_id)`, `UNIQUE(group_id, platform_user_id)` | 服务账号群成员与角色（`creator / admin / member`） |
| `jobs` | `PK(id)` | `create_group` 与 `leave_all` 异步任务进度、步骤错误列表与重启恢复载荷 |
| `messages` | `PK(id)`, `UNIQUE(client_msg_id)`, `UNIQUE(group_id, msg_id) WHERE msg_id IS NOT NULL` | 统一收发时间线、出站投递状态机、重试计数、`unknown_since` 与媒体本地路径 |
| `gateway_cursors` | `PK(name)` | 网关 SSE 消费安全水位游标 |
| `processed_gateway_events` | `PK(event_id)` | 网关 `eventId` 幂等去重表（抵御 at-least-once 重复投递与乱序重连回看） |
| `failed_gateway_events` | `PK(id)` | 网关事件落库失败记录表，配合本地 JSONL 实现零丢失重放 |
| `agent_runs` | `PK(id)` | Agent 运行主表、完整 `messages_history`、步数、连续协议错误数、活跃耗时 `active_elapsed_ms` 与多实例租约 |
| `agent_run_steps` | `PK(id)` | Agent 每一步明细（`tool_use / final / protocol_error`、审计结论、错误码、2KB `raw_response`） |
| `agent_pending_triggers` | `PK(id)`, `UNIQUE(group_id, msg_id)` | Agent 运行期间新到达的外部消息缓冲池，Run 结束后合并触发下一次 Run |
| `agent_idempotency_keys` | `PK(run_id, idempotency_key)` | 同一 Run 内 `send_message` 幂等键映射表 |
| `agent_tool_executions` | `PK(run_id, tool_use_id)` | 工具调用 `tool_use.id` 去重及崩溃恢复执行阶段检查点（`received → executing → completed`） |
| `sequences` / `sequence_runs` / `sequence_run_steps` | 见下 | 定时序列模板、运行实例、每步解析文本、`resolved_vars` 与 `var_sources` |
| `ws_events` | `PK(seq BIGSERIAL)` | 全局单调递增的 WebSocket 事件日志，支撑客户端 `sinceSeq` 断线补齐 |

### 2.2 关键并发约束索引与性能优化索引（Migration v1 & v2）

1. **数据库层单活互斥（跨多实例生效）**：
   - `idx_agent_runs_one_running_per_group`：`UNIQUE (group_id) WHERE status = 'running'` —— 从存储层根除同一群并发产生两个 `running` Agent Run 的可能。
   - `idx_sequence_runs_one_running_per_group`：`UNIQUE (group_id) WHERE status = 'running'` —— 并发调用启动序列时由 PostgreSQL 保证恰好一个 `201`、另一个捕获 `23505` 返回 `409 SEQUENCE_ALREADY_RUNNING`。
2. **高频后台调度部分索引（Migration v2，消除大表全表扫描）**：
   - `idx_messages_timeline`：`(group_id, sent_at DESC, id DESC)` —— 支撑复合游标稳定毫秒级分页。
   - `idx_messages_outbound_queue`：`(account_id, created_at ASC, id ASC) WHERE delivery_status = 'queued'` —— 支撑按账号串行出站队列抢占。
   - `idx_messages_unknown_reconcile`：`(unknown_since ASC) WHERE delivery_status = 'unknown'` —— 仅索引处于 504 未知待查证的极少数消息。
   - `idx_messages_media_cleanup`：`(sent_at ASC) WHERE local_file_path IS NOT NULL` —— 加速媒体保留期清理扫描。
   - `idx_accounts_rate_limited_due`：`(rate_limited_until ASC) WHERE status = 'rate_limited'` —— 加速限流到期自动恢复。
   - `idx_sequence_steps_due`：`(scheduled_at ASC, id ASC) WHERE status = 'pending' AND client_msg_id IS NULL AND scheduled_at IS NOT NULL` —— 加速到期序列步扫描。
   - `idx_agent_runs_running_lease`：`(lease_expires_at ASC) WHERE status = 'running'` —— 加速多实例崩溃租约接管检查。

---

## 3. 核心一致性与崩溃恢复不变量（总则保障）

题目总则要求：**每一条行为，在服务任意时刻重启前后都必须成立**。系统通过以下 6 项机制严格兑现：

### 3.1 出站消息零丢失、零幽灵、零重复重发
- **Write-Ahead 预写落库**：任何出站消息（操作员发送、序列发送、Agent 发送）必须在向网关发起 HTTP 请求**之前**以 `delivery_status = 'queued', dispatch_state = 'pending'` 提交到 PostgreSQL。绝不可能出现“网关已发出但数据库无记录”。
- **`in_flight` 崩溃保护**：分发器在发起 `POST /groups/:gid/send` 前，使用 `WITH ... FOR UPDATE SKIP LOCKED` 原子将记录更新为 `dispatch_state = 'in_flight'`。若进程在 HTTP 请求发出后、收到响应前崩溃，新进程启动时会将所有 `queued + in_flight` 消息自动划入 `unknown` 状态，走网关 `by-client-id` 查证流程（必须等待超过网关 2 秒收敛窗口且确认返回 `404` 后，才使用原 `clientMsgId` 重发唯一一次），彻底杜绝崩溃导致的重复发消息。

### 3.2 账号终态与副作用单事务原子性
- 无论账号因网关 `account_status` 事件、发送同步错误（`403 ACCOUNT_SUSPENDED` / `401 SESSION_EXPIRED`）还是操作员手动标记进入终态，`AccountService.applyTerminalStateInTx()` 均在**同一个 PostgreSQL 事务**内完成：
  1. 更新 `accounts.status`；
  2. 从 `group_members` 清退该账号在所有群的成员记录；
  3. 将该账号所有 `queued` 出站消息置为 `cancelled`（`fail_code = 'ACCOUNT_TERMINAL'`）；
  4. 将关联的未完成定时序列步骤置为 `skipped` 并推进下一步排期；
  5. 将 `account_status_changed`、`account_terminal` 等事件写入 `ws_events`。
- **事务提交成功后**才通过 `wsHub.broadcastAll()` 推送前端，严格保证“状态与副作用要么都生效要么都不生效”及“推给前端的事件必对应已持久化状态”。

### 3.3 Agent 运行断点恢复与外部副作用幂等
- 每轮 `/agent/turn` 收到合法 `tool_use` 后，立即将步骤与 `agent_tool_executions (state = 'received')` 落盘；
- 执行 `send_message` 时，在同一事务中写入 `messages (queued)`、`agent_idempotency_keys` 并将 `agent_tool_executions` 推进为 `state = 'executing', external_ref = clientMsgId`；若中途崩溃重启，`recoverInFlightToolExecution()` 检测到 `executing` 状态后直接等待该 `clientMsgId` 的投递结果，**绝不二次发送或二次审计**；
- 执行 `kick_user` 时，先落盘 `state = 'executing', external_ref = targetPlatformUserId`；崩溃重启后通过网关 `GET /groups/:gid/members`（2 秒内收敛）核验目标是否已被移除，避免重复踢人或误判失败；
- 活跃耗时 `active_elapsed_ms` 按每步实际执行与审计耗时累加落盘，**停机时间不计入 60 秒上限**；多实例下通过 `worker_id + lease_expires_at`（15s 租约 + 4s 心跳）防止活锁或双跑。

### 3.4 网关 SSE 断流补拉、乱序容忍与落库失败自愈
- 每次重连时读取 `gateway_cursors.last_event_id` 并向前安全回看窗口（`GREATEST(0, last_event_id - 50)`），配合 `processed_gateway_events` 主键去重，同时覆盖网关 **1 秒乱序窗口**、**at-least-once 重复推送**与**停机期间积压事件补拉**；
- 若处理某条 SSE 事件时自身数据库写入异常：捕获异常后**不中断 SSE 流**，立即将该原始事件追加写入本地磁盘 `data/failed-gateway-events.jsonl` 与内存重试队列（DB 可达时同步记入 `failed_gateway_events`），同时向前端推送瞬态 `inconsistency` 告警帧（不污染客户端 `seq` 游标），后台定时重放直至落库成功。

### 3.5 定时序列重启单步重排与在途对账
- 进程重启时，`SequenceService` 先将所有在途（`client_msg_id IS NOT NULL`）的步骤与 `messages` 表当前状态对齐，再对每个 `running` 序列仅将**最早一个尚未发出且已过期的步骤**重排为 `NOW() + delaySeconds`，后续 `pending` 步骤保持 `scheduled_at = NULL`（待前一步 `sent_at` 确认后再顺延排期），避免停机恢复瞬间把积压步骤一次性全部发出。

### 3.6 异步建群 / 退群任务（Jobs）重启续跑
- `GroupService.start()` 在启动时扫描所有 `status = 'running'` 的 `jobs`：若建群任务在网关建群成功后重启，直接复用已落库的 `group_id` 继续完成邀请、剩余成员入群与 `admin` 升权，不会在网关创建孤儿重复群。

---

## 4. 已落地的高并发优化与千万级演进规划

### 4.1 代码已落地的并发优化
- **消除 N+1 查询**：`GroupService.listGroups()` 使用 4 条批量 `ANY($1::uuid[])` SQL 一次水合全部群成员与运行态，替代逐群循环查询。
- **无锁竞争队列抢占**：出站发送、限流恢复与到期序列步扫描均采用 `FOR UPDATE SKIP LOCKED` 与固定 `LIMIT` 批量上限，多实例部署下互不阻塞。
- **事件驱动替代高频轮询**：`AgentRunner` 等待消息投递确认从 100ms 轮询数据库改为订阅 `MessageService` 状态变更事件即时唤醒（仅保留 1s 跨实例兜底检查），响应延迟降至 `<1ms`，显著降低并发 Agent 运行时的数据库负载。

### 4.2 面向超大规模生产环境的演进蓝图
1. **跨实例 WebSocket 广播总线**：引入 Redis Pub/Sub 或 Redis Streams 连接多个无状态 WS 节点，替代单机内存广播。
2. **消息与事件表分区归档**：对 `messages`、`ws_events`、`processed_gateway_events` 按时间范围（如按周/月）做 PostgreSQL 原生声明式分区（Range Partitioning），历史冷分区自动卸载归档。
3. **SSE 摄取与业务处理解耦**：独立部署双活选主（Leader Election）的 Gateway Ingestor 将 SSE 事件写入 Kafka（按 `groupId` 分区保序），后端 Worker 消费组按分区水平扩展处理。
4. **读写与计算分离**：API 网关层与后台重任务 Worker（Agent 循环、序列调度、媒体下载）分进程/分 Pod 部署，前置 PgBouncer 连接池并配置只读副本承接时间线查询。
