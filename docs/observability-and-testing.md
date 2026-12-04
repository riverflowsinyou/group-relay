# 日志监控、链路追踪与全量测试用例说明

本文档说明 **Group Relay** 在可观测性（日志、跨服务链路追踪、死信自愈、实时告警）上的实现机制、生产级监控指标设计，以及项目内置的全部 **53 项自动化与可视化测试用例**。

---

## 1. 日志、链路追踪与异常告警机制

### 1.1 请求级 `requestId` 与结构化错误日志
- **中间件透传（`backend/src/errors.ts`）**：所有进入后端的 HTTP 请求均由 `requestIdMiddleware` 读取请求头 `x-request-id`（未提供则自动生成 UUID v4），并在响应头 `x-request-id` 原样回传。
- **统一错误体**：所有 4xx / 5xx 响应统一输出 `{ error: { code, message, requestId, ...业务字段 } }`；500 未知异常在服务端输出带 `requestId` 的完整堆栈日志，便于前后端报错快速反查。

### 1.2 实时异常事件推送与控制台告警横幅
后端通过 `WsHub`（`ws_events` 全局单调递增 `seq`）将关键运行风险实时推送至操作员控制台顶栏横幅与业务卡片：

| 事件类型 | 触发条件 | 操作员可见表现 |
|---|---|---|
| `inconsistency` | 消费网关 SSE 事件时发生数据库写入失败 | 控制台顶部弹出醒目橙红告警 `[数据不一致] Failed to persist gateway event #...`（即使 DB 故障也会通过瞬态帧直推在线客户端，且不污染客户端 `seq`） |
| `account_terminal` | 账号进入 `suspended` 或 `session_expired` 终态 | 顶部弹出 `[账号终态]` 告警，账号列表徽章变红且移除操作按钮 |
| `agent_run` (`status = 'blocked'`) | `/agent/audit` 连续 3 次超时/500/坏响应 | 顶部弹出 `[Agent 受阻]` 告警，且群详情页顶部展示高对比红色警告横幅，对应运行卡片高亮红框 |

### 1.3 网关事件双写死信（DLQ）与自动重放
- 当 `GatewaySseConsumer` 处理事件遭遇数据库故障时：
  1. 立即将事件原始 JSON、错误原因与时间戳追加写入本地持久化文件 `data/failed-gateway-events.jsonl`；
  2. 若数据库仍可连接则同步写入 `failed_gateway_events (resolved = false)` 表；
  3. 后台每 2 秒自动重放待恢复队列，进程重启时 `loadPersistedFailedEvents()` 自动从 DB 与本地 `.jsonl` 恢复未完成的事件，确保**零漏单、不断流**。

### 1.4 Agent 灰盒可观测留痕
- `agent_run_steps` 表完整记录每一次 `/agent/turn` 往返：
  - `kind`（`tool_use / final / protocol_error`）、`tool_use_id`、`name`、`input`；
  - `audit_verdict`（`pass / fail`）、`is_error`、`error_code`、`result_summary`（≤200 字）；
  - **`raw_response`**：保留 Agent 原始返回报文（截断至 2KB），协议错误步在前端默认展开展示原始坏报文（如夹杂 Markdown 围栏或非 JSON 文本），无需翻查服务端文本日志即可定位模型输出异常。

### 1.5 跨服务全链路可视化追踪（Port 4004）
- `mock-gateway` 与 `mock-agent` 均内置环形追踪缓冲区（`/admin/traces`），采集每一次 HTTP 请求/响应报文、状态码、耗时及每一条 SSE 推送帧。
- **场景验证与链路追踪台（`http://127.0.0.1:4004`）** 在执行验证场景时，按毫秒级时间戳将四类通信节点聚合为一条可视化调用瀑布流：
  - `Client → Backend (REST)`
  - `Backend → Mock Gateway (HTTP)`
  - `Mock Gateway → Backend (SSE)`
  - `Backend → Mock Agent (/agent/turn & /agent/audit)`

### 1.6 生产环境监控指标（Metrics & Alerting）建议

在接入 Prometheus + Grafana + OpenTelemetry 的生产部署中，建议采集以下核心黄金指标：

| 维度 | 建议指标名 | 类型 | 建议告警阈值 |
|---|---|---|---|
| **网关 SSE** | `gateway_sse_lag_events` / `gateway_sse_reconnects_total` | Gauge / Counter | 1 分钟内重连 > 5 次，或 `failed_gateway_events (resolved=false)` > 0 立即 P1 告警 |
| **出站消息** | `outbound_messages_by_status` (`queued`, `unknown`, `failed`) | Gauge / Counter | `unknown` 持续 > 5s 未收敛，或 `queued` 积压 > 500 条触发告警 |
| **账号池健康** | `accounts_by_status` (`online`, `rate_limited`, `suspended`, `session_expired`) | Gauge | `online` 账号占比 < 50% 或出现 `account_terminal` 触发运营补号告警 |
| **Agent 质量** | `agent_runs_total{status,end_reason}` / `agent_turn_duration_ms` | Counter / Histogram | `status=blocked (audit_blocked)` > 0 立即告警；`protocol_errors` 比例 > 10% 告警 |
| **数据库连接池** | `pg_pool_waiting_clients` / `pg_query_duration_ms` | Gauge / Histogram | `waiting_clients > 5` 持续 30s 扩容或排查慢 SQL |

---

## 2. 全量测试用例清单（共 53 项）

### 2.0 后端纯单元测试（`backend/tests/unit.test.ts`，共 12 项，无 DB 依赖毫秒级执行）

| # | 测试用例 | 覆盖需求点 | 核心验证断言 |
|---|---|---|---|
| U1 | `matches every single cell of the exam A1 matrix` | A1 | 穷举验证 6×6 = 36 组账号状态转移组合（含全部 6 组自转移禁用） |
| U2 | `identifies terminal statuses accurately` | A1 | 精确区分 `suspended` / `session_expired` 终态与其余 4 种非终态 |
| U3 | `defines exactly the 4 required tools with JSON Schema required covering all properties` | 2.2 | 验证 4 个固定工具名、合法 JSON Schema 且 `required` 覆盖全部入参 |
| U4 | `parses valid end_turn and tool_use responses` | 2.2 | 校验合法 `end_turn` 与 `tool_use` 块解析 |
| U5 | `rejects all abnormal / malformed / mismatched agent turn responses as BAD_JSON` | 2.2, A5.3 | 覆盖非 2xx、非 JSON、Markdown 代码围栏、前后夹杂文字、数组/字面量、缺 `stop_reason`、0 块/2 块、块类型不匹配、空 `id` 等全部异常 |
| U6 | `validates tool names and schemas strictly (UNKNOWN_TOOL / INVALID_INPUT)` | 2.2, A5.3 | 覆盖未知工具、缺必填字段、多余未知字段、`limit <= 0` / `NaN` / 字符串、空字符串参数及 `limit: 100000` 放行 |
| U7 | `enforces UTF-8 2KB rawResponse cap, 200-char summary cap, and 8KB tool_result cap` | A5.9, 2.3 | 多字节中文 UTF-8 截断不破坏代理对、2KB / 200 字 / 8KB 上限与 `truncated: true` |
| U8 | `sorts steps by index, handles vars/stepVars empty strings, and tracks originating varSources` | B1 | 乱序步骤排序、`vars` `""` 视为未提供、`stepVars` `""` 不修改、多步继承保留最初 `step:N` 来源 |
| U9 | `throws 422 UNRESOLVED_PLACEHOLDER with exact stepIndex & key` | B1, S8 | 精确抛出 `422 UNRESOLVED_PLACEHOLDER` 并附带 `stepIndex` 与 `key` |
| U10 | `hashes and verifies passwords securely with random salts` | A0 | 随机盐 `scrypt` 哈希、错误密码拒绝与损坏哈希容错 |
| U11 | `formats ApiError, JSON parse errors, and 500 errors with uniform error body` | A0, 2.3 | 统一 `{ error: { code, message, requestId, ...extra } }` 与 `x-request-id` 透传 |
| U12 | `formats dates as ISO 8601 UTC strings and returns null when absent` | 2.3 | 时间字段统一 ISO 8601 UTC，无值返回 `null` |

### 2.1 后端真实 PostgreSQL 集成测试（`npm run test:backend`，共 21 项集成测试 + 上述 12 项单元测试 = 33 项）

#### 套件 A：`backend/tests/platform.integration.test.ts`（10 项核心功能）

| # | 测试用例 | 覆盖需求点 | 核心验证断言 |
|---|---|---|---|
| 1 | `A0: refuses to start when DB schema is behind, and migration is idempotent` | A0 | `/api/health` 返回最新 `schemaVersion`；重复执行 `runMigrations` 幂等；回退版本记录后启动直接抛错拒绝启动 |
| 2 | `A0 + B3: viewer gets 403 on writes; refresh rotation & reuse revokes whole session; logout invalidates access token` | A0, B3 | `viewer` 写接口 `403 FORBIDDEN`、读接口 `200`；Refresh 仅走 HttpOnly Cookie；重用旧 Refresh 立即 `401` 且新 Access/Refresh 同步失效；Logout 后原 AccessToken 立即 `401` |
| 3 | `A1: enforces transition matrix, CAS concurrency, and atomic terminal side effects` | A1 | 未知账号 `404`；同状态转移 `409 ILLEGAL_TRANSITION`；并发变更恰好 `200 + 409 CAS_CONFLICT`；进入 `suspended` 原子清退群成员并将排队消息置为 `cancelled (ACCOUNT_TERMINAL)` |
| 4 | `S1 + S2 + S3 + S4 + A2: accepted->sent, duplicate SSE dedup, own echo no agent, rate limit auto-recovery, 504 retry` | S1–S4, A2, A3, B2 | 覆盖 `INVITE_NOT_READY` / `INVITE_EXPIRED` / `NOT_MEMBER_YET`（promote ≤ 2）；`accepted → sent`；双倍重复 SSE 无重复行；己方消息回流不触发 Agent；429 冷却期零网关调用且到期按序发送；504 查证 404 后同 ID 单次重发成功；DB 故障推 `inconsistency` |
| 5 | `B2: leave-all keeps creator when non-creator fails, then succeeds on retry` | B2 | 注入非群主 `leave 500`：其余非群主正常退出、群主保留在群且 Job `failed`；重试后全员退出、`status = left`、`members = []` |
| 6 | `A4 + B4: cursor pagination is stable under concurrent inserts & WS replays missed events via sinceSeq` | A4, B4 | 翻页中途并发插入新消息，复合游标遍历历史页零重复零遗漏；WS 断开期间发生状态变更，重连带 `sinceSeq` 精确补收事件 |
| 7 | `S5: Agent send_message 504 late-delivered + retry same idempotency_key produces 1 gateway message and 1 audit` | S5, A5.7 | 首次发送遇 504 延迟落地，Agent 以相同 `idempotency_key` 重试，网关仅收到 1 条消息、审计仅调用 1 次 |
| 8 | `S6 + A5: handles bad JSON + unknown tool, 3x protocol errors, audit_blocked, and kick_user policy` | S6, A5.2–A5.6 | 坏 JSON（保留 `rawResponse`）+ 未知工具后正常 `finish`；连续 3 次坏 JSON 以 `protocol_errors` 结束；审计 3 次 `500` 进入 `blocked (audit_blocked)`；`autoKickEnabled=false` 返回 `POLICY_DENIED` |
| 9 | `S7 + S8 + B1: sequence preflight 422, concurrent start 201+409, varSources inheritance, and execution` | S7, S8, B1 | 第 3 步未解析占位符返回 `422 (stepIndex=3, key='missingKey')` 且网关零发送；并发启动恰好 `201 + 409`；校验 `default` 与 `step:N` 继承溯源及空串规则 |
| 10 | `C1: downloads mediaUrl to localFilePath and cleans up expired media safely` | C1 | 入站 `mediaUrl` 自动落盘写入 `localFilePath`；超 30 天文件清理后磁盘文件删除且数据库 `localFilePath` 置 `null` 无悬空引用 |

#### 套件 B：`backend/tests/restart.integration.test.ts`（3 项崩溃重启与联动终止）

| # | 测试用例 | 覆盖需求点 | 核心验证断言 |
|---|---|---|---|
| 11 | `catches up gateway events emitted during downtime and resumes an interrupted agent run with same runId` | 总则, A2, A5.8 | Agent 运行第 1 步后停机，停机期间注入新消息；重启后原 Run 以**相同 `runId`** 断点续跑完成且不重复发消息，停机期间消息补拉落库并触发下一次 Run |
| 12 | `B1 restart rescheduling & A2 GROUP_WRITE_FORBIDDEN stops sequence and marks group unreachable` | 总则, B1, A2 | 序列运行中停机过期后重启，仅最早过期步重排为 `NOW() + delaySeconds`、后续步保持 `null` 不突发连发；遇 `GROUP_WRITE_FORBIDDEN` 群变 `unreachable`、序列变 `stopped` |
| 13 | `A3 + A2: resumes interrupted create_group job across restart & handles out-of-order SSE events` | 总则, A3, A2 | 开启网关 SSE 乱序推送，建群中途停机重启，Job 自动复用原 `group_id` 完成拉人与 `admin` 升权并置为 `finished` |

#### 套件 C：`backend/tests/edge-cases.integration.test.ts`（3 项深度协议与调度边界）

| # | 测试用例 | 覆盖需求点 | 核心验证断言 |
|---|---|---|---|
| 14 | `A2: 504 keeps unknown while by-client-id returns 503, then resolves within 2s after recovery` | A2 | `504` 后 `by-client-id` 持续 `503` 期间保持 `unknown` 不误重发；`503` 恢复后 2 秒内收敛为 `sent` |
| 15 | `A5: handles duplicate_tool_use_id, invalid_input, huge_limit, end_turn_direct, slow_timeout, infinite_loop, and autoKickEnabled=true` | A5, 2.2 | 逐一验证重复 `tool_use.id`、缺必填入参、`limit=100000` 截断、`autoKickEnabled=true` 真实踢人、死循环 12 步 `budget_exhausted`、单轮慢响应超时 `TURN_TIMEOUT` |
| 16 | `B1: sequence skips missing role with timestamp and defers rate_limited account without skipping` | B1 | 唯一匹配角色处于 `rate_limited` 时顺延等待不跳过，冷却结束后正常发出；无 `member` 账号的步骤记 `skipped`（带时间戳）并完成序列 |

#### 套件 D：`backend/tests/abnormal-scenarios.integration.test.ts`（5 项全异常与边界故障场景）

| # | 测试用例 | 覆盖需求点 | 核心验证断言 |
|---|---|---|---|
| 17 | `A1: disconnected during rate_limited stays disconnected; terminal from SSE & send skips queued sequence step and ignores duplicate terminal` | A1, B1 | 限流期间手动标记离线后到期**不自动恢复**；网关 `account_status` 重复推终态静默忽略；排队序列步随账号终态自动 `skipped` 并推进下一步；同步发送 `401 SESSION_EXPIRED` 同步进入终态 |
| 18 | `A2: double 504 fails after single retry; SENDER_NOT_IN_GROUP/ACCOUNT_OFFLINE keep statuses; async message_failed handled` | A2 | 连续 2 次 504 丢失后恰发 2 次请求并置为 `failed (NETWORK_TIMEOUT)`；`SENDER_NOT_IN_GROUP`/`ACCOUNT_OFFLINE` 仅失败该条且账号/群状态不变；异步 SSE `message_failed (ACCOUNT_SUSPENDED / GROUP_WRITE_FORBIDDEN)` 正确联动账号终态与群不可写 |
| 19 | `A2 + A3 + 2.3: enforces validation errors (400/422/409) and records JOIN_TIMEOUT when member_joined never arrives` | A2, A3, 2.3 | 建群校验 `400 VALIDATION_ERROR`、`422 ACCOUNT_NOT_ONLINE`；发消息校验 `409 ACCOUNT_NOT_IN_GROUP`、`409 ACCOUNT_UNAVAILABLE`；`member_joined` 永不到达时 Job 失败记 `{ step: 'join:acc-2', code: 'JOIN_TIMEOUT' }` |
| 20 | `A5: coalesces pending trigger messages into next run, cancels run when agentEnabled turned off, and retries audit fail_twice_then_pass` | A5.1, A5.4, A5.10 | Run 进行期间到达的 2 条外部消息合并触发下一次 Run；审计失败 2 次第 3 次通过且不增步数；运行中关闭 `agentEnabled` 在当前步后终止为 `cancelled` |
| 21 | `A5 + C1: wall_clock limit, NO_AVAILABLE_ACCOUNT, kick OWNER_LEFT/NO_PERMISSION/504 recovery, and C1 skips media in running agent group` | A5.2, A5.5, A2, C1 | 活跃耗时触达 `wall_clock` 终止；群无在线账号返回 `NO_AVAILABLE_ACCOUNT`（不计协议错误）；`kick_user` 正确返回 `OWNER_LEFT`、504 查成员列表确认 `kicked: true`；C1 清理过期媒体时跳过存在运行中 Agent Run 的群并在结束后正常清理 |

---

### 2.2 独立场景验证与链路追踪台（`http://127.0.0.1:4004`，共 15 项在线场景）

可通过浏览器点击运行或执行 `curl -X POST http://127.0.0.1:4004/api/run-all` 一键验证并查看完整跨服务报文链路：

1. `A0_HEALTH_RBAC`：健康检查、`schemaVersion` 与 `viewer` 403 只读隔离
2. `B3_REFRESH_REUSE_LOGOUT`：HttpOnly Cookie 轮换、旧 Token 重用整会话吊销、Logout 立即失效
3. `A1_ACCOUNT_CAS`：状态转移矩阵非法拦截与并发 `CAS_CONFLICT`
4. `A3_B2_CREATE_GROUP_FAULTS`：建群容错（`INVITE_NOT_READY` + `INVITE_EXPIRED` + `NOT_MEMBER_YET`）
5. `S1_S2_S3_DELIVERY_DEDUP_ECHO`：`accepted → sent`、双倍 SSE 去重、己方回流不触发 Agent
6. `S4_RATE_LIMIT`：`429 RATE_LIMITED` 冷却期零网关请求与到期自动恢复顺序发送
7. `A2_504_RECOVERY`：`504 NETWORK_TIMEOUT` 查证 404 与同 `clientMsgId` 单次重发
8. `A2_OFFLINE_BACKFILL`：离线账号 1 小时前历史消息乱序补投排序
9. `S5_AGENT_IDEMPOTENCY`：Agent 504 补落地 + 同 `idempotency_key` 重试零重发零重审
10. `S6_AGENT_PROTOCOL_ERRORS`：带围栏坏 JSON + 未知工具容错恢复与 `rawResponse` 留存
11. `A5_AUDIT_REJECT_AND_BLOCK`：`AUDIT_REJECTED` 不消耗幂等键改写重发 + 审计 3 次 500 进入 `blocked`
12. `A5_KICK_POLICY`：`autoKickEnabled` 关闭拒绝（`POLICY_DENIED`）与开启后真实踢人
13. `S7_S8_B1_SEQUENCE`：序列预检 `422 (stepIndex, key)`、并发 `201+409` 与 `varSources` 溯源
14. `B2_LEAVE_ALL`：非群主退群失败保护群主不退，重试全员退出 `status = left`
15. `A4_C1_CURSOR_AND_MEDIA`：并发写入下复合游标稳定分页 + 媒体落盘与 `/api/media` 鉴权预览

---

### 2.3 前端 Playwright 端到端测试（`npm run test:e2e`，共 5 项）

位于 `frontend/e2e/console.spec.ts`：

| # | E2E 用例 | 验证页面与交互路径 |
|---|---|---|
| 1 | `viewer login sees no write buttons` | `viewer` 登录进入账号列表，断言“重连 / 标记离线 / 释放账号”等所有写按钮数量为 0 |
| 2 | `admin login -> open group -> trigger external message -> view agent run steps` | `admin` 登录 → 进入群详情 → 注入外部消息 → 页面实时追加外部消息与 Agent 回复 → 点击运行卡片进入 Agent 详情页核验 `get_recent_messages / send_message / finish` 与 `pass` 徽章 |
| 3 | `sequences page: preflight failure shows stepIndex & key, preflight modal shows varSources and starts run` | 定时序列页缺变量点击预检显示 `UNRESOLVED_PLACEHOLDER` 与 `stepIndex: 1`；补齐变量弹出预检弹窗展示 `default` 来源并成功启动运行 |
| 4 | `B3: concurrent 401 responses trigger exactly ONE /api/auth/refresh request` | 拦截并发发出的 `/api/accounts` 与 `/api/groups` 首次返回 `401`，断言前端单飞合并仅发出 **1 次** `POST /api/auth/refresh` 且两个页面请求自动重试成功 |
| 5 | `A4 + B4: load-older pagination without duplicates & WS reconnect catches up within 3s` | 注入 24 条历史消息并在点击“加载更早”同时并发注入新消息，断言零重复零遗漏；随后模拟浏览器断网（`context.setOffline(true)`）注入离线消息，恢复联网后断言 **3 秒内** 自动补齐显示且仅渲染 1 次 |
