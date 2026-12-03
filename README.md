# Group Relay — 多账号群组消息平台

基于 **Node.js + TypeScript + PostgreSQL 16 + React 18 (Vite)** 实现的多账号群组消息平台后端、操作控制台与模拟外部服务套件。

---

## 目录结构

```text
group-relay/
├── docker-compose.yml            # PostgreSQL 16 容器编排
├── package.json                  # npm workspaces 根脚本
├── .env.example                  # 环境变量示例
├── packages/
│   └── shared/                   # 共享类型定义、账号状态转移矩阵、Agent 工具 Schema
├── services/
│   ├── mock-gateway/             # 模拟外部消息网关（2.1 HTTP + SSE + 故障注入控制端点）
│   ├── mock-agent/               # 模拟外部 Agent 服务（2.2 工具协议 + 审计 + 场景/故障控制）
│   └── llm-agent/                # (C2) 真实 LLM Agent 独立服务（支持 Claude / Gemini，完全兼容 2.2 协议）
├── backend/
│   ├── src/
│   │   ├── db/                   # 幂等迁移、Schema 版本启动门禁、Seed 初始化
│   │   ├── auth/                 # 15m JWT + HttpOnly Refresh Cookie 轮换与重用吊销 + RBAC
│   │   ├── accounts/             # 严格账号状态机、CAS 并发控制、终态原子副作用、限流自动恢复
│   │   ├── gateway/              # 网关 HTTP 客户端与持久化游标 SSE 消费者（含 DB 失败容错）
│   │   ├── messages/             # 预写持久化出站队列、504 恢复、游标分页、C1 媒体下载与清理
│   │   ├── groups/               # 异步建群任务（邀请/入群/升权重试）与 leave-all 生命周期任务
│   │   ├── agent/                # Agent 运行器（跨实例单活锁、待处理合并、审计重试、幂等、重启恢复）
│   │   ├── sequences/            # 定时序列预检、变量继承溯源、并发互斥、延迟排期与重启单步重排
│   │   └── ws/                   # WebSocket 认证握手、全局单调 seq 推送与 sinceSeq 断线补发
│   └── tests/                    # 真实 PostgreSQL 集成测试（覆盖 A0–A5、B1–B4、S1–S8、C1 与重启恢复）
└── frontend/
    ├── src/                      # React 18 + TS 控制台（登录、账号、群详情、Agent 详情、定时序列）
    └── e2e/                      # (C3) Playwright 端到端测试
```

---

## 快速启动

### 1. 环境要求
- Node.js >= 20
- Docker / Docker Compose（用于运行 PostgreSQL 16）

### 2. 安装依赖与启动数据库
```bash
# 安装所有 workspace 依赖
npm install

# 构建共享模块与全部服务
npm run build

# 启动 PostgreSQL 16
npm run db:up

# 执行数据库迁移并写入种子数据（admin/admin, viewer/viewer, acc-1..acc-5, 示例序列）
npm run migrate
npm run seed
```

### 3. 启动全部服务（开发模式）
```bash
npm run dev
```
启动后的默认端口：
- **控制台前端**：http://127.0.0.1:5173
- **后端 API & WS**：http://127.0.0.1:3000（`GET /api/health`、`WS /ws`）
- **模拟消息网关**：http://127.0.0.1:4001
- **模拟 Agent 服务**：http://127.0.0.1:4002

预置控制台账号：
- 管理员：`admin` / `admin`（全部读写权限）
- 只读观察员：`viewer` / `viewer`（仅查看，不显示写按钮且写接口返回 `403 FORBIDDEN`）

### 4. 切换至真实 LLM Agent 服务（C2 选做）
`services/llm-agent` 实现了与 2.2 完全一致的 `POST /agent/turn` 与 `POST /agent/audit` 协议：
```bash
# 使用 Anthropic Claude 或 Google Gemini（任选其一）
LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=sk-ant-... npm run dev:llm-agent
# 或
LLM_PROVIDER=gemini GEMINI_API_KEY=... npm run dev:llm-agent

# 启动后端时指向真实 LLM Agent 服务即可无缝切换
AGENT_URL=http://127.0.0.1:4003 npm run dev:backend
```

---

## 运行自动化测试

确保 PostgreSQL 已启动（`npm run db:up`）且代码已编译（`npm run build`）：

### 后端集成测试（真实 PostgreSQL + Mock Gateway + Mock Agent）
```bash
npm run test:backend
```
测试覆盖：
- **A0 / B3**：迁移幂等、Schema 落后拒绝启动、统一错误结构、`viewer` 403、Refresh Token 轮换、重用检测整会话立即失效、Logout 立即失效。
- **A1**：状态转移矩阵、并发 `CAS_CONFLICT`、终态原子副作用（移出群成员、取消排队消息 `ACCOUNT_TERMINAL`、跳过序列步、推 `account_terminal`）。
- **A2 / A3 / B2 / S1–S4**：`accepted → sent`、重复 SSE 去重、己方消息回流不触发 Agent、`429 RATE_LIMITED` 冷却与自动恢复、`504 NETWORK_TIMEOUT` 查证与单次重发、`INVITE_NOT_READY` / `INVITE_EXPIRED` / `NOT_MEMBER_YET`（promote ≤ 2 次）、SSE 落库异常不断流并推 `inconsistency`、`leave-all` 非群主失败保护群主不退群。
- **A4 / B4**：复合游标 `(sent_at, id)` 分页在并发写入下无重复无遗漏、WS `sinceSeq` 断线补发。
- **A5 / S5–S6**：Agent 工具协议校验、`send_message` 504 补落地 + 同 `idempotency_key` 重试不重发不重审、坏 JSON / 未知工具容错、连续 3 次协议错误终止、审计 3 次失败进入 `blocked` (`audit_blocked`)、`kick_user` 策略校验 (`POLICY_DENIED`)。
- **B1 / S7–S8**：序列预检 `422 UNRESOLVED_PLACEHOLDER (stepIndex, key)`、`vars` / `stepVars` 继承与 `varSources` 溯源、并发启动 `201 + 409 SEQUENCE_ALREADY_RUNNING`。
- **重启恢复与联动**：停机期间网关事件补拉、Agent 运行中断后以原 `runId` 恢复完成且不重发、序列重启后仅重排最早过期步、`GROUP_WRITE_FORBIDDEN` 标记群 `unreachable` 并停止序列。
- **C1**：媒体文件下载落地 `localFilePath` 与超期安全清理（清理后不留悬空路径）。

### Playwright 端到端测试（C3）
```bash
# 首次运行需安装 Chromium
npx playwright install chromium

# 自动启动模拟网关、模拟 Agent、后端与前端并执行端到端测试
npm run test:e2e
```

---

## 核心设计与取舍说明

1. **崩溃重启一致性（总则）**：
   - 出站消息采用 **Write-Ahead 持久化**：调用网关前先以 `queued` 落库，发送前标记 `dispatch_state = 'in_flight'`；若在请求发出后崩溃，重启时归入 `unknown` 并通过 `by-client-id` 查证（等待超过网关 2 秒收敛期后才允许唯一一次重发），杜绝网关已发而库无记录或重复发送。
   - Agent 每次工具调用通过 `agent_tool_executions` 与 `agent_idempotency_keys` 做状态检查点；运行中重启可沿用原 `runId` 与 `messages_history` 恢复，已进入 `executing` 的 `send_message` / `kick_user` 走状态查证而非重放。
   - 账号终态及其全部副作用（清退群成员、取消排队发送、跳过序列步、写 `ws_events`）全部在同一 PostgreSQL 事务中提交，提交后再广播 WS 事件，保证原子性与事件不超前。
2. **多实例安全**：
   - 同一群同时至多一个 `running` 的 Agent run 与序列运行均由 PostgreSQL 部分唯一索引（`WHERE status = 'running'`）在数据库层硬约束，避免内存锁在多实例下的竞态。
3. **前端体验与容错**：
   - API 客户端实现并发 401 **单飞 Refresh**（共享同一个 `inFlightRefresh` Promise，多个并发请求仅发一次 `/api/auth/refresh`）。
   - WS 客户端持久化 `lastSeq`，断线自动重连并携带 `sinceSeq` 补齐事件，前端按 `seq` 去重。
