# Group Relay — 多账号群组消息平台

基于 **Node.js + TypeScript + PostgreSQL 16 + React 18 (Vite)** 实现的多账号群组消息平台后端、操作控制台与模拟外部服务套件。

### 工程文档索引
- **[系统架构设计与高并发一致性细节](docs/architecture.md)**：系统拓扑图、PostgreSQL 21 张核心表与部分唯一/热点索引设计、6 项进程崩溃恢复不变量（Write-Ahead 出站、终态单事务原子副作用、Agent 租约与断点续跑、SSE 双写死信自愈等）及千万级高并发演进方案。
- **[业务规则、状态机流转与接口协议说明](docs/business-flows.md)**：RBAC 与双 Token 重用熔断序列图、服务账号 6 状态机、出站消息投递状态机、建群/`leave-all` 异步任务、Agent 工具循环与审计规则、定时序列变量溯源与选号策略。
- **[日志监控、链路追踪与全量测试用例说明](docs/observability-and-testing.md)**：`x-request-id` 追踪、WS 实时风险告警、网关死信队列（DLQ）、跨服务调用链瀑布台、Prometheus/OTel 生产指标建议，以及全部 **53 项测试用例清单**（后端纯单元 12 项 + 集成与全异常场景 21 项 + 场景验证台 15 项 + Playwright E2E 5 项）。

---

## 一、 快速启动指南

### 1. 环境要求
- **Node.js** >= 20（推荐 20 LTS）
- **Docker / Docker Compose**（用于启动 PostgreSQL 16）

### 2. 首次初始化（仅需执行一次）
```bash
# 1) 安装所有 workspace 依赖
npm install

# 2) 构建共享模块与全部服务（可选，dev 模式直接 tsx 热运行）
npm run build

# 3) 启动 PostgreSQL 16 容器
npm run db:up

# 4) 执行数据库迁移并写入种子数据
npm run migrate
npm run seed
```

### 3. 一键启动全部服务
```bash
npm run dev
```
> 也可以使用独立终端分别启动各服务：`npm run dev:gateway`、`npm run dev:agent`、`npm run dev:backend`、`npm run dev:frontend`。

---

## 二、 访问地址与端口一览

| 服务 | 默认端口 | 访问地址 / 健康检查 | 说明 |
|---|---|---|---|
| **操作控制台前端 (React + Vite)** | `5173` | http://127.0.0.1:5173 | 操作员入口（内置 `/api` 与 `/ws` 反向代理至 `3000`） |
| **场景验证与链路追踪台** | `4004` | http://127.0.0.1:4004 | 独立可视化验证服务，支持一键跑完 15 个核心场景并查看完整跨服务调用链路 |
| **后端 API & WebSocket** | `3000` | http://127.0.0.1:3000/api/health <br> `ws://127.0.0.1:3000/ws` | 核心业务后端（`schemaVersion=2`），启动时自动校验数据库 schema 版本 |
| **模拟消息网关 (2.1)** | `4001` | http://127.0.0.1:4001/health | 模拟外部消息网关（HTTP + SSE + `/admin/*` 演示控制端点） |
| **模拟 Agent 服务 (2.2)** | `4002` | http://127.0.0.1:4002/health | 模拟外部 Agent 与内容审计（支持 `/admin/config` 切换故障场景） |
| **真实 LLM Agent 服务 (C2 选做)** | `4003` | http://127.0.0.1:4003/health | 独立服务（按需启动 `npm run dev:llm-agent`），支持 Claude / Gemini |
| **PostgreSQL 16** | `5432` | `postgres://postgres:postgres@127.0.0.1:5432/group_relay` | 由 `docker-compose.yml` 启动 |

> 环境变量模板见 [.env.example](.env.example)，后端支持 `PORT`、`DATABASE_URL`、`GATEWAY_URL`、`AGENT_URL`、`AGENT_TURN_TIMEOUT_MS`、`MEDIA_DIR`、`MEDIA_RETENTION_DAYS`、`JWT_SECRET`。

---

## 三、 预置测试账号与初始数据

执行 `npm run seed` 后自动预置以下数据（可重复执行，幂等）：

### 1. 控制台登录账号

| 用户名 | 密码 | 角色 | 权限说明 |
|---|---|---|---|
| `admin` | `admin` | `admin` | 全部读写权限（连接/管理账号、建群/退群、发消息、开关 Agent/AutoKick、启动定时序列） |
| `viewer` | `viewer` | `viewer` | **只读权限**：页面不显示任何写操作按钮；直接调用任何写 API 均返回 `403 FORBIDDEN` |

### 2. 预置服务账号（初始 `status = idle`，`platformUserId = null`）
- `acc-1`、`acc-2`、`acc-3`、`acc-4`、`acc-5`

### 3. 预置示例定时序列
- **活动开场通知序列**：
  - 第 1 步（`admin`，延迟 2s）：`{event} 将于 {time} 开始，请提前准备`
  - 第 2 步（`member`，延迟 2s）：`提醒：{event} 的资料已上传到 {location}`

---

## 四、 启动后手动测试演示路径

启动 `npm run dev` 后，按以下步骤可在浏览器 http://127.0.0.1:5173 完整体验全部功能：

1. **权限验证**：先用 `viewer / viewer` 登录，确认账号列表、群详情与序列页均无写操作按钮；退出登录。
2. **账号连接与建群**：用 `admin / admin` 登录 → 在 **账号列表** 点击 `acc-1`、`acc-2`、`acc-3` 的 **重连**（进入 `online`）→ 切换到 **群组与消息**，以 `acc-1` 为群主、`acc-2` 和 `acc-3` 为初始成员点击 **建群**（`acc-2` 自动升为 `admin`）。
3. **实时消息与 Agent 自动应答**：进入群详情，点击 **开启 Agent**，复制页面显示的 `网关群 ID`（形如 `gw_grp_xxx`），在终端向模拟网关注入一条外部用户消息：
   ```bash
   curl -X POST http://127.0.0.1:4001/admin/inject-message \
     -H 'Content-Type: application/json' \
     -d '{"groupId":"<替换为你的网关群ID>","senderPlatformUserId":"ext_demo_1","text":"你好，请问活动几点开始？"}'
   ```
   页面将实时出现该外部消息、Agent 自动调用 `get_recent_messages → send_message → finish` 的回复消息与运行卡片；点击运行 ID 可查看每一步工具调用、入参、审计结论与原始响应体。
4. **模拟审计阻塞 / 协议错误**：可随时切换模拟 Agent 行为后再次注入消息：
   ```bash
   # 模拟审计连续 500 -> 群详情出现醒目 BLOCKED 警告横幅
   curl -X POST http://127.0.0.1:4002/admin/config \
     -H 'Content-Type: application/json' \
     -d '{"scenario":"default","auditMode":"500"}'

   # 模拟坏 JSON + 未知工具后恢复结束 -> 在 Agent 运行详情查看 rawResponse
   curl -X POST http://127.0.0.1:4002/admin/config \
     -H 'Content-Type: application/json' \
     -d '{"scenario":"s6_bad_json_and_unknown_tool","auditMode":"pass"}'

   # 恢复默认行为
   curl -X POST http://127.0.0.1:4002/admin/config \
     -H 'Content-Type: application/json' \
     -d '{"scenario":"default","auditMode":"pass"}'
   ```
5. **定时序列预检与运行**：切换到 **定时序列**，留空部分变量点击 **预检并预览** 可看到 `UNRESOLVED_PLACEHOLDER` 的具体 `stepIndex` 与 `key`；补齐变量（可在 `stepVars` 中覆盖某步变量）后再次预检，弹窗展示每步最终取值与来源（`default` / `step:<index>`），确认启动即可实时观察各步发送进度。

---

## 五、 切换至真实 LLM Agent 服务（C2 选做）

`services/llm-agent` 实现了与 2.2 完全相同的 `POST /agent/turn` 与 `POST /agent/audit` 协议：

```bash
# 方式 A：Anthropic Claude
LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=sk-ant-... npm run dev:llm-agent

# 方式 B：Google Gemini
LLM_PROVIDER=gemini GEMINI_API_KEY=... npm run dev:llm-agent

# 后端只需将 AGENT_URL 指向 4003 即可无缝切换
AGENT_URL=http://127.0.0.1:4003 npm run dev:backend
```

---

## 六、 自动化测试

确保 PostgreSQL 已启动（`npm run db:up`）且已构建（`npm run build`）：

### 1. 后端集成测试（真实 PostgreSQL 16 + Mock Gateway + Mock Agent）
```bash
npm run test:backend
```
包含 5 个测试套件共 **33 项测试**（12 项纯单元测试 + 21 项集成/全异常场景测试，逐条说明见 [docs/observability-and-testing.md](docs/observability-and-testing.md)）：
- `backend/tests/unit.test.ts`（12 项纯单元测试）：无 DB 依赖毫秒级验证 6×6 账号状态全矩阵（36 格）、Agent 4 工具 Schema 与全部非法/围栏/双块 JSON 响应、工具入参边界校验、2KB/200 字/8KB 截断、序列占位符预检与 `varSources`、密码哈希与统一错误中间件。
- `backend/tests/platform.integration.test.ts`（10 项）：覆盖 A0、A1、A2、A3、A4、A5、B1、B2、B3、B4、S1–S8 与 C1。
- `backend/tests/abnormal-scenarios.integration.test.ts`（5 项全异常场景）：覆盖限流中手动离线不自动恢复、SSE/发送错误终态与排队序列步跳过及重复终态幂等、双重 504 单次重发失败、`SENDER_NOT_IN_GROUP`/`ACCOUNT_OFFLINE`、异步 `message_failed`、`JOIN_TIMEOUT` 与 400/422/409 参数校验、Agent 并发待处理合并与 `agentEnabled` 关闭取消、审计 `fail_twice_then_pass`、`wall_clock` 超时、`NO_AVAILABLE_ACCOUNT`、`kick_user` `OWNER_LEFT`/504 恢复、C1 运行中 Agent 保护不删媒体。
- `backend/tests/restart.integration.test.ts`（3 项）：覆盖进程停机事件补拉、Agent 运行中重启以原 `runId` 恢复不重发、建群 Job 重启续跑、SSE 乱序推送、序列重启单步重排与 `GROUP_WRITE_FORBIDDEN` 联动终止。
- `backend/tests/edge-cases.integration.test.ts`（3 项）：覆盖 `504` + `by-client-id` `503` 恢复、Agent `DUPLICATE_TOOL_USE_ID` / `INVALID_INPUT` / `huge_limit` / `autoKickEnabled=true` / `infinite_loop` / `TURN_TIMEOUT`、序列 `rate_limited` 顺延与缺号跳过。

### 2. Playwright 端到端测试（C3）
```bash
# 首次运行需安装 Chromium
npx playwright install chromium

# 运行全部 5 项端到端测试（自动拉起网关、Agent、后端与前端）
npm run test:e2e
```
覆盖：
1. `viewer` 登录只读权限隔离（无写操作按钮）
2. `admin` 登录 → 进群 → 实时接收消息 → 查看 Agent 运行步骤详情
3. 定时序列预检失败（显示 `stepIndex` 与 `key`）→ 补齐变量预检弹窗（展示 `varSources`）→ 启动运行
4. B3 并发 401 自动续期（单飞断言 `/api/auth/refresh` 仅发出 1 次）
5. A4 并发写入下的“加载更早”稳定分页 + B4 模拟网络断线重连 3 秒内自动补齐且无重复

---

## 七、 目录结构与核心设计

```text
group-relay/
├── docker-compose.yml            # PostgreSQL 16
├── package.json                  # npm workspaces 根脚本
├── .env.example                  # 环境变量示例
├── docs/                         # 架构设计、业务状态机、日志监控与全量测试矩阵文档
├── packages/shared/              # 共享类型、账号转移矩阵、Agent 工具 Schema
├── services/
│   ├── mock-gateway/             # 2.1 模拟消息网关（HTTP + SSE + 故障注入 + 链路追踪）
│   ├── mock-agent/               # 2.2 模拟 Agent 服务（工具协议 + 审计 + 场景控制 + 链路追踪）
│   ├── test-workbench/           # 独立全场景验证与跨服务链路追踪台（端口 4004）
│   └── llm-agent/                # C2 真实 LLM Agent 服务（Claude / Gemini）
├── backend/
│   ├── src/
│   │   ├── db/                   # 幂等迁移、Schema 版本启动门禁、Seed
│   │   ├── auth/                 # 15m JWT + HttpOnly Refresh 轮换与重用吊销 + RBAC
│   │   ├── accounts/             # 状态转移矩阵、CAS、终态原子副作用、限流自动恢复
│   │   ├── gateway/              # 网关客户端与持久化游标 SSE 消费者（含 DB 失败容错与重启重放）
│   │   ├── messages/             # Write-Ahead 出站队列、504 恢复、游标分页、C1 媒体下载/预览/清理
│   │   ├── groups/               # 建群异步任务与 leave-all 生命周期任务
│   │   ├── agent/                # Agent 运行器（PG 单活锁、租约心跳、待处理合并、审计重试、幂等、重启恢复）
│   │   ├── sequences/            # 序列预检、变量继承溯源、并发互斥、延迟排期与重启单步重排
│   │   └── ws/                   # WS 认证握手、全局单调 seq 推送与 sinceSeq 断线补发
│   └── tests/                    # 33 项单元测试与真实 PG 集成/异常测试
└── frontend/
    ├── src/                      # React 18 控制台（5 个核心页面 + 单飞 401 续期 + WS 断线补齐）
    └── e2e/                      # 5 项 Playwright E2E 测试
```
