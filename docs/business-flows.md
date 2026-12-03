# 业务规则、状态机流转与接口协议说明

本文档梳理 **Group Relay** 各业务域的核心规则、状态机流转图与边界行为约定。

---

## 1. 权限与登录会话生命周期（A0 / B3）

### 1.1 角色权限（RBAC）
- **`admin`（管理员）**：拥有全部读写权限。
- **`viewer`（只读观察员）**：
  - 前端层面：不渲染任何写操作按钮（账号重连/离线/释放、建群/退群/发消息/开关策略、新建或启动序列）。
  - 后端层面：所有写路由统一挂载 `requireAdmin` 中间件，直接请求一律返回 `403 { error: { code: 'FORBIDDEN', message, requestId } }`。

### 1.2 双 Token 轮换与重用熔断机制
```mermaid
sequenceDiagram
  participant C as 前端 Client
  participant B as 后端 AuthService
  participant DB as PostgreSQL

  C->>B: POST /api/auth/login {username, password}
  B->>DB: 创建 auth_sessions + 初始 refresh_tokens(hash)
  B-->>C: 200 {accessToken (15m)} + Set-Cookie: refresh_token (HttpOnly)

  Note over C,B: AccessToken 过期，多个请求并发遇到 401
  C->>B: 单飞合并仅发 1 次 POST /api/auth/refresh (携带 Cookie)
  B->>DB: FOR UPDATE 锁会话与旧 refresh_token，生成新 token 并标记 replaced_by_id
  B-->>C: 200 {新 accessToken} + Set-Cookie: 新 refresh_token

  Note over C,B: 异常场景：旧 refresh_token 被再次使用（疑似泄漏/重放）
  C->>B: POST /api/auth/refresh (携带已轮换过的旧 Cookie)
  B->>DB: 检测到 replaced_by_id != null → 立即置 auth_sessions.revoked_at = NOW()
  B-->>C: 401 UNAUTHORIZED（此前换出的新 AccessToken 与新 RefreshToken 同步立即作废）
```

---

## 2. 服务账号状态机（A1）

### 2.1 状态流转图
```mermaid
stateDiagram-v2
  [*] --> idle
  idle --> online: connect / transition
  online --> idle: 释放账号 (disconnect)
  online --> disconnected: 标记离线 (disconnect)
  online --> rate_limited: 网关返回 429 RATE_LIMITED
  rate_limited --> online: retryAfterSeconds 到期自动恢复
  rate_limited --> disconnected: 标记离线 (disconnect)
  disconnected --> online: 重连 (connect)
  disconnected --> idle: 释放账号 (disconnect)

  idle --> suspended: 终态
  online --> suspended: 终态
  rate_limited --> suspended: 终态
  disconnected --> suspended: 终态

  idle --> session_expired: 终态
  online --> session_expired: 终态
  rate_limited --> session_expired: 终态
  disconnected --> session_expired: 终态
```

### 2.2 关键业务规则
- **严格转移表校验**：任何不在上表中的转移（含 `online → online` 等同状态转移）在手动 `/api/accounts/:id/transition` 时一律返回 `409 ILLEGAL_TRANSITION`。
- **并发乐观锁（CAS）**：手动变更必填 `expectedFrom`；数据库行锁比对当前状态不符时返回 `409 CAS_CONFLICT`，绝不后写覆盖先写。
- **终态不可逆与幂等重入**：`suspended` 与 `session_expired` 无任何出边；网关事件或错误重复触发同一终态时静默忽略，触发时原子清退所有群成员、取消该账号全部 `queued` 消息（`failCode = ACCOUNT_TERMINAL`）、跳过关联序列步并推送 `account_terminal` 事件。
- **限流冷却保护**：进入 `rate_limited` 期间，该账号的新消息仍可受理落库为 `queued`，但分发器在 `rateLimitedUntil` 到期前绝不向网关发 `send`（避免重置网关限流计时）；若冷却期内已被操作员改为 `disconnected`，到期时 CAS 不做自动恢复。

---

## 3. 消息收发与时间线业务说明（A2 / A4 / C1）

### 3.1 出站消息状态机
```mermaid
stateDiagram-v2
  [*] --> queued: 请求受理先落库
  queued --> accepted: 网关 send 返回 202
  queued --> cancelled: 发送前账号进入终态 (ACCOUNT_TERMINAL)
  queued --> failed: 同步错误 (GROUP_WRITE_FORBIDDEN / SENDER_NOT_IN_GROUP / ACCOUNT_OFFLINE 等)
  queued --> unknown: 网关返回 504 NETWORK_TIMEOUT 或发送途中进程崩溃
  accepted --> sent: 收到 SSE message_sent (更新 msgId 与网关 sentAt)
  accepted --> failed: 收到 SSE message_failed
  unknown --> sent: by-client-id 查到已落地 或 收到 message_sent
  unknown --> accepted: >2.1s 确认 404 后使用同 clientMsgId 单次重发返回 202
  unknown --> failed: 单次重发后仍未发出 (failCode = NETWORK_TIMEOUT)
```

### 3.2 入站消息、回流合并与游标分页
- **己方消息回流合并（S1 / S3）**：网关会将服务账号自己发出的消息作为 `message` 事件推回。系统通过比对 `accounts.platform_user_id` 识别 `isOwn = true`：
  - 若 `message` 事件晚于 `message_sent`：按 `(group_id, msg_id)` 唯一约束自动去重，保持单行记录；
  - 若 `message` 事件因乱序早于 `message_sent`：仅将 `msg_id` 绑定到在途出站行，不提前篡改 `accepted` 状态，待 `message_sent` 到达后再置为 `sent`；
  - **己方消息永远不会触发新的 Agent Run**。
- **复合游标稳定分页（A4）**：`GET /api/groups/:id/messages?before=<cursor>&limit=50` 使用 Base64URL 编码的 `{ sentAt, id }` 复合游标，查询条件 `(sent_at, id) < ($sentAt, $id) ORDER BY sent_at DESC, id DESC`。即使同一毫秒有多条消息、或翻页同时不断有新消息写入，也绝不产生重复或遗漏。
- **媒体文件生命周期（C1）**：带 `mediaUrl` 的入站消息异步拉取字节流存入 `media/<groupId>/<msgId>.<ext>` 并记录 `localFilePath`，支持通过受鉴权的 `GET /api/media/:groupId/:filename` 预览；后台定时清理超过 `MEDIA_RETENTION_DAYS`（默认 30 天）的文件，清理时自动跳过仍有 `running` Agent Run 的群，并在删除文件的同时清空 `local_file_path` 防止悬空引用。

---

## 4. 群生命周期管理（A3 / B2）

### 4.1 异步建群（`POST /api/groups` → `202 { jobId }`）
1. 校验 `creatorAccountId` 与 `memberAccountIds`（至少 1 人、去重、不含群主，且全部 `online`，否则 `400 VALIDATION_ERROR` 或 `422 ACCOUNT_NOT_ONLINE`）。
2. **`create`**：调网关建群，落库 `groups (status = 'active', agentEnabled = false, autoKickEnabled = false)` 并写入群主（`role = 'creator'`）。
3. **`invite`**：申请邀请链接，若 `readyAfterMs > 0` 先等待就绪。
4. **`join:<accountId>`**：逐个成员申请入群：
   - 遇 `409 INVITE_NOT_READY`：按 `readyAfterMs` 等待后重试；
   - 遇 `410 INVITE_EXPIRED`：重新申请邀请链接并重试一次；
   - 遇 `409 ALREADY_MEMBER`：直接视为入群成功并补齐成员表；
   - 返回 `202` 后等待对应 `member_joined` SSE 事件（最长 10 秒，超时记 `{ step: 'join:<id>', code: 'JOIN_TIMEOUT' }`）。
5. **`promote`**：将 `memberAccountIds[0]` 提升为 `admin`（遇 `409 NOT_MEMBER_YET` 等待 300ms 重试一次，总调用次数严格 `<= 2`）。

### 4.2 全员退群（`POST /api/groups/:id/leave-all` → `202 { jobId }`）
- **顺序铁律**：所有非群主账号（`member`、`admin`）先依次退群，**群主最后退**。
- **部分失败保护**：若任一非群主退群失败（如网关 `500`），记入 `errors[]` 并继续让其余非群主退群，但**群主绝不退群**，Job 置为 `failed`，保留失败账号与群主在群内以便后续重试。
- **全部成功**：群主退群后，群状态置为 `left`、`members = []`，停止运行中的序列并通知运行中的 Agent Run 在当前步后取消，最后与网关 `GET /groups/:gid/members` 对账确保一致。

---

## 5. 自动应答 Agent 运行机制（A5）

1. **单活与待处理合并**：`agentEnabled = true` 的活跃群收到非己方消息时写入 `agent_pending_triggers`。若当前无 `running` Run 则立即取出全部待处理消息按 `sentAt` 升序组装触发上下文启动 Run；若已有 `running` Run，新消息留在缓冲池，待当前 Run 结束瞬间合并启动下一次 Run。
2. **工具集与循环上限**：
   - 固定暴露 4 个工具：`get_recent_messages`（`limit` 封顶 50，单条超 500 字截断）、`send_message`、`kick_user`、`finish`，总 `tool_result` 封顶 8KB。
   - **三重硬上限**：最多 **12 步**（`budget_exhausted`）、累计活跃耗时 **60 秒**（`wall_clock`，停机不计）、连续 **3 次协议错误**（`protocol_errors`，任一合法响应清零）；单轮 `/agent/turn` 默认 12 秒超时（`TURN_TIMEOUT`）。
3. **协议错误分类处理**：
   - `BAD_JSON`（非 2xx、非纯正 JSON、含 Markdown 代码围栏、缺字段、块数不为 1） / `DUPLICATE_TOOL_USE_ID` / `TURN_TIMEOUT`：**不追加** assistant 块，追加一条 `role: "user"` 的 `PROTOCOL_ERROR <code>: ...` 文本块，记 `kind = 'protocol_error'` 并保存 2KB 截断的 `rawResponse`。
   - `UNKNOWN_TOOL` / `INVALID_INPUT`：正常追加 assistant `tool_use` 块与 `is_error: true` 的 `tool_result` 块。
4. **内容安全审计（Audit）**：
   - `send_message` 与 `kick_user` 执行前必须调用 `POST /agent/audit`；
   - `verdict === 'fail'` → 不执行工具，返回 `AUDIT_REJECTED`（**不消耗 `idempotency_key`**）；
   - 超时 / 500 / 坏 JSON / 未知 `verdict` → 对同一次调用最多重试 **3 次**（不计步数，耗时计入 60s）；3 次均无明确结论 → Run 置为 `blocked`（`endReason = 'audit_blocked'`），不执行工具并实时推送告警，群详情页醒目红框提示。
5. **策略与幂等**：
   - `kick_user` 要求 `autoKickEnabled = true`（否则直接返回 `POLICY_DENIED`），且仅选用群内 `online` 的 `creator` 或 `admin` 执行。
   - 同一 Run 内相同 `idempotency_key` 的 `send_message`（已通过审计进入发送流程后），后续重试**不再发送、不再审计**，直接返回该消息的最新投递状态。

---

## 6. 定时序列引擎（B1）

- **变量解析与溯源规则**：
  - 初始作用域取自 `vars`（其中空字符串 `""` 视为**未提供**，来源记 `default`）；
  - 按步骤 `index` 升序遍历，`stepVars[index]` 中非空字符串值覆盖当前作用域并延续至后续步骤（来源记 `step:<最初给出该值的步号>`；`stepVars` 中的 `""` 表示**本步不修改**）；
  - 启动前全量预检所有步骤中的 `{key}`，任一未解析立即返回 `422 UNRESOLVED_PLACEHOLDER { stepIndex, key }`，不写库、不发消息。
- **选号与排期规则**：
  - `admin` 角色从群内 `online` 的 `{admin, creator}` 中选（优先 `admin`）；`member` 角色从 `online` 的 `member` 中按 `accountId` 字典序取第一个；
  - 若匹配角色账号处于 `rate_limited`，**不跳过**，自动顺延至限流结束后发送；若无可用或限流中的匹配账号，该步记为 `skipped`（带时间戳）并照常推进下一步；
  - 第 1 步于启动后 `delaySeconds` 触发，第 `n` 步严格在前一步收到 `message_sent`（或跳过时刻）后 `+ delaySeconds` 触发。
