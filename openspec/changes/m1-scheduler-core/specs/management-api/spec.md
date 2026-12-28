## ADDED Requirements

### Requirement: 创建任务与参数校验
系统 SHALL 提供 `POST /v1/tasks`，接受 `provider`、`repo_url`、`ref`、`instruction`、可选 `priority`、可选 `max_attempts`（默认 3），可选 `Idempotency-Key` 头；成功返回 201 与任务快照（含 `id` UUIDv7、状态 `queued`、`version=1`、`instruction_sha256`）。系统 MUST 校验：`provider` 在启用列表（默认 `qoder,claude,codex`）；`repo_url` 为合法 `https://` 或 `ssh://git@` URL 且 host 在 allowlist 内，拒绝 loopback/私网 IP 字面量与非法路径；`ref` 匹配 `^[A-Za-z0-9._/-]{1,200}$`；`instruction` 非空且 ≤64KiB；`max_attempts` 在 1..10；`priority` 在 -100..100；JSON 严格解码拒绝未知字段；请求体超过 1MiB 返回 413。校验失败返回 422 并给出稳定错误码。M1 的 `repo_url` 校验为**输入校验**；实际网络访问控制（DNS 解析到私网、DNS Rebinding、HTTP Redirect、Git URL Rewrite、SSH ProxyCommand、Submodule/LFS、凭据隔离）属 M2 Runtime Sandbox 的强制要求。`instruction` 正文 MUST NOT 出现在任何 API 响应、日志或审计事件中。

#### Scenario: 创建合法任务
- **WHEN** 管理 token 提交满足全部约束的任务定义
- **THEN** 返回 201、任务为 `queued`、`version=1`，且写入创建审计事件（`task_seq=1`，payload 不含 instruction 文本）

#### Scenario: 恶意或越权输入被拒绝
- **WHEN** 提交 localhost/私网地址的 repo_url、不在 allowlist 的 host、含 `../` 的 ref、超过 64KiB 的 instruction、未知 provider、未知 JSON 字段或超 1MiB 请求体
- **THEN** 前四类返回 422、超限返回 413，错误体包含对应错误码，数据库中不产生任务

### Requirement: Idempotency-Key 幂等创建（指纹与保留期）
系统 SHALL 以 `(principal, key)` 持久化幂等记录并与任务创建在同一事务提交：以 canonical JSON（已通过校验的 `provider`、`repo_url`、`ref`、`instruction`、`priority`、`max_attempts`）计算 `request_hash`。同 key 同 hash 的重复请求 MUST 返回同一任务（首次 201，重放 200），数据库只存在一个 Task、不产生 Attempt；同 key 不同 hash MUST 返回 409 `IDEMPOTENCY_CONFLICT`；并发重复请求 MUST 只创建一个任务（`idempotency_keys` 主键冲突回滚后进入查重路径，不盲目重试）。幂等记录保留期默认 24h（`EXECYRA_IDEMPOTENCY_RETENTION` 可配），过期后的相同 key 视为全新请求并创建新任务。

#### Scenario: 响应丢失后重试（RH-007）
- **WHEN** 首次创建已提交但响应丢失，客户端以相同 `Idempotency-Key` 与相同语义请求体重试
- **THEN** 返回 200 与相同任务 ID，数据库中该任务只有一条记录、`attempts` 为空

#### Scenario: 同 key 不同 payload 冲突（RH-007）
- **WHEN** 相同 `Idempotency-Key` 搭配不同的 `provider`、`ref` 或 `instruction`
- **THEN** 返回 409 `IDEMPOTENCY_CONFLICT`，不创建新任务

#### Scenario: 20 个并发重复请求（RH-007）
- **WHEN** 同一 key 同一 payload 的 20 个请求同步并发提交
- **THEN** 只创建一个任务，其余请求返回同一任务的 200 快照

#### Scenario: 幂等记录过期后重新创建
- **WHEN** 幂等记录超过保留期后被清理，客户端再以同一 key 与相同 payload 提交
- **THEN** 视为新请求创建新的任务并返回 201（行为符合文档化保留期语义）

### Requirement: 任务查询、过滤与分页
系统 SHALL 提供 `GET /v1/tasks/{id}`（返回完整任务快照：`id`、`status`、`version`、`provider`、`repo_url`、`ref`、`priority`、`max_attempts`、`instruction_sha256`（不含 instruction 正文）、`next_run_at`、可空 `current_attempt`（含 `id`/`attempt_no`/`status`/`epoch`/`daemon_id`/时间/`error_code`/`termination_result`/`termination_confirmed`/`execution_cleanup_status`；仅任务处于 `leased`/`running`/`cancelling` 时非空，`queued`/`retry_wait`/终态时为 `null`）、可空 `latest_attempt`（按 `attempt_no` 最大的历史 attempt：含 `attempt_no`/`status`/`error_code`/`termination_result`/`termination_confirmed`/`execution_cleanup_status`/`finished_at`）、可空 `lease`（含 `epoch`/`expires_at`/`heartbeat_at`/`owner_daemon_id`）、`cancel_requested_at`、`error_code`、`created_at`、`updated_at`）与 `GET /v1/tasks`（支持 `status`、`provider`、`created_after` 过滤与基于 `(created_at, id)` 的稳定键集分页，排序 `created_at DESC, id DESC`，`limit` 默认 50 上限 200），不存在任务返回 404，非法 UUID/参数返回 422。

#### Scenario: 按状态过滤
- **WHEN** 查询 `GET /v1/tasks?status=running&provider=codex`
- **THEN** 仅返回匹配过滤条件的任务快照，分页游标继续翻页时不重复不遗漏且顺序稳定

#### Scenario: 查询不存在任务
- **WHEN** 请求不存在的任务 ID 或非法 UUID
- **THEN** 分别返回 404 与 422

#### Scenario: 快照暴露执行清理状态
- **WHEN** 查询一个因 `cancel_unconfirmed` 失败的任务快照
- **THEN** `current_attempt` 为 `null`，`latest_attempt.termination_confirmed=false` 且 `latest_attempt.execution_cleanup_status='unknown'`，且快照不包含 instruction 正文

#### Scenario: 重试与终态后快照暴露 latest_attempt（RH-M1-029）
- **WHEN** 任务进入 `retry_wait`、`queued` 或终态后调用 `GET /v1/tasks/{id}`
- **THEN** `current_attempt` 为 `null`、`lease` 为 `null`，`latest_attempt` 指向 `attempt_no` 最大的 Attempt 并包含其状态与清理字段

### Requirement: 取消任务（取消矩阵）
系统 SHALL 提供 `POST /v1/tasks/{id}/cancel` 并执行取消矩阵：`queued` 任务立即转 `cancelled` 返回 200；`retry_wait` 任务直接转 `cancelled` 返回 200；`leased`/`running` 任务写入 `cancel_requested_at` 并 CAS 为 `cancelling` 返回 202（含 attempt 处于 `leased` 尚未 Start 的情形）；`cancelling` 重复请求返回 202 且不改写 `cancel_requested_at`；终态任务返回 200 当前快照不变。取消后任务 MUST 不再被 Claim，`cancelling` 任务不再接受 Start 推进。

#### Scenario: 取消运行中任务（RH-005 服务端）
- **WHEN** 对 `running` 任务调用 cancel，随后再次调用 cancel，并由 FakeDaemon 以 `termination_result=forced` Complete 上报 `outcome=succeeded`
- **THEN** 首次与第二次均返回 202 且 `cancel_requested_at` 不变，最终任务终态为 `cancelled`，`termination_confirmed=true`、`execution_cleanup_status='confirmed'`，审计事件记录原始 outcome 与 termination_result

#### Scenario: 取消排队或重试等待任务
- **WHEN** 对 `queued` 或 `retry_wait` 任务调用 cancel
- **THEN** 返回 200，任务直接为 `cancelled`，不产生新 attempt，后续 Claim 永远不会选中它

#### Scenario: 终态任务的取消请求幂等
- **WHEN** 对 `succeeded`/`failed`/`cancelled` 任务调用 cancel
- **THEN** 返回 200 与当前快照，状态不变

### Requirement: 查询任务事件（游标分页）
系统 SHALL 提供 `GET /v1/tasks/{id}/events?after_seq=&limit=`，按 `task_seq` 升序返回 `task_seq > after_seq` 的事件（默认 `after_seq=0`，`limit` 默认 100、上限 200），包含 `task_seq`、`attempt_id`、`kind`、`payload`（固定安全 Schema，不含 instruction 原文、token、`Authorization`、secret、环境变量或原始 Agent 输出）、`created_at`；不存在任务返回 404。

#### Scenario: 断线后从游标恢复（RH-013 服务端）
- **WHEN** 客户端读到 `task_seq=4` 后中断，再以 `after_seq=4` 重新请求
- **THEN** 返回从 `task_seq=5` 开始的连续事件，无缺口无重复，且最终可读到终态事件

#### Scenario: 事件游标边界
- **WHEN** `after_seq` 大于当前最大 `task_seq`
- **THEN** 返回空数组且状态码 200

#### Scenario: 事件响应不含敏感内容
- **WHEN** 读取包含失败、取消与重试过程的任务事件
- **THEN** 每条事件的 `payload` 仅含固定白名单字段（ID、状态、错误码、终止结果、清理状态、重试与时间字段），不出现 instruction 文本或任何凭据

### Requirement: Bearer Token 认证、角色隔离与凭据安全
系统 SHALL 对所有 `/v1/*` 与 `/internal/*` 请求要求 `Authorization: Bearer <token>`，按 `SHA-256(token)` 对 `api_tokens` 常量时间比对并校验未过期未撤销；`management` 角色仅可访问 `/v1/*`，`daemon` 角色仅可访问 `/internal/*`，越权访问返回 403，缺失或无效 token 返回 401。系统 MUST NOT 在任何日志、错误响应或事件中输出 token 明文或 `Authorization` 头；启动时支持从 `EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN` 与 `EXECYRA_BOOTSTRAP_DAEMON_TOKENS`（`daemon_id:token`）引导写入 token（仅存哈希并绑定 daemon_id）；非本地部署须经 TLS 终结（部署要求记录在 deploy/compose 说明中）。

#### Scenario: 缺 token 与过期 token
- **WHEN** 无 Authorization 头、token 错误或已过期/撤销
- **THEN** 返回 401，数据库不产生任何副作用

#### Scenario: 角色越权访问
- **WHEN** daemon token 访问 `/v1/tasks` 或 management token 访问 `/internal/claims`
- **THEN** 返回 403

#### Scenario: Token 不进入日志
- **WHEN** 以任意 token 发起一次成功与一次失败请求后检查服务端日志输出
- **THEN** 日志中不出现 token 明文或完整 `Authorization` 值

### Requirement: Daemon 列表查询
系统 SHALL 提供 `GET /v1/daemons` 返回已注册 Daemon 的 `id`、`version`、`capabilities`、`status`（`active|draining|quarantined`）、`current_incarnation_id`、`registered_at`、`last_seen_at`，按 `last_seen_at DESC` 排序，反映注册、Claim 与 Heartbeat 更新后的最新状态。

#### Scenario: 查询 Daemon 状态
- **WHEN** FakeDaemon 完成注册与一次 Claim 后调用 `GET /v1/daemons`
- **THEN** 返回包含该 daemon_id 的条目，`current_incarnation_id` 等于其注册值，`last_seen_at` 非空且 `status` 为合法枚举值
