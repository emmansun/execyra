## Context

仓库 `execyra` 目前只有两份规格文档（《RunHarbor Agent Execution Engine 设计文档 v0.1》《RunHarbor 测试与验收计划 v0.1》）与 OpenSpec 骨架，没有代码。本 change 是 4 个里程碑 change 中的第一个（M1，单工程师约 26–39 人日），负责把设计文档 §3/§4/§7（部分）与测试计划的 INV-01..07、RH-002/003/004/006/007/009/010/011/013 与新增 RH-M1-015..030 落成可编译、可测试、可竞争验证的服务端核心。

本版已吸收四轮评审的全部意见：
- **M1 Spec Review**：`claim_requests` 幂等模型与请求指纹、Fencing Epoch 上移到 Task 行、取消矩阵与"未确认终止"出口、逻辑所有权与物理执行保证分离、退避档位与失败分类矩阵、Daemon 身份/incarnation/draining、事件分配与去重契约、配额对账与迁移纪律。
- **M1 Design Review（第二轮）**：Attempt 增加 `leased` 状态并修正 D3/D4 的允许状态；受认证的 Daemon incarnation 注册与所有权校验；`quota_reservations` 持久化实际预占作用域；全局锁顺序与 `clock_timestamp()` 事务时间语义；Lease Token 的 `key_version`；Complete 重放返回原始提交结果；审计事件固定安全 payload Schema；`termination_confirmed`/`execution_cleanup_status` 与 Task 终态分离；新增 RH-M1-020..025。
- **M1 Design Review（第三轮）**：Register 与 Claim 通过 Daemon 行锁串行化并在提交前复验 incarnation（D3/D4/D12/D17）；Quota `in_use > limit` 合法且数据库为运行时权威，降低 limit 仅拒绝新准入（D2/D7/D16）；Complete 重放仅在存在已提交原始结果（`result_fingerprint IS NOT NULL`）时重放，Reconciler 产生的 `lease_expired` 返回 409 `STALE_LEASE`（D6/D11）；`current_attempt_id` 在 Task 非活跃状态同事务清空并新增 `latest_attempt`（D1/D2/D6/D11）；补齐 FK/唯一约束、密钥轮换窗口语义、单次 `clock_timestamp()` 采样、清理确认语义与迁移恢复方案；新增 RH-M1-026..030。
- **M1 Design Review（第四轮 Implementation Readiness）**：Claim 在取得任何表行锁之前对 `(daemon_id, request_id)` 获取事务级 advisory lock 并提前查询 `claim_requests` 进入重放矩阵（主键唯一约束仍为最终保护）；已终结的幂等 Complete Replay 仍按原 incarnation 契约处理，新 incarnation 不继承旧 attempt token，历史结果恢复走管理面只读快照；`VerifyQuotaInvariants` 在 `REPEATABLE READ READ ONLY` 一致性快照中执行；实现按 6 个批次分批推进（见 Implementation Batches）。

文档职责：规范性要求（MUST/SHALL 与 WHEN/THEN 场景）以 `specs/*` 为准；本文件记录架构决策、数据模型、事务边界与锁顺序、安全模型、技术取舍与风险，供实现与后续里程碑引用。

命名决策：仓库与文档代号统一为 `execyra`——Go module `github.com/emmansun/execyra`，二进制 `execyra-api` / `execyrad` / `execyra`；设计文档中的 `runharbor*` 命令示例在验收文档阶段同步改名。

技术选型（已确认）：Go 1.26、`pgx/v5` + `pgxpool` + `sqlc`、`goose` 迁移（embed）、`net/http` 标准库路由（Go 1.22+ 方法+模式）、`log/slog`(JSON)、`prometheus/client_golang`、`testcontainers-go`、`google/uuid`（UUIDv7）、`cobra`（M3 接线）。

## Consistency and Execution Guarantees（规范性契约）

以下条目是本项目所有后续里程碑都必须遵守的契约，M1 在其范围内全部成立：

- Execyra 使用 PostgreSQL 作为任务与执行所有权的唯一权威来源。
- 每个 Task 任一时刻至多有一个当前权威 Attempt 与 Lease；逻辑所有权由 `tasks.current_attempt_id + tasks.fencing_epoch + leases` 联合定义。**"至多一个权威 Lease"（M1 验证目标）与"至多一个运行中的 Agent 进程"（M2 验证目标）是两个不同的保证，M1 只承诺前者。**
- 成功的 Claim 原子地确立 Attempt 身份（初始 `leased`）、fencing epoch、Lease 所有权与配额预占（`quota_reservations`）。
- 所有所有权敏感的状态转换均使用事务内 CAS 校验，签名有效（HMAC 通过）仅是必要条件，绝不单独构成授权。
- Claim 请求在 `(daemon_id, request_id)` 命名空间内幂等；重放一个已过期/已重分配的请求永远不会创建新 Attempt、不会延长 TTL、不会恢复所有权；重放已取消的任务不授予启动执行授权。
- `tasks.current_attempt_id` 仅在 Task 处于 `leased`、`running`、`cancelling` 时指向当前 Attempt；Task 进入 `queued`、`retry_wait` 或任何终态时 MUST 在释放 Lease 的同一事务内置为 NULL；历史 Attempt 保留在 `attempts` 表。
- Lease 过期只撤销**逻辑执行权威**，不证明物理进程已终止。Execyra 不承诺恰好一次物理执行，也不承诺外部副作用恰好一次。
- 执行清理状态独立于 Task 终态持久化（`attempts.termination_confirmed` 与 `attempts.execution_cleanup_status`）；任务进入 `failed(cancel_unconfirmed)` 等终态时不得被解释为执行环境已安全清理。
- 物理执行隔离（每 Attempt 独立环境、无共享可写工作区、Lease 失效即终止进程树、受限外部凭据、禁止自动 push/merge、复用执行资源前验证清理）是 M2 的强制实现要求；若未来任务存在非幂等外部副作用，自动重试必须先具备显式安全策略或对账机制。
- 重试策略有界、感知失败分类，并尊重取消意图；事务冲突重试的是**事务**而非 Task Attempt，HTTP 响应丢失重放的是**幂等请求**而非 Task Attempt。
- 所有权威状态转换与其对应审计事件在同一个数据库事务内提交；审计事件仅记录固定 Schema 的必要标识/状态/错误码/时间，不含敏感输入。
- 所有修改型事务遵循 D17 定义的全局锁顺序；Daemon incarnation 与状态在持有 Daemon 行锁后于提交前复验（不在认证中间件中一次性判定）；同一事务内的过期判定与 TTL 计算复用取得行锁后单次采样的数据库 `clock_timestamp()`（`decision_time`）。

## Goals / Non-Goals

**Goals:**

- 全量表结构一次到位（含 `claim_requests`、`quota_reservations`、Task 行 `fencing_epoch`/`version`、Attempt 的 `leased` 状态/`key_version`/清理状态列、`daemons.current_incarnation_id`/`draining` 状态、M2/M3 会用到的列），避免后续迁移返工。
- 在 PostgreSQL 事务内保证 INV-01..05、INV-02 配额原子性、INV-07 的"无法确认清理必须显式标记"（`failed(cancel_unconfirmed)` 且 `termination_confirmed=false`）。
- 管理面与内部面 HTTP 契约的 M1 子集可被 FakeDaemon 完整驱动，能独立跑通 RH-002/004/006/007/009/010/011/013 服务端部分与 RH-M1-015..030，以及 RH-003 的服务端回收。
- 测试夹具（FakeDaemon、可注入 Clock、testcontainers 夹具、多进程竞争 harness）与实现同批交付。

**Non-Goals:**

- `execyrad` 进程执行、worktree、进程组终止、孤儿清理、物理隔离保证（M2）。
- Daemon 事件上传实现与 spool/redaction（M2）；本 change 只定义 `events` 表、服务端状态审计事件、`GET /v1/tasks/{id}/events` 读取，并在 D13 冻结 M2 事件上传契约。
- Provider Adapter、CLI 子命令（M3）。
- 指标暴露、故障注入套件、E2E CVE Demo（M4）。
- 多 API 实例水平扩展调优、基于 OIDC 的管理认证（首版 Bearer Token 表足够）。
- 实际 Git 网络访问的运行时 SSRF 防护（DNS 解析、DNS Rebinding、Redirect、URL Rewrite、SSH ProxyCommand、submodule/LFS、凭据隔离）——属 M2 Runtime Sandbox；M1 只做输入校验（D9）。
- 可裁剪项（若 3 周死线固定）：`GET /v1/daemons`、Daemon draining 生命周期（注册端点不可裁剪）、事件上传、高级分页见 Risks。

## Decisions

### D1 Task/Attempt 状态机、取消矩阵与线性化（`internal/task`）

- Task 状态：`queued`、`leased`、`running`、`retry_wait`、`cancelling`、`succeeded`、`failed`、`cancelled`。
- Attempt 状态：`leased`、`running`、`succeeded`、`failed`、`cancelled`、`lease_expired`。Attempt 状态独立于 Task 状态管理，不简单复制 Task 状态。
- Attempt 合法转移与各操作允许状态：
  | 操作 | 允许的 attempt 状态 | 结果 |
  |---|---|---|
  | Claim | —（创建新 attempt） | 新 attempt 状态 = `leased` |
  | Heartbeat | `leased`、`running` | 状态不变，仅续租 |
  | Start | `leased` | → `running` |
  | Complete（无取消意图） | `running`；任务有取消意图时允许 `leased` | → `succeeded`/`failed`（`outcome=cancelled` 落为 `failed(error_code=cancelled)`）；`failed` 可重试且有剩余次数 → Task `retry_wait` |
  | Cancel acknowledgment（任务 `cancelling` 上的 Complete） | `leased`、`running` | → `cancelled` 或 `failed(kill_failed)` |
  | Reconciler | `leased`、`running` | → `lease_expired` |
- Task 合法转移：
  - `queued → leased`（Claim）、`leased → running`（Start）、`queued → cancelled`（queued 上的 cancel）。
  - `leased|running → succeeded|failed|retry_wait|cancelling`；`retry_wait → cancelled`（cancel）；`retry_wait → queued`（Reconciler 到期提升）；`cancelling → cancelled`（Daemon 确认终止）或 `cancelling → failed(error_code=cancel_unconfirmed)`（Lease 过期、终止未确认，D6）。
- **取消矩阵**（`POST /v1/tasks/{id}/cancel` 与管理面语义统一）：
  | 当前状态 | 行为 | HTTP |
  |---|---|---|
  | queued | 直接 → cancelled | 200 |
  | retry_wait | 直接 → cancelled（不产生新 attempt） | 200 |
  | leased | 写 `cancel_requested_at`，→ cancelling，撤销后续 Start 授权 | 202 |
  | running | 写 `cancel_requested_at`，→ cancelling，Daemon 通过 Heartbeat 获知后终止进程 | 202 |
  | cancelling | 幂等 no-op（不改写 `cancel_requested_at`） | 202 |
  | succeeded/failed/cancelled | 保持终态不变，返回当前快照 | 200 |
- **取消后不再推进执行**：`cancelling` 状态上 Start 返回 409 `CANCELLATION_REQUESTED`；`cancelling` 上 Complete（attempt 允许 `leased` 或 `running`）必须携带 `termination_result`（`graceful|forced|already_exited|kill_failed`），缺失返回 422 `TERMINATION_RESULT_REQUIRED`。
- **Complete 结果裁决与线性化**：取消意图与 Complete 竞争时，以**首先提交的事务**为线性化点；一旦取消意图已提交（Task 处于 `cancelling` 或带 `cancel_requested_at`），后到的 Complete 的上报 outcome 不得覆盖取消意图：
  - `termination_result` ∈ {`graceful`,`forced`} → Task/attempt `cancelled`，`termination_confirmed=true`，`execution_cleanup_status='confirmed'`；
  - `termination_result = already_exited` → Task/attempt `cancelled`，`termination_confirmed=true`，`execution_cleanup_status='not_required'`；
  - `termination_result = kill_failed` → Task/attempt `failed(error_code=kill_failed)`，`termination_confirmed=false`，`execution_cleanup_status='failed'`，服务端同时将对应 Daemon 置为 `quarantined`。
  - 无取消意图的正常 Complete：`outcome=succeeded|cancelled` 或 `failed` 且非 `kill_failed` → `termination_confirmed=true`、`execution_cleanup_status='confirmed'`（若 attempt 从未 Start 则 `'not_required'`）；`outcome=failed` 且可重试且有剩余次数 → Task `retry_wait` 并写入 `attempts.committed_task_status='retry_wait'`。无取消意图时 `outcome=cancelled` 因 D1 无 `running → cancelled` 转移而落为 `failed(error_code=cancelled)`（`error_code` 可由上报值覆盖），不得进入 `cancelled`。
- **`current_attempt_id` 生命周期**：`tasks.current_attempt_id` 仅在 Task 为 `leased`、`running`、`cancelling` 时指向当前 Attempt；`queued`、`retry_wait`、`succeeded`、`failed`、`cancelled` 一律为 NULL。每次释放 Lease（Complete 终结、Complete 进入 `retry_wait`、Reconciler 回收）MUST 在同一事务内同时 `DELETE FROM leases` 与 `UPDATE tasks SET current_attempt_id = NULL`；历史 Attempt 始终保留在 `attempts`，由快照的 `latest_attempt` 暴露。
- `tasks.version bigint` 每次状态变更 +1，用于快照版本与乐观并发诊断；所有转换在事务内用 `UPDATE tasks ... WHERE id=$1 AND status=$expected AND version=$expectedVersion` CAS，影响 0 行即冲突。
- 第一版不单设 `failed_attempt` Task 状态：失败决策与 `retry_wait`/`failed` 写在同一个 complete 事务里；`retry_wait → queued` 由 Reconciler 到期 CAS 完成，Claim 只选 `queued`。
- 审计：每个 Task 在 `tasks.event_seq` 上维护计数器；每次状态转换在同一事务（此时已持有或即将更新 Task 行锁）内 `UPDATE tasks SET event_seq=event_seq+1 RETURNING event_seq` 拿 `task_seq` 并写事件。禁止 `MAX(task_seq)+1` 无串行化取号。

### D2 Schema（全部建在 M1）

- `tasks`: `id uuid PK (UUIDv7)`, `provider text`, `repo_url text`, `ref text`, `instruction text`（≤64KiB）, `instruction_sha256 bytea`, `status text`, `priority int default 0`, `max_attempts int default 3`, `next_run_at timestamptz default now()`, `current_attempt_id uuid null`, `fencing_epoch bigint not null default 0`, `version bigint not null default 1`, `cancel_requested_at timestamptz null`, `error_code text null`, `event_seq bigint not null default 0`, `created_at`, `updated_at`。索引：`(status, next_run_at, priority DESC, created_at ASC) WHERE status='queued'`、`(provider, created_at)`、`(created_at)`。
- `attempts`: `id uuid PK`, `task_id`, `attempt_no int`, `daemon_id text`, `incarnation_id uuid`, `lease_token_hash bytea`, `lease_key_version int not null`, `fence_epoch bigint`, `status text CHECK IN ('leased','running','succeeded','failed','cancelled','lease_expired')`, `started_at`, `finished_at`, `exit_code int null`, `error_code text null`, `termination_result text null`, `termination_confirmed boolean not null default false`, `execution_cleanup_status text not null default 'unknown' CHECK IN ('not_required','confirmed','unknown','failed')`, `result_fingerprint bytea null`, `committed_task_status text null`, `created_at`。唯一 `(task_id, attempt_no)`。`committed_task_status` 与各结果列共同支撑 Complete 幂等重放返回原始提交结果（D11）。
- `claim_requests`: `(daemon_id, request_id) PK`, `request_hash bytea`, `incarnation_id uuid`, `task_id uuid`, `attempt_id uuid`, `fencing_epoch bigint`, `created_at`。仅在成功领取任务的同一事务内插入；204 无任务不留下记录。用于响应丢失/并发重放与参数冲突检测（D3）。
- `leases`: `task_id uuid PK REFERENCES tasks(id)`（每 Task 至多一行 = 至多一个有效所有权，INV-01）, `attempt_id uuid NOT NULL UNIQUE REFERENCES attempts(id)`（一个 Attempt 至多关联一行 Lease）, `owner_daemon_id`, `epoch bigint`, `token_hash bytea`, `key_version int not null`, `expires_at timestamptz`, `heartbeat_at timestamptz`。
- `quota_reservations`: `attempt_id uuid REFERENCES attempts(id)`, `scope_key text REFERENCES quotas(scope_key) ON DELETE RESTRICT`, `created_at timestamptz`，`PRIMARY KEY (attempt_id, scope_key)`，索引 `(scope_key)`。**配额预占凭证**：记录本次 Claim 实际预占的作用域快照，释放严格按此表回减（D7）；外键保证引用的 Attempt 与 Quota 行存在，被预占引用的 Quota 行不可删除。
- `events`: `id bigserial PK`, `task_id`, `attempt_id null`, `task_seq bigint`, `daemon_seq bigint null`, `kind text`, `payload jsonb not null`（固定安全 Schema，D13）, `created_at`。唯一 `(task_id, task_seq)`；部分唯一 `(attempt_id, daemon_seq) WHERE daemon_seq IS NOT NULL`。
- `daemons`: `id text PK`（凭证绑定的稳定身份）, `version text`, `capabilities jsonb`, `current_incarnation_id uuid null`（仅由受认证注册操作更新，D12）, `status text default 'active' CHECK IN ('active','draining','quarantined')`, `last_seen_at`, `registered_at timestamptz null`, `created_at`。
- `quotas`: `scope_key text PK`, `limit int NOT NULL CHECK (limit >= 0)`, `in_use int not null default 0 CHECK (in_use >= 0)`。**不设 `in_use <= limit` 约束**：`limit` 是新任务准入限制而非历史预占必须立即满足的硬约束，允许 `in_use > limit`（D7）。`scope_key` 约定 `global` 与 `provider:<name>`。
- `idempotency_keys`: `(principal, key) PK`, `request_hash bytea`, `task_id uuid`, `created_at`, `expires_at`（默认 TTL 24h，可配 `EXECYRA_IDEMPOTENCY_RETENTION`）。
- `api_tokens`: `id uuid PK`, `principal text`, `role text CHECK IN ('management','daemon')`, `daemon_id text null`（daemon 角色必填，创建/引导时与 `principal` 绑定）, `token_hash bytea UNIQUE`, `expires_at`, `revoked_at`, `created_at`。部分唯一索引 `(principal, role, daemon_id) NULLS NOT DISTINCT WHERE revoked_at IS NULL`（每个身份至多一个活跃 token；`token_hash` 唯一保留历史哈希用于轮换复用）。

### D3 Claim 幂等、请求指纹、确定性 Token 与事务错误分类（P0-1）

- Claim 请求体：`{request_id, incarnation_id, capabilities, version, providers, available_slots}`；`daemon_id` **不由调用方传入断言**，由认证中间件从凭据派生（D12）；若请求体带 `daemon_id` 且与认证身份不一致 → 403 `DAEMON_IDENTITY_MISMATCH`。Claim 前必须已通过 `POST /internal/daemons/register` 建立当前 incarnation（D12），否则 409 `DAEMON_NOT_REGISTERED` / `STALE_INCARNATION`。
- **请求指纹** `request_hash = SHA-256(canonicalJSON({incarnation_id, providers(排序去重), available_slots, capabilities(键排序规范化), version}))`，不含 `request_id`。相同 `request_id` 不同 `request_hash` → 409 `CLAIM_REQUEST_CONFLICT`。
- **唯一命名空间**：`(daemon_id, request_id)`；事务内插入 `claim_requests` 与领取任务、创建 attempt（`leased`）、插入 lease（纯 INSERT 新行）、写 `quota_reservations`、更新配额、更新 task 原子完成。并发同 `(daemon_id, request_id)` 由主键唯一冲突串行化：败者回滚后按重放路径查询。
- **幂等判定前置与 advisory lock（第四轮 P0，实现阶段）**：Claim 在取得任何表行锁**之前**先对 `(daemon_id, request_id)` 获取事务级 advisory lock（`pg_advisory_xact_lock(hashtextextended(daemon_id || ':' || request_id, 0))`，随事务提交/回滚自动释放；仅 Claim 路径使用且先于所有表行锁，不与 D17 行锁顺序成环），随后查询 `claim_requests`：已存在 → 直接进入重放矩阵（只读：不锁 Task、不选任务、不建 attempt、不预占配额、不写事件）；不存在 → 执行正常 Claim 事务，`claim_requests` 仍在事务末尾插入。提前判定**不能替代**主键唯一约束：任何残余并发冲突（`23505`，如未使用 advisory lock 的实现路径）仍按“回滚后进入重放矩阵”处理。
- **incarnation 复验与线性化（第三轮 P0）**：Claim 事务在提交前 MUST 持有 Daemon 行锁（`SELECT ... FROM daemons WHERE id=$1 FOR UPDATE`，按 D17 位于 Quota 之后）并复验 `current_incarnation_id = request.incarnation_id` 且 `status='active'`；不满足则**回滚整个 Claim 事务**（不创建 attempt/lease/`quota_reservations`/`claim_requests`，不更新 Task），返回 409 `STALE_INCARNATION` / `DAEMON_DRAINING` / `DAEMON_QUARANTINED`。`POST /internal/daemons/register` 同样锁定该 Daemon 行，二者以 Daemon 行锁 + 提交顺序线性化：Register 先提交 → 在途 Claim 复验失败回滚；Claim 先提交 → 该 Claim 发生在新注册之前（其 Lease 随后因 incarnation 变更对旧进程失效，等待 TTL 回收）。不得只在认证中间件检查一次 incarnation。
- **重放矩阵**（命中 `claim_requests` 后加载 attempt/lease/task 判定；重放不修任何状态、不写事件、不延长 TTL、不递增 epoch、不增加配额、不创建新 attempt）：
  | 情况 | 响应 |
  |---|---|
  | request_hash 不一致 | 409 `CLAIM_REQUEST_CONFLICT` |
  | attempt 状态 ∈ {`leased`, `running`} 且 lease 行归属该 attempt、`task.current_attempt_id=attempt.id`、`task.fencing_epoch=epoch`、`lease.expires_at > clock_timestamp()`，且任务不处于 `cancelling`、无 `cancel_requested_at` | 200，返回**完全相同**的 Lease（task_id/attempt_id/epoch/expires_at，不延长 TTL），token 按 lease 记录的 `key_version` 重算（该版本 secret 已不可用 → 409 `CLAIM_REPLAY_UNAVAILABLE`） |
  | 同上条件但任务处于 `cancelling` 或带 `cancel_requested_at` | 200，返回相同 Lease 字段并附 `cancel_requested=true`、`task_status='cancelling'`；**不授予启动执行授权**（Start 必被 409 `CANCELLATION_REQUESTED` 拒绝，Complete 必须带 `termination_result`），仅允许 Daemon 上报终止确认 |
  | attempt 已终结（`succeeded|failed|cancelled|lease_expired`） | 409 `CLAIM_SETTLED`，details 携带原 `task_id`、`attempt_id`、`attempt_status`、`task_status`、`error_code`；**绝不签发新 Lease** |
  | attempt 仍活跃（`leased|running`）但 lease 已过期/已被回收/已重分配给其他 attempt（含新 epoch），或当前 incarnation 已非该 attempt 的 incarnation | 409 `CLAIM_EXPIRED`，details 携带原 attempt/task 元数据；**绝不签发新 Lease，绝不创建新 Attempt** |
  | 无记录 | 走正常 Claim 事务；无任务/配额不足/无匹配 provider/`available_slots=0` → 204 且不插入 `claim_requests`（204 短路前仍只读校验 Daemon 身份/状态：未注册或 `current_incarnation_id IS NULL` → 409 `DAEMON_NOT_REGISTERED`、失效 incarnation → 409 `STALE_INCARNATION`、`draining`/`quarantined` → 409 `DAEMON_DRAINING`/`DAEMON_QUARANTINED`） |
- **历史重放与密钥生命周期**：只有仍活跃（`leased|running`）且命中成功条件的请求才需要重算 token（密钥不可用 → 409 `CLAIM_REPLAY_UNAVAILABLE`）；已终结/已过期的历史请求在密钥移除后仍可重放并返回 409 `CLAIM_SETTLED`/`CLAIM_EXPIRED`，不签发 token、不恢复所有权（RH-M1-030）。
- **Token 派生（含 key_version）**：`token = "k" || key_version || "." || base64url(HMAC-SHA256(secret[key_version], "v2|" || key_version || "|" || task_id || "|" || attempt_id || "|" || daemon_id || "|" || epoch))`，绑定 key_version、task_id、attempt_id、daemon_id、fencing_epoch；`leases.key_version` 与 `attempts.lease_key_version` 记录签发版本；DB 在 `leases.token_hash` 与 `attempts.lease_token_hash` 只存 `SHA-256(token)`。校验时按记录中的 `key_version` 选择密钥并用常量时间比较，绝不靠试错多个 secret 猜测版本。
- **密钥轮换规则**：`EXECYRA_LEASE_KEY_VERSION` 指定当前版本（默认 1），`EXECYRA_LEASE_SECRET` 为该版本密钥，`EXECYRA_LEASE_SECRET_PREVIOUS` 与 `EXECYRA_LEASE_PREVIOUS_KEY_VERSION`（默认 `current-1`）保留上一版本；所有 API 实例必须使用相同的密钥与版本号；**轮换窗口 MUST 覆盖所有仍有效且以旧 key_version 签发的 Lease**（其 token 可能被重放或用于续租），旧密钥在仍存在此类有效 lease 时不得移除；`claim_requests` 记录在 M1 永久保留（用于冲突检测与终态元数据），**历史已终结/已过期的 Claim 重放不要求保留旧密钥**：密钥移除后仍按重放矩阵返回 409 `CLAIM_SETTLED` / `CLAIM_EXPIRED`，不重新签发 token、不恢复所有权；有效 Lease 不因轮换失效（校验按 lease 记录的 `key_version` 进行）。启动自检 `VerifyLeaseKeyInvariants`：存在引用未配置 `key_version` 的有效 lease 时拒绝启动（fail fast）。
- **HMAC 不是授权**：HMAC 校验只用于确保 token 未被伪造/未被跨 attempt 复用；任何授权判定必须同时通过 D4 的权威 Lease 行与 Task 状态检查，签名有效的过期 token 一律 409 `STALE_LEASE`。
- **事务冲突与错误分类（按 SQLSTATE）**：
  - `40001`（serialization_failure）与 `40P01`（deadlock_detected）：服务端**重试整个事务**（有界，最多 3 次，指数小退避），绝不因此创建新 attempt 或重复扣减配额；耗尽返回 503 `TX_CONFLICT_RETRY_EXHAUSTED`，由 Daemon 以同一 `request_id` 重试请求（命中幂等路径）。
  - `23505`（unique_violation）**不统一重试**，按约束分类：
    - `claim_requests` 主键冲突 → 回滚后进入重放矩阵；
    - `idempotency_keys` 主键冲突 → 回滚后进入幂等创建查重（200 或 409）；
    - `attempts(task_id, attempt_no)`、`events(task_id, task_seq)`、`leases` 主键、`quota_reservations` 主键冲突 → 视为实现缺陷信号，回滚并返回 500 `INTERNAL`，不盲目重试。
- HTTP 响应丢失同理只触发请求重放，不触发任务重试。

### D4 Task 级 Fencing Epoch 与所有权 CAS（P0-2）

- 权威 epoch 存于 `tasks.fencing_epoch`（初始 0）。Claim 事务内在已锁定的 Task 行上 `UPDATE tasks SET fencing_epoch = fencing_epoch + 1 RETURNING fencing_epoch`，新 attempt 的 `attempts.fence_epoch` 与 `leases.epoch` 均取该返回值。单调性由 Task 行锁 + 行内自增强制保证（**不再**从 `attempts MAX()` 推算；delete lease 不会回退 epoch）。
- 不变量：同一 Task 的 epoch 严格递增；任何新 Claim 必须产生大于所有历史值的 epoch。
- 所有权 CAS 条件（Heartbeat/Start/Complete 统一校验，任一不满足 → 所有权类错误 409）：
  1. `attempts.id = path.id`，且 `attempts.status` 属于该操作允许集合（D1 表：Heartbeat 允许 `leased|running`；Start 要求 `leased`，已在 `running` 的同一 attempt 幂等 200；Complete 允许 `running`，任务有取消意图时允许 `leased`）
  2. `tasks.current_attempt_id = attempts.id`
  3. `tasks.fencing_epoch = request.epoch`
  4. `leases.task_id = attempts.task_id AND leases.attempt_id = path.id`
  5. `leases.owner_daemon_id = authenticated_daemon_id`
  6. incarnation 与 Daemon 状态：MUST 在事务内持有 Daemon 行锁（`SELECT ... FROM daemons WHERE id=$1 FOR UPDATE`）后复验 `attempts.incarnation_id = caller_incarnation_id` 且 `daemons.current_incarnation_id = caller_incarnation_id` 且 `daemons.status IN ('active','draining')`；不满足 → 409 `STALE_INCARNATION`（未注册 → 409 `DAEMON_NOT_REGISTERED`，`quarantined` → 409 `DAEMON_QUARANTINED`）。不得只依赖认证中间件的一次性检查
  7. `leases.token_hash = SHA-256(request.token)`（常量时间比较）且请求 token 的 `key_version` 前缀等于 `leases.key_version`
  8. `leases.expires_at > decision_time`，其中 `decision_time` 是取得全部相关行锁后单次采样的 `clock_timestamp()`（D10/D17）
  9. Task 状态允许该操作：Heartbeat 允许 `leased|running|cancelling`；Start 要求 `leased`（`cancelling` 或带 `cancel_requested_at` → 409 `CANCELLATION_REQUESTED`）；Complete 要求 `leased|running|cancelling`
  10. attempt 已终结的重复提交路径：`attempts.daemon_id = authenticated_daemon_id`、`attempts.lease_token_hash = SHA-256(request.token)` 且 `key_version` 匹配、且 `attempts.incarnation_id = caller_incarnation_id = daemons.current_incarnation_id`（caller 非当前已注册值 → 409 `STALE_INCARNATION`；当前 incarnation 复用旧 attempt 的 token → 409 `STALE_LEASE`，不得冒用）；仅当 `attempts.result_fingerprint IS NOT NULL`（存在已提交的原始 Complete 结果）才进入 D11 的指纹重放，否则 409 `STALE_LEASE`
- 第 2 条 `tasks.current_attempt_id = attempts.id` 仅适用于活跃期操作；Complete 的已终结重放路径按 `attempts.id` 定位并以第 10 条校验，不依赖 `current_attempt_id`。
- 所有条件在同一 SQL 事务内按 D17 锁顺序以行锁 + CAS 执行；旧 token 即使 HMAC 合法，只要 lease 行已删、epoch 变化、incarnation 失效或 Task 状态不允许即被拒绝。

### D5 失败分类、退避与重试边界（P0-5）

- **退避定义**：`initial=30s`，`multiplier=4`，`max=300s`，`jitter=±0.2`。
  `base(n) = min(30s × 4^(n-1), 300s)`，`delay = base × (1 + u)`，`u ~ Uniform(-0.2, +0.2)`，实际 `jitter_ms`（带符号）写入审计事件 payload。
  由此：第 1 次失败后 ≈30s ±20%；第 2 次失败后 ≈120s ±20%；第 3 次失败即为终态（`max_attempts=3` 时 **300s 档永不触发**，仅当 `max_attempts` 增大时封顶生效）。仅当 `attempt_no < max_attempts` 才安排重试。
- **失败分类矩阵**：
  | 失败原因 / error_code | 重试？ | 说明 |
  |---|---|---|
  | `lease_expired`（Reconciler 回收） | 是（受 M2 执行安全策略约束） | M1 默认允许；M2 需确保旧进程已终止/隔离后才重派 |
  | Daemon 失联（lease 过期） | 是，经所有权恢复后 | 由 Reconciler 走 `lease_expired` 分支 |
  | `process_exit`（Agent 非零退出） | 可配置 | 默认重试，`EXECYRA_RETRY_ON_PROCESS_EXIT` 可关闭 |
  | `transient` / `provider_error` / `timeout` | 是 | 常规可重试 |
  | `setup_error` / `validation` / `invalid_config` | 否 | 配置类错误 |
  | `auth_failed`（认证失败） | 否 | 凭据修正前重试无意义 |
  | `cancelled` / `kill_failed` / `cancel_unconfirmed` | 否 | 用户意图或终止失败 |
  | PostgreSQL 事务冲突（40001/40P01） | 重试**事务**，不产生新 Attempt | 见 D3 |
  | HTTP 响应丢失 | 重放**幂等请求**，不产生新 Attempt | 见 D3/D11 |
- 不可重试失败直接进入 `failed(error_code=...)`；次数耗尽时保留原始 `error_code` 并在审计事件 payload 记录 `retry_exhausted=true`。

### D6 Reconciler 与逻辑/物理执行边界（P0-3、P0-4）

- Reconciler（默认 10s，可配，`ReconcileOnce(ctx)` 可单次驱动）：
  1. 以**无锁**查询选取候选：`SELECT task_id FROM leases WHERE expires_at <= clock_timestamp() ORDER BY task_id LIMIT N`。
  2. 对每个候选在独立事务内按 D17 顺序加锁：锁 Task 行（`FOR UPDATE SKIP LOCKED`，取不到则跳过）→ 锁 Attempt → 锁 Lease 并在持锁后以单次采样的 `decision_time = clock_timestamp()` 重新校验 `expires_at <= decision_time`（若已不成立则回滚跳过），然后锁配额行（`scope_key` 升序）。
  3. 事务内动作（全部复用同一 `decision_time`）：attempt → `lease_expired`（`finished_at=decision_time`、`termination_confirmed=false`、`execution_cleanup_status='unknown'`、`result_fingerprint` 保持 NULL、`committed_task_status` 按任务去向记录）；按 `quota_reservations` 删除预占并递减配额一次；**同事务删除 lease 行并把 `tasks.current_attempt_id` 置为 NULL**；写审计事件。
  4. Task 去向：
     - 带 `cancel_requested_at` 或处于 `cancelling` → **`failed(error_code=cancel_unconfirmed)`**（终止未确认，不可静默记为 `cancelled`，不可重试；审计事件标 `termination_confirmed=false`）。
     - 否则 `attempt_no < max_attempts` → `retry_wait` + 按 D5 退避设 `next_run_at`。
     - 否则 → `failed(error_code=lease_expired)`。
  5. 同一次扫描将到期 `retry_wait`（`next_run_at <= clock_timestamp()`）的 Task 按 D17 顺序锁 Task 后 CAS 为 `queued`。
  6. 同一次扫描（`ReconcileOnce` 尾部）按 `expires_at <= now()` 清理过期 `idempotency_keys` 行（清计数计入 `ExpiredIdempotencyKeys`；保留期内记录语义不变，过期 key 本就可作为新请求复用），避免表无限增长。该清理随 `ReconcileOnce` 执行，因此 `--reconciler=false` 关闭 Reconciler 时需运维保证至少一个实例启用 Reconciler（否则 Lease 回收与过期幂等键清理均停止；关闭时过期幂等键仅在同 key 复用时惰性删除）。
- Reconciler 产生的 `lease_expired` 没有原始 Complete 提交结果（`result_fingerprint IS NULL`），旧 Daemon 迟到的 Complete MUST 返回 409 `STALE_LEASE` 而不写入任何结果（D11，RH-M1-027）。
- 取消路径的完整语义：只有 Daemon 通过 Complete 上报了 `termination_result ∈ {graceful,forced,already_exited}` 时任务才进入 `cancelled`；Daemon 失联或未确认时经 Reconciler 进入 `failed(cancel_unconfirmed)`，旧 Daemon 后续任何请求返回 409 `STALE_LEASE`/`STALE_INCARNATION`。
- **物理执行保证**：M1 只能证明逻辑所有权唯一，不能证明旧进程已停止。M2 的 `execyrad` 必须实现：每 Attempt 独立执行环境（worktree/目录 + 独立进程组）、无共享可写工作区、Lease 失联/取消即终止进程树并验证、受限外部凭据、禁止自动 push/merge、复用资源前验证清理；未确认清理时上报 `kill_failed` 并触发 Daemon `quarantined`。在 M2 落地前，服务端对 `lease_expired` 的自动重试仅代表**逻辑重派**，不承诺无物理重叠。
- 测试目标分离：M1 断言"至多一个权威 Lease"；"至多一个运行中 Agent 进程"作为 M2 目标单独记录，M1 测试报告不得将其宣称已通过。

### D7 配额预占、单次释放与对账

- 作用域：`global` + `provider:<name>`；**数据库 `quotas` 表是运行时权威**。环境变量/flag（`QUOTA_GLOBAL`、`QUOTA_PROVIDER_<NAME>`）只负责初始化或显式配置更新：默认启动仅补插缺失的配额行（`INSERT ... ON CONFLICT (scope_key) DO NOTHING`），`QUOTA_SYNC=true`（默认 false）时才按配置更新已有行的 `limit`（从不修改 `in_use`）；多 API 实例启动默认不会互相覆盖彼此的配额配置；缺省未配置的作用域视为不限（仅当配额行存在才强制）。测试与运维直接更新数据库行。
- 预占 `reserve(attempt_id)`：在 Claim 事务内（Task → Attempt → Lease → Quota 顺序，见 D17）按 `scope_key` 升序对涉及的配额行 `SELECT ... FOR UPDATE`，仅当 `in_use < limit` 才准入（即 `in_use >= limit` 拒绝）；通过后对**每个实际预占的作用域**插入 `quota_reservations(attempt_id, scope_key)` 并将对应 `in_use` 加 1；任一不满足则该次 Claim 整体回滚返回 204。预占的作用域由 Claim 时刻实际受管的配额行决定并持久化在 `quota_reservations` 中，后续修改配额策略不影响已存在的预占。
- **limit 是准入限制，允许 `in_use > limit`**：降低 `limit`（即使低于当前 `in_use`）必须成功且不自动取消/驱逐正在执行的任务或既有预占；此后新 Claim 一律被拒（204），直到释放使 `in_use < limit`（RH-M1-028）。
- 释放 `release(attempt_id)`：仅在与删除 lease 行相同的事务内执行 `DELETE FROM quota_reservations WHERE attempt_id=$1 RETURNING scope_key`，对**返回的每一行**按其 `scope_key` 递减 `in_use`；第二次调用 DELETE 影响 0 行即不递减，结构性保证"仅一次"（RH-009/RH-011/RH-M1-022）。释放依据是持久化的 reservation 快照，而非当前配额配置。
- 数据库约束仅为 `CHECK (in_use >= 0)` 与 `CHECK (limit >= 0)`（**不设 `in_use <= limit`**，否则配置降额会被数据库拒绝）；`quota_reservations.attempt_id`/`scope_key` 外键分别引用 `attempts(id)` 与 `quotas(scope_key) ON DELETE RESTRICT`，禁止删除仍被预占引用的配额行；防超售由 Claim 时的配额行锁 + `in_use < limit` 准入 + reservation 唯一凭证保证。
- **对账**：`VerifyQuotaInvariants` 校验每个 `scope_key` 的 `quotas.in_use` 等于 `quota_reservations` 中该 scope 的行数（等价于与当前有效 lease 对应的预占数）；检查 MUST 在同一个一致性快照内完成（`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` 中读取 `quotas` 与 `quota_reservations` 聚合后再比较），避免其他实例并发 Claim/Complete 时跨语句读到不同时间点而误报（第四轮 P1）；M1 API 启动时执行一次，不一致则拒绝启动（fail fast，不自动修复掩盖 bug），同时提供给集成测试与 `ReconcileOnce` 后巡检。

### D8 `kill_failed` / `cancel_unconfirmed` 出口与清理状态

- 执行清理状态字段（持久化在 `attempts` 行上，快照与审计事件均输出）：
  | 情形 | `termination_confirmed` | `execution_cleanup_status` |
  |---|---|---|
  | Complete `termination_result ∈ {graceful, forced}` 或正常结束的 `succeeded`/`cancelled`/`failed`（非 `kill_failed`）且 attempt 已 Start | `true` | `confirmed` |
  | Complete `termination_result=already_exited` 或 attempt 从未 Start 即终结 | `true` | `not_required` |
  | Complete `termination_result=kill_failed` | `false` | `failed` |
  | Reconciler `lease_expired`（含 `cancel_unconfirmed`） | `false` | `unknown` |
  
  **`confirmed` 的语义边界**：`execution_cleanup_status='confirmed'` 表示"执行方确认已终止"，M1 中来自 FakeDaemon/API 的声明，不等于物理进程树与资源已被清理（Agent CLI 退出不代表其启动的子进程已退出）。M2 的 Runtime Daemon MUST 在确认进程组及相关资源清理完成之后才可上报 `graceful|forced|already_exited` 并置 `confirmed`；M1 的 FakeDaemon 测试仅模拟该声明，不得作为真实物理隔离证据。
- `kill_failed`：Complete 上报 `termination_result=kill_failed` 时任务/attempt → `failed(error_code=kill_failed)`（不可重试）；服务端同步把对应 Daemon 置为 `status='quarantined'`。
- `cancel_unconfirmed`：D6 场景产生的 `failed(error_code=cancel_unconfirmed)`，不可重试；`execution_cleanup_status='unknown'`；不影响 Daemon 状态（由 M2 Daemon 重连后的孤儿清理决定是否另行 `kill_failed`）。后续 M2 不得仅凭 Task 终态 `failed` 推断执行环境已清理。
- Daemon 处于 `quarantined` 时 Claim/注册返回 409 `DAEMON_QUARANTINED`；`draining` 时 Claim 返回 409 `DAEMON_DRAINING`。

### D9 任务输入与校验（含 SSRF 边界）

- `POST /v1/tasks` 接收 `instruction` 内联文本（≤64KiB，非空）并计算 `instruction_sha256`；`instruction_ref` 作为后续扩展位不再使用。instruction 原文仅存库供 M2 Daemon 以受权方式获取，M1 不通过任何 API 返回其正文（快照只返回 `instruction_sha256`），且不进入日志与审计事件。
- `ref` 匹配 `^[A-Za-z0-9._/-]{1,200}$`；`repo_url` 仅允许 `https://` 或 `ssh://git@`，显式端口仅允许 scheme 默认端口（`https` 443、`ssh` 22），且 host 在 `--repo-allowlist` 内，拒绝 loopback/link-local/私网 IP 字面量与非法 URL（SSRF 输入校验）。
- **M1 仅负责输入校验**：DNS 解析到私网地址、DNS Rebinding、HTTP Redirect、Git URL Rewrite、SSH ProxyCommand、Git Submodule/LFS、凭据泄露等实际网络访问控制由 M2 Runtime Sandbox 实现（在 M2 规范中作为强制要求）。
- 请求体 >1MiB → 413；JSON 未知字段 → 422（严格解码）。

### D10 时间权威与可测性

- PostgreSQL 的 `now()` 是**事务开始时间**，在等待行锁的长事务中会滞后于真实时刻；`clock_timestamp()` 在同一语句多次调用也可能返回不同值。因此：所有权与过期判定一律在取得必要行锁之后**单次采样** `decision_time = SELECT clock_timestamp()`，同一事务内的所有判定与写入复用该值——`leases.expires_at > decision_time`、`new_expires_at = decision_time + lease_ttl`、`heartbeat_at = decision_time`、`finished_at = decision_time`、Reconciler 的到期复检 `expires_at <= decision_time`、`next_run_at <= decision_time`；禁止在一条或多条 SQL 中重复调用 `clock_timestamp()` 参与同一次判定。`now()` 仅可用于非判定性的行默认时间戳（如 `created_at`）。时间戳采样不能替代行锁与 CAS。
- 不把 Go 侧时间传入 SQL 作所有权判定。`internal/clock.Clock` 只用于退避/jitter 计算、Reconciler 循环调度与日志时间戳；单测用 Fake Clock；集成测试通过短 TTL（如 2s）+ `ReconcileOnce` 驱动边界（RH-010/003/004）并以独立连接持锁制造到期边界锁等待（RH-M1-024）；FakeDaemon 的本地时钟偏移不影响服务端判定。

### D11 API 契约、指纹幂等与错误码

- 管理面（`management`）：`POST /v1/tasks`（201 新建 / 200 幂等重放 / 409 `IDEMPOTENCY_CONFLICT` / 422 / 413 / 401 / 403）、`GET /v1/tasks/{id}`、`GET /v1/tasks`（`status`/`provider`/`created_after` 过滤 + `(created_at,id)` 键集分页，稳定排序 `created_at DESC, id DESC`，`limit` 默认 50 上限 200）、`POST /v1/tasks/{id}/cancel`（D1 取消矩阵）、`GET /v1/tasks/{id}/events?after_seq=&limit=`、`GET /v1/daemons`。
- **任务快照字段**：`id`、`status`、`version`、`provider`、`repo_url`、`ref`、`priority`、`max_attempts`、`instruction_sha256`（不含 instruction 正文）、`next_run_at`、`current_attempt{id,attempt_no,status,epoch,daemon_id,started_at,finished_at,error_code,termination_result,termination_confirmed,execution_cleanup_status}`（可空：仅 Task 为 `leased`/`running`/`cancelling` 时非空，其余状态为 `null`）、`latest_attempt{attempt_no,status,error_code,termination_result,termination_confirmed,execution_cleanup_status,finished_at}`（可空：按 `attempt_no` 最大的历史 attempt，用于重试/终态后观察最近一次执行）、`lease{epoch,expires_at,heartbeat_at,owner_daemon_id}`（可空）、`cancel_requested_at`、`error_code`、`created_at`、`updated_at`。
- **幂等创建指纹与保留期**：`request_hash = SHA-256(canonicalJSON(已通过校验的语义字段：provider, repo_url, ref, instruction, priority, max_attempts))`（键排序、无多余空白）；同 `(principal, key)` 同 hash → 200 原任务，不同 hash → 409 `IDEMPOTENCY_CONFLICT`。幂等记录默认保留 24h（`EXECYRA_IDEMPOTENCY_RETENTION`）；过期后相同 key 视为全新请求创建新任务（行为写入文档与测试）。
- 内部面（`daemon`）：`POST /internal/daemons/register`（D12：200 / 403 / 409）、`POST /internal/claims`（D3 矩阵，200/204/403/409）、`POST /internal/attempts/{id}/heartbeat`（200 `{expires_at,cancel_requested,task_status}` / 409 `STALE_LEASE|STALE_INCARNATION`）、`POST /internal/attempts/{id}/start`（200 / 409 `STALE_LEASE|STALE_INCARNATION` / 409 `CANCELLATION_REQUESTED`）、`POST /internal/attempts/{id}/complete`（200 / 409 `STALE_LEASE|STALE_INCARNATION|ALREADY_FINALIZED` / 422 `TERMINATION_RESULT_REQUIRED`）、`POST /internal/attempts/{id}/events`（M1 返回 501，契约见 D13）。
- **Complete 幂等与 Fencing 共存**：先按 `attempts.id` 读取 attempt。若 attempt 已终结（`succeeded|failed|cancelled|lease_expired`）：先校验 `authenticated_daemon_id == attempt.daemon_id`、`SHA-256(request.token) == attempt.lease_token_hash` 且 `key_version` 匹配（否则 409 `STALE_LEASE`），并要求请求 `incarnation_id` 等于当前已注册值（否则 409 `STALE_INCARNATION`）且等于 `attempts.incarnation_id`（当前 incarnation 复用旧 attempt token → 409 `STALE_LEASE`）；然后**按是否存在已提交的原始 Complete 结果（`attempts.result_fingerprint IS NOT NULL`）分支，而不是按 attempt 状态字面值判断**：
  - `result_fingerprint IS NULL`（Reconciler 回收的 `lease_expired` 或任何非 Complete 的服务端终结路径）→ 409 `STALE_LEASE`（无原始提交结果可重放；不写状态、不写事件、不重复释放配额；RH-M1-027）。
  - `result_fingerprint IS NOT NULL`：比较 `SHA-256(canonicalJSON(outcome,error_code,exit_code,termination_result))` 与存储值：一致 → 200 返回**原始提交结果的信封**（从 attempt 行持久化字段重建，不依赖 `current_attempt_id`，也不是当前 Task 快照）：`{attempt_id, completion_accepted:true, idempotent_replay:true, committed_outcome, committed_task_status, attempt_status, error_code, exit_code, termination_result, termination_confirmed, execution_cleanup_status, result_fingerprint, finished_at, current_task_status}`（`current_task_status` 为附加的现时状态供参考）；不改任何状态、不写新事件。不一致 → 409 `ALREADY_FINALIZED`。
  - **跨 incarnation 边界（第四轮 P1）**：已终结 Replay 仍按原 incarnation 契约处理——旧 incarnation 的一切 Complete（含重放）返回 409 `STALE_INCARNATION`，新 incarnation 也不得复用旧 attempt 的 token 读取历史结果（409 `STALE_LEASE`）。M1 不因此扩展内部认证模型或新增历史结果查询端点：新 incarnation 与管理方通过管理面只读快照 `GET /v1/tasks/{id}`（`latest_attempt` 等）恢复历史结果，不恢复任何执行权。
  - 若 attempt 仍为活跃（`running`，或任务有取消意图时的 `leased`）：执行 D4 所有权 CAS（含 Daemon 行锁下复验 incarnation），通过后在事务内计算并存储 `result_fingerprint`、`committed_task_status`、`termination_confirmed`/`execution_cleanup_status`、删 lease 行、**把 `tasks.current_attempt_id` 置为 NULL**、按 reservation 释放配额、写事件，并返回同一信封（`idempotent_replay:false`）。旧 attempt 永远不能改变 Task 状态。
- 认证：`Authorization: Bearer <token>`，按 `SHA-256(token)` 对 `api_tokens` 常量时间比对，校验过期/撤销；`management` 仅 `/v1/*`、`daemon` 仅 `/internal/*`，越权 403、缺失/无效 401；token 明文与 `Authorization` 头不得写入任何日志；非本地部署必须经 TLS 终结（部署要求写入 `deploy/compose` 注释与验收文档，本地 loopback 开发例外）。
- 请求限制：JSON body ≤1MiB（413）、并发请求信号量（默认 256，429）、`limit` 上限 200；错误体统一 `{"error":{"code","message","details"}}`，409/422 使用稳定 code（`CLAIM_REQUEST_CONFLICT`、`CLAIM_EXPIRED`、`CLAIM_SETTLED`、`CLAIM_REPLAY_UNAVAILABLE`、`STALE_LEASE`、`STALE_INCARNATION`、`DAEMON_NOT_REGISTERED`、`DAEMON_IDENTITY_MISMATCH`、`DAEMON_DRAINING`、`DAEMON_QUARANTINED`、`CANCELLATION_REQUESTED`、`ALREADY_FINALIZED`、`TERMINATION_RESULT_REQUIRED`、`INVALID_REQUEST`、`IDEMPOTENCY_CONFLICT`、`EVENT_CONFLICT`、`TX_CONFLICT_RETRY_EXHAUSTED`、`INTERNAL`）。

### D12 Daemon 身份、incarnation 注册与生命周期（P0-3）

- 稳定身份 `daemon_id` 由凭据绑定：`api_tokens.daemon_id` 在引导时由 `EXECYRA_BOOTSTRAP_DAEMON_TOKENS`（`daemon_id:token`）写入，请求处理时从认证上下文取得，不信任请求体字段；请求体 `daemon_id` 若出现且不匹配 → 403 `DAEMON_IDENTITY_MISMATCH`。
- **incarnation 由受认证的注册操作建立**：`POST /internal/daemons/register`，认证为 daemon token，请求体 `{incarnation_id, version, capabilities, providers}`（daemon 角色，`daemon_id` 派生；其中 `providers` 仅为兼容客户端接收，不持久化也不回显，注册元数据为 `version` + `capabilities`）。语义：
  - Daemon `quarantined` → 409 `DAEMON_QUARANTINED`；`draining` 允许注册（仅拒绝 Claim）。
  - 同一 `incarnation_id` 重复注册 → 200 幂等（更新 `last_seen_at`、capabilities/version）。
  - 不同 `incarnation_id` → **原子接管**（`SELECT ... FROM daemons WHERE id=$1 FOR UPDATE` 行锁下执行，与 Claim 等事务串行化）：单事务更新 `daemons.current_incarnation_id`、`version`、`capabilities`、`registered_at`、`last_seen_at`；只有最新注册的 incarnation 是 `current`。同一稳定 daemon_id 第一版不允许两个进程同时作为当前 incarnation 注册：后注册立即令旧 incarnation 失效（单写者语义），旧 incarnation 之后的所有 Claim/Heartbeat/Start/Complete（含已终结 attempt 的幂等 Complete Replay）返回 409 `STALE_INCARNATION`，新 incarnation 也不继承旧 attempt 的 token（复用旧 token 的 Complete 返回 409 `STALE_LEASE`，历史结果只读恢复走管理面快照）；旧 Lease 不被继承、不转移、不延长，等待 TTL 过期后由 Reconciler 回收；新 incarnation 的 Claim 只能创建新 attempt。
  - **并发线性化（第三轮 P0）**：注册事务只锁 Daemon 行；Claim/Heartbeat/Start/Complete 按 D17 在提交前同样对该 Daemon 行加锁并复验当前 incarnation 与状态（D3/D4/D17）。因此以**事务提交顺序**确定语义：Register(I2) 先提交 → I1 在途的 Claim 复验失败并整体回滚 409 `STALE_INCARNATION`，不可能出现"I2 已为当前而 I1 又成功建立新 Lease"；Claim(I1) 先提交 → 该 Claim 线性化在注册之前，随后被 I2 注册令其 Lease 失效，等 TTL 回收（RH-M1-026）。不得只在 HTTP 中间件检查 incarnation。
- **M2 进程停止契约**：Daemon 收到 409 `STALE_INCARNATION` 后 MUST 立即进入停止执行流程（停止所有 Agent 子进程、不再续租、不再 Claim），不得继续尝试续租；新 incarnation 在确认旧本地工作目录/进程无并发使用后再接管（M2 强制要求，记入 Open Questions）。
  - Claim 不再隐式更新 `current_incarnation_id`（只刷新 `last_seen_at`）；Claim 与受控请求的 `incarnation_id` 必须等于当前注册值：未注册或 `current_incarnation_id IS NULL` → 409 `DAEMON_NOT_REGISTERED`；不一致 → 409 `STALE_INCARNATION`；Claim 中 `incarnation_id` 与注册值不一致不进入重放矩阵（属于身份错误而非重放）。
- `daemons.status` 枚举 `active|draining|quarantined`：`draining` 时 Claim 返回 409 `DAEMON_DRAINING`；`quarantined` 时 Claim/注册返回 409 `DAEMON_QUARANTINED`。M1 只提供状态机与拒绝逻辑（管理面变更 draining/quarantined 的接口归 M2 运维范围，或由测试直接置库状态）。
- **威胁边界**：M1 中同一 daemon token 持有者可重新注册另一 incarnation，因此 incarnation 机制用于防止并发/陈旧进程互操作与误继承 Lease，不构成对恶意持钥者的强隔离；M2 可升级为按 incarnation 签发短时会话凭据（记入 Open Questions）。
- Daemon 重启不继承 Lease：旧 Lease 由 TTL 到期 + Reconciler 回收；M2 的 Daemon 启动时须先终止上一 incarnation 遗留的进程/目录后再注册与 Claim。

### D13 事件序号分配、安全 Payload Schema 与去重契约

- 服务端事件（状态转换审计）的 `task_seq` 必须在持有 Task 行锁（转换本身已更新 Task 行）的事务内通过 `tasks.event_seq = tasks.event_seq + 1` 分配，禁止无串行化的 `MAX()+1`。
- **审计 payload 固定 Schema**（列名 `payload`，不使用误导性的 `payload_redacted`）：写入由类型化 Go 结构体序列化，字段白名单按 `kind` 固定：`schema_version:1`、涉及的 `task_id`/`attempt_id`/`daemon_id`/`request_id`、`from_status`/`to_status`/`attempt_status`、`error_code`、`exit_code`、`termination_result`、`termination_confirmed`、`execution_cleanup_status`、重试字段（`attempt_no`、`max_attempts`、`base_delay_ms`、`jitter_ms`、`next_run_at`、`retry_exhausted`）与时间戳。**MUST NOT** 写入 instruction 原文、Lease Token、`Authorization`、任何 secret、环境变量、CLI/Agent 原始输出、带凭据的 URL。Provider 日志的脱敏属 M2。
- **M2 冻结契约（本 change 只写设计、端点占位 501）**：`POST /internal/attempts/{id}/events` 批量上传；请求按所有权 CAS 校验（D4，要求 attempt 为 `running`）；批量元素 `{daemon_seq, kind, payload}` 按 `(attempt_id, daemon_seq)` 去重——**完全相同指纹**重复上传 → 200 幂等返回既有映射而不分配新 `task_seq`；同 key 不同 payload → 409 `EVENT_CONFLICT`；payload 上限 16KiB/事件、批量 ≤200 条且请求体 ≤1MiB（超限 413/422）；服务端过载返回 429/503 并带 `Retry-After`，由 Daemon spool 背压。

### D14 测试工具与新增用例

- `testkit/fakedaemon`：支持调用注册端点、设置/复用/切换 `incarnation_id`（旧 incarnation 操作断言 409 `STALE_INCARNATION`）、伪造与认证身份不符的 `daemon_id`（断言 403 `DAEMON_IDENTITY_MISMATCH`）、以旧 `request_id` 在 lease 被重分配后重放（断言 409 `CLAIM_EXPIRED` 且不产生新 attempt）、Claim 成功但未 Start 前的重放（`leased` 状态）、提交带 `termination_result` 的 Complete、读取并断言 `result_fingerprint` 与 Complete 重放信封。
- `testkit/pg`：testcontainers-go 固定镜像、空库起步执行全部迁移、随机端口、每测试隔离；提供独立连接持锁辅助以制造 `clock_timestamp()` 到期边界锁等待（RH-M1-024）、配额 limit 动态调整（含降到低于 `in_use`）辅助与 Register/Claim 并发驱动辅助；多进程 harness 以独立进程方式启动 K 个独立 `execyra-api` 进程（见下方“测试夹具进程启动方式”）；竞争轮次与 seed 环境变量化。
- **测试夹具进程启动方式（实现修订）**：多进程 harness 不采用 test-binary re-exec 技巧，而是“构建一次真实 `execyra-api` 二进制后 exec K 个独立进程”的等效实现：每个进程独立连接池、随机监听地址，共享相同 `LEASE_SECRET*` 与 `LEASE_KEY_VERSION`。`internal/testkit/cluster` 支持通过 `EXECYRA_API_BIN` 指定预构建二进制；CI 应以该变量固化二进制，避免运行时 `go build` 与共享缓存争用。语义上仍满足 spec 对“K 个独立进程”的全部要求。
- **新增 M1 用例**（与既有 RH 编号并列写入 test/integration）：
  - `RH-M1-015` Claim 已提交但 HTTP 响应丢失 → 同 request_id 重放获得原 Attempt（同 attempt_id/epoch/token），不产生重复。
  - `RH-M1-016` Claim 重放在 Lease 被重分配之后 → 旧请求返回 409 `CLAIM_EXPIRED`（已终结则 409 `CLAIM_SETTLED`），永不获得所有权、永不创建新 Attempt。
  - `RH-M1-017` Complete 与 Reconciler 竞争 → 恰有一个权威结果，配额只释放一次，无双重终态。
  - `RH-M1-018` Cancel 与 Claim 竞争 → 取消意图不能被并发 Claim 绕过（queued 被 cancel 与 Claim 竞争时最终不会进入 leased/running）。
  - `RH-M1-019` PostgreSQL 事务冲突重试 → 服务端仅对 40001/40P01 有界重试且不产生额外 Attempt；非重试型唯一冲突按约束分类不盲目重试；耗尽时返回 503 `TX_CONFLICT_RETRY_EXHAUSTED` 且以同 request_id 重试仍幂等。
  - `RH-M1-020` Claim 成功但尚未 Start（attempt=`leased`）时响应丢失 → 重放返回同一 Lease/Attempt，不产生新 Attempt、不延 TTL、不增 epoch；任务处于 `cancelling` 时重放返回 `cancel_requested=true` 且 Start 被拒。
  - `RH-M1-021` Daemon 重启、incarnation 改变 → 新 incarnation 注册接管后，旧 incarnation 的 Heartbeat/Start/Complete 返回 409 `STALE_INCARNATION`，旧 Lease 不被继承直到 TTL 过期回收。
  - `RH-M1-022` Quota 配置变更后 Complete → 按 `quota_reservations` 记录的原始作用域释放，`in_use` 回到一致值且 `VerifyQuotaInvariants` 通过。
  - `RH-M1-023` Claim / Complete / Reconciler 并发 → 无残留锁等待/死锁，无配额泄漏，不变量校验通过。
  - `RH-M1-024` Lease 到期边界发生锁等待 → 事务在到期后取得行锁时以 `clock_timestamp()` 判定，不接受实际已过期的 Lease（heartbeat/start/complete 返回 409 `STALE_LEASE`）。
  - `RH-M1-025` Secret Rotation during active Lease → 旧 `key_version` 签发的有效 Lease 在轮换配置下仍可 Heartbeat/Complete，新 Claim 使用新 `key_version`。
  - `RH-M1-026` Register vs Claim Race → 新 incarnation 注册提交后，旧 incarnation 不得再成功提交新的 Claim（不创建 attempt/lease/预占）；若 Claim 先提交则其 Lease 在注册后对旧 incarnation 失效；以提交顺序而非请求到达顺序定义预期；无死锁、无配额泄漏、`VerifyQuotaInvariants` 通过。
  - `RH-M1-027` Late Complete After Lease Expiration → Reconciler 将 attempt 标记 `lease_expired` 后，旧 Daemon 持旧 token 发送 Complete 返回 409 `STALE_LEASE`，不写 `result_fingerprint`、不写事件、不改变任务/配额。
  - `RH-M1-028` Quota Limit Reduction → 将 `limit` 降到低于 `in_use` 成功且不取消既有任务；既有 Lease 的 Heartbeat/Complete 正常；新 Claim 返回 204；释放后 `in_use` 自然下降，低于 limit 后可再 Claim；`VerifyQuotaInvariants` 通过。
  - `RH-M1-029` Current Attempt Lifecycle → Task 进入 `retry_wait`/`queued`/终态时在释放 Lease 的同一事务把 `current_attempt_id` 置为 NULL；`attempts` 保留全部历史；快照 `current_attempt=null` 且 `latest_attempt` 指向最近 attempt。
  - `RH-M1-030` Secret Rotation After Claim Settlement → 以旧 `key_version` 签发并已终结的 Lease，其密钥移除后 API 启动自检仍通过；重放该历史 `request_id` 返回 409 `CLAIM_SETTLED`（或 `CLAIM_EXPIRED`），不签发 token、不恢复所有权。
- **M1 Release Gates 新增**：`RH-M1-020`、`RH-M1-021`、`RH-M1-023`、`RH-M1-024`、`RH-M1-026`、`RH-M1-027`、`RH-M1-028`、`RH-M1-029`。

### D15 迁移纪律

- 所有迁移版本化（goose `embed`），只追加不修改已发布迁移；破坏性迁移必须附带已文档化的回滚/恢复方案，M1 阶段禁止任何破坏性迁移。
- 核心不变量优先由数据库约束强制（PK/FK/UNIQUE/CHECK/部分唯一索引）。
- 集成测试一律从空库起步执行迁移；当出现第二个 schema 版本后，补充"上一受支持版本 → 当前版本"的升级迁移测试（M1 记录为约束，测试骨架预留）。

### D16 工程骨架与配置

- 目录：`cmd/execyra-api`（M1 唯一可执行文件）、`internal/{task,scheduler,store,api,events,clock,config}`、`internal/store/queries/*.sql` + `sqlc.yaml`、`migrations/*.sql`、`internal/testkit/*`、`test/integration/*`、`deploy/compose/docker-compose.yml`。
- 配置（`EXECYRA_` 前缀 + flag 覆盖）：`DATABASE_URL`、`LISTEN_ADDR`（:8080）、`TLS_CERT_FILE`/`TLS_KEY_FILE`（必须成对配置；非本地监听地址必须启用 TLS，仅 loopback 允许明文）、`LEASE_SECRET`（≥32B 必填）、`LEASE_KEY_VERSION`（默认 1）、`LEASE_SECRET_PREVIOUS`、`LEASE_PREVIOUS_KEY_VERSION`（默认 `current-1`）、`LEASE_TTL`（60s，最小 1s）、`RECONCILER_INTERVAL`（10s）、`MAX_ATTEMPTS_DEFAULT`（3）、`RETRY_ON_PROCESS_EXIT`（true）、`IDEMPOTENCY_RETENTION`（24h）、`QUOTA_GLOBAL`、`QUOTA_PROVIDER_<NAME>`、`QUOTA_SYNC`（默认 false，仅显式开启时用配置更新已有配额 limit）、`REPO_ALLOWLIST`、`ENABLED_PROVIDERS`（`qoder,claude,codex`）、`BOOTSTRAP_MANAGEMENT_TOKEN`、`BOOTSTRAP_DAEMON_TOKENS`、`--migrate`、`--reconciler=false`。
- 启动顺序：解析配置 → 校验监听安全（非本地监听地址必须启用 TLS）并加载证书（fail fast）→ 绑定 HTTP 监听 socket（fail fast，绑定失败在一切 DB 副作用之前退出；绑定后尚未 `Serve`，就绪探针须用 HTTP 而非 TCP）→ 连接池 → 可选迁移 → 配额初始化（默认仅补插缺失 scope，`QUOTA_SYNC=true` 时才更新已有 limit，不重置 `in_use`）→ `VerifyQuotaInvariants`（在 `REPEATABLE READ READ ONLY` 一致性快照中检查，fail fast）→ `VerifyLeaseKeyInvariants`（fail fast）→ bootstrap tokens → Reconciler goroutine → HTTP server（在已绑定的 listener 上 `Serve`）；SIGTERM 优雅停机（`Shutdown` 宽限期 15s 到期强制关闭剩余连接并记录 warning，不使进程以失败退出）；重启后状态全部来自 DB；所有实例使用相同 `LEASE_SECRET*` 与版本号。各启动阶段采用独立超时预算（连接/迁移/自检各自计时），避免慢阶段耗尽后续预算。

### D17 全局锁顺序与并发事务纪律

- 所有修改型事务遵循统一的全局锁顺序，禁止在不同事务中以不同顺序获取多行锁：
  **`Task 行 → Attempt 行 → Lease 行 → Quota 行（scope_key 升序）→ Daemon 行 → 插入 claim_requests / idempotency_keys / quota_reservations`**。事务级 advisory lock（仅 Claim 的 `(daemon_id, request_id)` 幂等键）在所有表行锁之前获取并随事务结束释放，只串行化同一请求的并发，不参与表行锁顺序、不与 D17 形成环（D3）。
- 各操作落地方式：
  - Claim：先对 `(daemon_id, request_id)` 获取事务级 advisory lock 并查询 `claim_requests`（已存在 → 只读进入重放矩阵并结束，不申请任何表行锁，D3）；未命中先只读校验 Daemon 身份与状态（未注册/`current_incarnation_id IS NULL` → 409 `DAEMON_NOT_REGISTERED`、失效 incarnation → 409 `STALE_INCARNATION`、`draining`/`quarantined` → 409 `DAEMON_DRAINING`/`DAEMON_QUARANTINED`），随后执行 `SELECT ... FROM tasks WHERE status='queued' ... ORDER BY priority DESC, created_at ASC FOR UPDATE SKIP LOCKED LIMIT 1`（先锁 Task）→ 插入 attempt（`leased`）→ 按 `scope_key` 升序锁配额行并校验容量 → 插入 `quota_reservations` 并递增 `in_use` → **锁 Daemon 行（`FOR UPDATE`）并复验 `current_incarnation_id = 请求 incarnation_id` 且 `status='active'`（不满足则整事务回滚返回 409 `STALE_INCARNATION`/`DAEMON_DRAINING`/`DAEMON_QUARANTINED`）** → 取得全部相关行锁后单次采样 `decision_time` → 纯 INSERT 新 lease 行（queued 任务不应已有 lease 行，不使用 `ON CONFLICT DO UPDATE`，重复主键按 23505 缺陷信号返回 500 `INTERNAL`）→ 更新 Task（`leased`、`version+1`、`fencing_epoch+1`）→ 写 `claim_requests` → 更新 `daemons.last_seen_at` → 写事件 → 提交；无任务/配额不足/`available_slots=0`/无匹配 provider 时在只读 Daemon 校验通过后整事务回滚返回 204（不产生 attempt/claim_requests/配额变化）。
  - Heartbeat / Start / Complete：先 `SELECT ... FROM tasks WHERE id=$1 FOR UPDATE` 锁 Task（Complete 的 attempt 已终结重放路径为只读校验可跳过此步），再按序锁 Attempt、Lease、Quota（升序）、Daemon，在持有 Daemon 行锁后复验 `current_incarnation_id` 与 `status IN ('active','draining')`（`quarantined` → 409 `DAEMON_QUARANTINED`），并在持锁后单次采样 `decision_time = clock_timestamp()` 用于全部判定与时间写入。
  - Reconciler：无锁候选查询后在每个事务内按 canonical 顺序锁 Task（`FOR UPDATE SKIP LOCKED`）→ Attempt → Lease（持锁后以单次 `decision_time` 复检过期）→ Quota（升序）；不修改 Daemon 行。
  - 注册/状态变更：只锁 Daemon 行（`FOR UPDATE`，单行事务）；因注册从不申请 Task/Attempt/Lease/Quota 锁，与 Claim 的 `Task → … → Daemon` 顺序不会形成环，二者通过 Daemon 行锁串行化（RH-M1-026）。
- 即使顺序一致，仍保留 D3 的 40P01 死锁/40001 序列化失败有界重试作为兜底；并发测试（RH-M1-023）必须断言无遗留锁等待与配额泄漏。

## Risks / Trade-offs

- [Claim 并发与唯一冲突/事务冲突重试逻辑易错] → `claim_requests` 主键 + 指纹 + 重放矩阵单测 + RH-M1-015/016/019/020/023 竞争测试；事务冲突与任务重试严格分离，且仅 40001/40P01 重试、23505 按约束分类。
- [Claim 幂等判定滞后造成多余 Task/Attempt/Quota 锁竞争] → 取得任何表行锁前先取 `(daemon_id, request_id)` 事务级 advisory lock 并查询 `claim_requests`（命中即只读重放）；唯一约束 `23505` 仍作为最终保护（第四轮 P0，实现细节）。
- [跨 incarnation 的 Complete Replay 边界不清晰] → 已终结重放仍要求 incarnation 匹配（旧 incarnation 409 `STALE_INCARNATION`，新 incarnation 复用旧 token 409 `STALE_LEASE`）；历史结果通过管理面只读快照恢复（第四轮 P1）。
- [`VerifyQuotaInvariants` 跨语句读快照在多实例写入时误报] → 在 `REPEATABLE READ READ ONLY` 单一快照中读取配额与预占聚合后比较（第四轮 P1）。
- [`fencing_epoch` 回退或双来源] → 权威只在 `tasks.fencing_epoch`，行锁内自增；单测覆盖"释放后重 Claim epoch 仍严格递增"与旧 epoch 全被拒。
- [Attempt `leased` 与 `running` 混淆] → D1 操作允许状态表 + 单测全组合覆盖；Replay 显式接受 `leased|running`（RH-M1-020）。
- [旧 incarnation 与新 incarnation 互操作] → 受认证注册接管 + D4 第 6/8 条；旧 incarnation 全部 409 `STALE_INCARNATION`（RH-M1-021）；同一 token 持有者恶意重注册的威胁边界记录在 D12，M2 升级为按 incarnation 会话凭据。
- [Register 与 Claim 竞争窗口] → 两者都锁 Daemon 行并在提交前复验 incarnation/status，以提交顺序线性化；RH-M1-026（Release Gate）。
- [配额按当前配置释放会释放错计数器] → `quota_reservations` 持久化预占快照，释放按快照回减（RH-M1-022）；`VerifyQuotaInvariants` 启动 fail fast。
- [降低配额 limit 与 `in_use <= limit` CHECK 冲突] → 仅约束 `in_use >= 0` 与 `limit >= 0`，`limit` 作为准入限制；数据库为配额运行时权威，默认启动只补插缺失行（RH-M1-028，Release Gate）。
- [锁顺序不一致或 `now()` 事务时间导致过期误判] → D17 全局锁顺序 + D10 持锁后单次 `decision_time` 采样；RH-M1-023/024 专项覆盖。
- [`lease_expired` 被误当作可重放 Complete] → 重放判定唯一依据 `result_fingerprint IS NOT NULL`，否则 409 `STALE_LEASE`（RH-M1-027，Release Gate）。
- [`current_attempt_id` 在重试/终态残留误导所有权] → 释放 Lease 同事务清空；历史 Attempt 通过 `latest_attempt` 暴露（RH-M1-029，Release Gate）。
- [密钥轮换使有效 Lease 失效] → `key_version` 随 token/lease 记录；启动 `VerifyLeaseKeyInvariants`；轮换窗口覆盖仍有效且以旧版本签发的 Lease，历史已终结/过期 Claim 重放不要求保留旧密钥（RH-M1-025/030）。
- [逻辑释放不等于物理终止（P0-4）] → 作为规范性保证写入本 design 顶部与 spec；`termination_confirmed`/`execution_cleanup_status` 与 Task 终态分离；`confirmed` 仅表示 Daemon 声明，真实进程组清理确认由 M2 Runtime Daemon 在置 `confirmed` 前完成；M2 强制每 Attempt 隔离与进程树终止；M1 不声称端到端不重叠，"至多一个权威 Lease"与"至多一个运行中 Agent 进程"分别作为 M1/M2 测试目标。
- [取消后 Lease 过期走 `cancel_unconfirmed` 而非 `cancelled`] → 保证不静默宣告终止成功（INV-07）；M2 Daemon 正常路径应在上报 `termination_result` 后进入 `cancelled`，需要在 M2 契约测试中覆盖。
- [用 DB `now()` 做权威使精确边界测试不便] → 使用 `clock_timestamp()` 并配合短 TTL + `ReconcileOnce` 驱动；不引入 Go 时钟进 SQL。
- [审计事件泄露敏感输入] → 类型化固定 Schema、字段白名单、instruction/token/log 禁止入事件；单测断言序列化输出不含敏感键。
- [工作量：评审估计 M1 约 26–39 人日，单工程师 3 周偏紧] → 若死线固定为 3 周，可裁剪项（按评审 §6）：`GET /v1/daemons`、Daemon draining 生命周期（注册端点不可裁剪：受认证 incarnation 是所有权校验前提）、通用事件上传（本已占位 501）、高级分页（保留基础键集分页）、Prometheus 集成（本不在 M1）；不可裁剪：Claim、Lease、Fencing、Retry、Cancel 及其数据库测试。

## Implementation Batches

按 6 个批次逐步实现（每批次以对应验证为准入，避免一次性生成全部 M1 代码；任务编号见 tasks.md）：

| 批次 | 工作（tasks 映射） | 必须通过的验证 |
|---|---|---|
| 1 | Go 工程骨架、迁移、Schema（1.x、2.x） | 迁移测试、约束测试 |
| 2 | Task/Attempt 状态机、审计事件（3.x） | 状态转换测试 |
| 3 | Atomic Claim、Quota、Claim 幂等（3.5、4.1–4.4、4.6–4.7） | RH-002、009、015、020、022 |
| 4 | Lease、Heartbeat、Fencing、Incarnation（4.5、5.1–5.3、5.8） | RH-004、010、021、024、025、026 |
| 5 | Complete、Cancel、Retry、Reconciler（5.4–5.7、6.5） | RH-003、006、011、017、018、027–029 |
| 6 | API 契约、认证、端到端测试（第 6、7、8 组） | RH-007、013、016、019、023、030 |

每批次完成后运行 `go test ./...` 与 `go test -race ./...`；数据库集成测试必须连接真实 PostgreSQL 实例（testcontainers），不得只依赖 Mock。

## Migration Plan

- `migrations/0001_init.sql` 为初始迁移（无历史数据），一次建全表 + 约束 + 索引；遵守 D15 迁移纪律。
- 后续里程碑只追加迁移文件；破坏性变更需在迁移文件中注明回滚/恢复方案。
- 开发/测试环境允许销毁并重建空库（testcontainers 每测试从空库起步）；**正式部署不支持把 drop schema 当作常规回滚手段**（会删除 Task/Attempt/Lease/Event 与审计历史），生产恢复采用数据库备份、PITR 或经评审的数据迁移方案，API 不内建自动降级。

## Open Questions

- 默认配额数值（`global`/每 provider）由部署配置，代码不硬编码；缺省未配置时视为不限（是否强制必填配置留待部署评审确认）。
- `process_exit` 的默认可重试开关在部署侧最终值（代码默认 true，可被环境变量覆盖）。
- `GET /v1/tasks` 游标编码格式（base64 of `created_at|id`）在实现任务中确定，测试不依赖编码字面值。
- M2 事件上传响应体结构（返回已存储 `task_seq` 映射的字段命名）在 M2 propose 时定稿，D13 中的语义已冻结。
- M1 是否提供管理面变更 `daemons.status`（draining/quarantined）的接口：当前倾向 M2 运维范围，M1 测试直接置库状态。
- M2 是否将 incarnation 升级为按注册签发的短时会话凭据（替代当前"共享 daemon token + 已注册 incarnation 校验"方案）。
- M2：Daemon 收到 409 `STALE_INCARNATION` 后的停止执行流程（立即终止所有 Agent 子进程、不再续租/Claim、新 incarnation 接管本地工作目录的前置条件）。
- M2：`execution_cleanup_status='confirmed'` 的真实验证（进程组与相关资源已清理）由 Runtime Daemon 负责；M1 FakeDaemon 仅为模拟声明。
- M2：`claim_requests` 历史记录的保留期与清理策略（M1 永久保留；旧密钥移除后历史重放只返回 `CLAIM_SETTLED`/`CLAIM_EXPIRED`）。
