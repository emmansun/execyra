## ADDED Requirements

### Requirement: Task 状态机与合法转移
系统 SHALL 在 `tasks.status` 上强制以下状态集合与合法转移：`queued → leased`（Claim）、`leased → running`（Start）、`leased|running → succeeded|failed|retry_wait|cancelling`、`queued → cancelled`、`retry_wait → cancelled`、`retry_wait → queued`（Reconciler 到期提升）、`cancelling → cancelled` 或 `cancelling → failed(error_code=cancel_unconfirmed)`；终态为 `succeeded`、`failed`、`cancelled`。所有转移 MUST 在数据库事务内通过带期望状态与期望 `version` 条件的 CAS 更新完成，每次成功转移 `tasks.version` 加 1，不允许绕过状态机直接写状态。Attempt 状态独立管理（`leased|running|succeeded|failed|cancelled|lease_expired`），不简单复制 Task 状态：Task `leased` 对应 Attempt `leased`，Task `running` 对应 Attempt `running`。

#### Scenario: 正常执行路径的状态序列
- **WHEN** 任务被 Claim、Daemon 调用 Start、随后 Complete 上报 succeeded 且 `termination_result` 不适用
- **THEN** 任务状态依次为 `queued → leased → running → succeeded`，attempt 状态依次为 `leased → running → succeeded`，`version` 单调递增，每次转换的 `updated_at` 被刷新且审计事件按序记录

#### Scenario: 终态不可逆（INV-04）
- **WHEN** 任务已处于 `succeeded`、`failed` 或 `cancelled` 中的任一终态
- **THEN** 任何后续的 Claim、Start、Complete、Cancel 或 Reconciler 处理都无法改变该任务的终态，相关请求返回当前快照或 409 冲突

#### Scenario: 非法转移被拒绝
- **WHEN** 对 `queued` 任务调用 Start，或对 `retry_wait` 任务调用 Start
- **THEN** 状态保持不变，调用返回 409 冲突错误码

### Requirement: 取消矩阵与取消优先
系统 SHALL 对取消请求在所有非终态上执行确定性行为：`queued` 与 `retry_wait` 直接转 `cancelled`；`leased`、`running` 写入 `cancel_requested_at` 并 CAS 为 `cancelling`，同时撤销后续 Start 授权；`cancelling` 重复取消为幂等 no-op 且不改写 `cancel_requested_at`；终态保持不变。任务进入 `cancelling` 后，Start MUST 返回 409 `CANCELLATION_REQUESTED`，且该任务 MUST NOT 被再次 Claim。

#### Scenario: 取消排队与重试等待中的任务
- **WHEN** 对 `queued` 任务或 `retry_wait` 任务调用 Cancel
- **THEN** 任务直接进入 `cancelled`，不产生新 attempt，后续 Claim 永远不会选中它

#### Scenario: 取消已领取但未启动的任务
- **WHEN** 任务处于 `leased`（attempt 为 `leased`）时被 Cancel，随后 Daemon 调用 Start
- **THEN** 任务处于 `cancelling`，Start 返回 409 `CANCELLATION_REQUESTED` 且不推进为 `running`

#### Scenario: 取消请求幂等
- **WHEN** 对 `cancelling` 任务重复调用 Cancel，或对终态任务调用 Cancel
- **THEN** `cancelling` 保持原 `cancel_requested_at` 不变，终态任务返回当前快照且终态不变

### Requirement: 取消后终态裁决与 Complete 线性化
系统 SHALL 以首先提交的事务作为取消与 Complete 的线性化点：一旦取消意图已提交（任务处于 `cancelling` 或带 `cancel_requested_at`），后到的 Complete 上报的 outcome 不得覆盖取消意图；此时允许 attempt 处于 `leased` 或 `running`，Complete MUST 携带 `termination_result ∈ {graceful, forced, already_exited, kill_failed}`（缺失返回 422 `TERMINATION_RESULT_REQUIRED`）：`graceful|forced` → Task/attempt `cancelled` 且 `termination_confirmed=true`、`execution_cleanup_status='confirmed'`；`already_exited` → Task/attempt `cancelled` 且 `termination_confirmed=true`、`execution_cleanup_status='not_required'`；`kill_failed` → Task/attempt `failed(error_code=kill_failed)`、`termination_confirmed=false`、`execution_cleanup_status='failed'` 且服务端将对应 Daemon 置为 `quarantined`。任务若不携带取消意图（attempt 为 `running`；无取消意图时对 `leased` attempt 的 Complete 返回 409 `STALE_LEASE`），则 outcome `succeeded` → `succeeded`、`cancelled` → `failed(error_code=cancelled)`（D1 状态机不存在 `running → cancelled` 转移，无取消意图时不得进入 `cancelled`；`error_code` 可由上报值覆盖）、`failed` → 可重试且有剩余次数为 `retry_wait` 否则 `failed`；非 `kill_failed` 的正常 Complete 设置 `termination_confirmed=true`，`execution_cleanup_status` 为 `confirmed`（未 Start 即终结则为 `not_required`）。

#### Scenario: 取消意图已提交后上报成功
- **WHEN** 任务处于 `cancelling`（attempt 可为 `leased` 或 `running`），Daemon 随后 Complete 上报 `outcome=succeeded` 且 `termination_result=forced`
- **THEN** 任务与 attempt 终态为 `cancelled`，`termination_confirmed=true`、`execution_cleanup_status='confirmed'`，审计事件 payload 记录上报的原始 outcome 与 `termination_result`

#### Scenario: 终止失败不可静默记为取消成功
- **WHEN** 任务处于 `cancelling`，Daemon Complete 上报 `termination_result=kill_failed`
- **THEN** 任务与 attempt 为 `failed(error_code=kill_failed)`，`termination_confirmed=false`、`execution_cleanup_status='failed'`，对应 Daemon 的 `status` 变为 `quarantined`，后续该 Daemon 的 Claim 返回 409 `DAEMON_QUARANTINED`

#### Scenario: 取消中缺少终止结果
- **WHEN** 任务处于 `cancelling` 时 Complete 未携带 `termination_result`
- **THEN** 返回 422 `TERMINATION_RESULT_REQUIRED`，任务状态与 lease 不变

### Requirement: Attempt 生命周期与单调序号
系统 SHALL 为每个 Task 维护单调递增的 `attempt_no`，每次 Claim 创建一个新的 attempt，其初始状态 MUST 为 `leased`（记录 `daemon_id`、`incarnation_id`、`fence_epoch`、`lease_key_version`）；允许的 attempt 转移为：`leased → running`（Start）、`leased|running → succeeded|failed|cancelled`（Complete）、`leased|running → lease_expired`（Reconciler）。终结状态为 `succeeded`、`failed`、`cancelled`、`lease_expired`，旧的 attempt 记录、错误分类、终止结果、清理状态与时间线 MUST 保留不被覆盖；`(task_id, attempt_no)` 唯一。

#### Scenario: Claim 创建 leased 状态 Attempt，Start 转为 running
- **WHEN** Daemon 成功 Claim 一个 queued 任务，随后调用 Start
- **THEN** Claim 后 attempt 状态为 `leased`、`started_at` 为空；Start 成功后 attempt 状态为 `running`、`started_at` 非空、任务状态为 `running`

#### Scenario: 重试生成新 Attempt（INV-05）
- **WHEN** 第一次 attempt 以可重试错误失败且 `attempt_no < max_attempts`
- **THEN** 旧 attempt 标记为 `failed` 并保留，后续再次 Claim 创建 `attempt_no = 2` 的新 attempt（初始 `leased`），新 attempt 的 `fence_epoch` 严格大于旧值

#### Scenario: 未启动即被取消的 Attempt
- **WHEN** 任务处于 `leased`（attempt 为 `leased`）时被取消，Daemon 以 `termination_result=already_exited` 上报 Complete
- **THEN** 任务与 attempt 均为 `cancelled`，`execution_cleanup_status='not_required'`，`termination_confirmed=true`

#### Scenario: 取消中的 attempt 在 Lease 过期后终结
- **WHEN** 处于 `cancelling` 的 attempt（`leased` 或 `running`）的 lease 过期并被 Reconciler 回收
- **THEN** attempt 标记为 `lease_expired`、`termination_confirmed=false`、`execution_cleanup_status='unknown'`，不产生新 attempt，任务进入 `failed(error_code=cancel_unconfirmed)`（见 Reconciler 要求）

### Requirement: current_attempt_id 生命周期与历史 Attempt 保留
系统 SHALL 仅在 Task 处于活动状态（`leased`、`running`、`cancelling`）时使 `tasks.current_attempt_id` 指向当前尝试；当 Task 进入 `queued`、`retry_wait`、`succeeded`、`failed` 或 `cancelled` 时，释放 Lease（Complete 终结、Complete 进入 `retry_wait`、Reconciler 回收）的事务 MUST 在同一数据库事务内删除 lease 行并把 `tasks.current_attempt_id` 置为 NULL。历史 Attempt MUST 始终保留在 `attempts` 表中不被删除或覆盖；管理面快照 MUST 在 `current_attempt` 为 null 时仍通过 `latest_attempt` 暴露最近一次 Attempt。

#### Scenario: 重试后 current_attempt_id 清空（RH-M1-029）
- **WHEN** Task 的 attempt 1 以可重试错误失败进入 `retry_wait`
- **THEN** 同一事务内 `tasks.current_attempt_id` 为 NULL、lease 行已删除，`attempts` 中保留 attempt 1；任务快照 `current_attempt=null` 且 `latest_attempt.attempt_no=1`；再次 Claim 后 `current_attempt_id` 指向 attempt 2

#### Scenario: 终态后 current_attempt_id 清空
- **WHEN** Task 经 Complete、取消确认或 Reconciler 回收进入 `succeeded`、`failed` 或 `cancelled`
- **THEN** `tasks.current_attempt_id` 为 NULL，历史 Attempt 记录与清理状态仍可经快照 `latest_attempt` 查询，Complete 重放不依赖 `current_attempt_id`

### Requirement: 状态变更的同事务审计事件
系统 SHALL 为每个 Task 维护连续单调递增的 `events.task_seq`（从 1 起，无间隙无重复），每次任务状态转换 MUST 在同一数据库事务内写入一条审计事件，包含 `task_id`、`task_seq`、可空的 `attempt_id`、`kind`、`payload`、`created_at`；`(task_id, task_seq)` 唯一。`task_seq` MUST 在持有 Task 行锁的事务内通过 `tasks.event_seq = tasks.event_seq + 1` 分配，禁止无串行化的 `MAX(task_seq)+1` 取号。`payload` MUST 使用按 `kind` 固定的类型化 Schema（含 `schema_version`、涉及 ID、状态前后值、错误码/退出码、终止结果、`termination_confirmed`、`execution_cleanup_status`、重试与时间字段），MUST NOT 包含 instruction 原文、Lease Token、`Authorization`、secret、环境变量或原始 Agent 输出。

#### Scenario: 单事务原子写入
- **WHEN** 一次状态转换事务提交
- **THEN** 对应审计事件已持久化；若事务回滚，任务状态、`event_seq` 与事件均不出现

#### Scenario: 审计序号连续
- **WHEN** 一个任务经历创建、Claim、Start、Complete 四次转换
- **THEN** 查询该任务事件得到 `task_seq` 恰好为 1、2、3、4 且按序可读，`attempt_id` 在任务级事件上为空、在执行级事件上对应 attempt

#### Scenario: 并发转换下序号不重复
- **WHEN** 同一 Task 上的多个状态转换请求并发到达
- **THEN** 串行化后每个成功转换各获得一个唯一且连续的 `task_seq`，不存在重复或跳号

#### Scenario: 审计事件不泄露敏感输入
- **WHEN** 任务携带包含敏感文本的 instruction、使用 Lease Token 完成状态转换后查询事件
- **THEN** 所有事件的 `payload` 仅含固定白名单字段，不包含 instruction 文本、任何 token、`Authorization` 值或环境变量

### Requirement: 逻辑所有权与物理执行保证边界
系统 SHALL 在规范层面保证：每个 Task 任一时刻至多一个当前权威 Attempt 与 Lease（逻辑所有权）；Lease 过期只撤销逻辑执行权威，不证明物理进程已终止；系统 MUST NOT 在任何 API 响应、审计事件或状态命名中把逻辑回收表述为已确认的物理终止。执行清理状态 MUST 独立于 Task 终态持久化在 attempt 上（`termination_confirmed` 与 `execution_cleanup_status ∈ {not_required, confirmed, unknown, failed}`）并出现在任务快照中；终止已确认只能来自 Daemon 上报的 `termination_result ∈ {graceful, forced, already_exited}` 或正常结束的 Complete；`execution_cleanup_status='confirmed'` 仅表示执行方声明已终止，M1 FakeDaemon 的声明不得作为真实物理隔离证据，M2 Runtime Daemon MUST 在确认进程组与相关资源清理完成之后才可上报终止结果并置 `confirmed`；无法确认时 MUST 以 `failed(cancel_unconfirmed)` 或 `failed(kill_failed)` 显式标记（`termination_confirmed=false`、`execution_cleanup_status='unknown'|'failed'`），且不可自动重试。"至多一个权威 Lease"是 M1 的验证目标，"至多一个运行中 Agent 进程"是 M2 的验证目标，两者 MUST 分别断言。

#### Scenario: Lease 过期不被表述为终止成功
- **WHEN** 运行中任务的 Lease 过期且任务不处于取消状态
- **THEN** Reconciler 仅将 attempt 标记 `lease_expired`（`termination_confirmed=false`、`execution_cleanup_status='unknown'`）并按重试/失败规则推进任务，不产生任何"进程已终止"的确认性事件或状态

#### Scenario: 取消中 Lease 过期
- **WHEN** 任务处于 `cancelling` 且其 Lease 过期被 Reconciler 回收
- **THEN** 任务进入终态 `failed(error_code=cancel_unconfirmed)`，attempt 的 `termination_confirmed=false`、`execution_cleanup_status='unknown'`，审计事件包含 `termination_confirmed=false`，且不安排重试

#### Scenario: 清理状态与终态分离可查
- **WHEN** 任务因 `cancel_unconfirmed` 进入 `failed` 后查询 `GET /v1/tasks/{id}`
- **THEN** 快照的 `current_attempt` 为 null，`latest_attempt` 同时暴露 `termination_confirmed=false` 与 `execution_cleanup_status='unknown'`，不与终态 `failed` 混淆
