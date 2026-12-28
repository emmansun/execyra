## ADDED Requirements

### Requirement: Daemon 身份与 incarnation 注册端点
系统 SHALL 提供 `POST /internal/daemons/register`，认证为 daemon 角色 Bearer token（`daemon_id` 由凭据绑定派生，请求体若携带 `daemon_id` 且不一致 → 403 `DAEMON_IDENTITY_MISMATCH`），请求体为 `{incarnation_id (UUIDv7), version, capabilities, providers}`。注册 MUST 在单事务内先以 `SELECT ... FROM daemons WHERE id=$1 FOR UPDATE` 锁定 Daemon 行再原子更新 `daemons`：`status='quarantined'` → 409 `DAEMON_QUARANTINED`；相同 `incarnation_id` 重复注册 → 200 幂等（刷新 `last_seen_at`、version、capabilities）；不同 `incarnation_id` → 以单写者语义接管，更新 `current_incarnation_id`、`version`、`capabilities`、`registered_at`、`last_seen_at` 并返回 200；同一稳定 daemon_id 的第一版不允许两个进程同时作为当前 incarnation 有效，旧 incarnation 立即失去当前身份，其后续 Claim/Heartbeat/Start/Complete 一律返回 409 `STALE_INCARNATION`，旧 Lease 不被继承、不转移、不延长，等待 TTL 过期后由 Reconciler 回收。Claim 与受控操作 MUST 校验请求 `incarnation_id` 等于 `daemons.current_incarnation_id`：从未注册 → 409 `DAEMON_NOT_REGISTERED`，不一致 → 409 `STALE_INCARNATION`。Claim/Heartbeat/Start/Complete MUST 在提交前持有同一 Daemon 行锁复验当前 incarnation 与状态（线性化以事务提交顺序为准）：Register 先提交则旧 incarnation 的在途 Claim 必须整体回滚并返回 409 `STALE_INCARNATION`；Claim 先提交则其 Lease 在注册提交后立即对旧 incarnation 失效（后续受控请求 409 `STALE_INCARNATION`）。

#### Scenario: 首次注册与幂等重复注册
- **WHEN** 从未注册的 Daemon 以合法 daemon token 调用注册端点，随后以相同 `incarnation_id` 再次调用
- **THEN** 两次均返回 200，`daemons.current_incarnation_id` 等于该 incarnation，`registered_at` 与 `last_seen_at` 已更新，capabilities/version 持久化

#### Scenario: 重启后新 incarnation 接管（RH-M1-021）
- **WHEN** Daemon 以 incarnation I1 注册并 Claim 任务，进程重启后以 I2 注册，随后 I1 凭旧 token 尝试 Heartbeat/Start/Complete
- **THEN** I2 的注册返回 200 并将 `current_incarnation_id` 更新为 I2；I1 的所有受控请求返回 409 `STALE_INCARNATION` 且不修改状态；I1 的旧 Lease 不被 I2 继承，TTL 过期后由 Reconciler 回收；I2 的新 Claim 只能创建新 attempt

#### Scenario: Register 与 Claim 竞争（RH-M1-026）
- **WHEN** 以 I1 身份的在途 Claim 与 I2 的 Register 请求并发到达并重复多轮
- **THEN** 以事务提交顺序线性化：若 Register(I2) 先提交，则 I1 的 Claim 回滚并返回 409 `STALE_INCARNATION`，不创建 attempt/lease/`quota_reservations`；若 Claim(I1) 先提交，则其 Lease 在 I2 注册后立即对 I1 失效；不存在 I2 已为当前而 I1 仍新建 Lease 的结果

#### Scenario: 未注册或伪造身份的拒绝
- **WHEN** Daemon 未先注册即调用 Claim，或请求体 `daemon_id` 与凭据不一致，或 Daemon 状态为 `quarantined`
- **THEN** 分别返回 409 `DAEMON_NOT_REGISTERED`、403 `DAEMON_IDENTITY_MISMATCH`、409 `DAEMON_QUARANTINED`，均不产生任何写入

### Requirement: Daemon 身份与 Claim 端点
系统 SHALL 提供 `POST /internal/claims`，接受 `request_id`（UUIDv7）、`incarnation_id`（UUIDv7）、`capabilities`、`version`、`providers`、`available_slots`（≥1）。`daemon_id` MUST 由认证凭据派生（`api_tokens.daemon_id`），请求体若携带 `daemon_id` 且与认证身份不一致返回 403 `DAEMON_IDENTITY_MISMATCH`；请求 `incarnation_id` 必须等于已注册的当前 incarnation（否则 409 `DAEMON_NOT_REGISTERED`/`STALE_INCARNATION`）。无可领取任务、配额不足、无匹配 provider 或 `available_slots=0` 返回 204；成功返回 200 与 Lease（`task_id`、`attempt_id`、`attempt_no`、`epoch`、`token`、`expires_at`、`provider`、`repo_url`、`ref`、`instruction_sha256`）。成功的 Claim MUST 原子创建状态为 `leased` 的 attempt 与 lease，并在提交前持有 Daemon 行锁复验 incarnation 与 `status='active'`（不满足则整事务回滚返回 409 `STALE_INCARNATION`/`DAEMON_DRAINING`/`DAEMON_QUARANTINED`），只刷新 `daemons.last_seen_at`（**不**更新 `current_incarnation_id`），只返回 provider 属于请求 `providers` 的任务；`status='quarantined'` 返回 409 `DAEMON_QUARANTINED`，`status='draining'` 返回 409 `DAEMON_DRAINING`。

#### Scenario: 成功领取任务
- **WHEN** 队列中有匹配 provider 的 queued 任务，FakeDaemon 已注册当前 incarnation 并以绑定该 daemon_id 的凭据调用 Claim
- **THEN** 返回 200，Lease 字段齐全（token 前缀含 `key_version`），任务变为 `leased` 且 `fencing_epoch` 增加 1，数据库存在状态为 `leased` 的 attempt、`claim_requests`、lease 行与 `quota_reservations` 两行，`daemons.last_seen_at` 已更新且 `current_incarnation_id` 保持注册值

#### Scenario: 无匹配任务或无可用槽位
- **WHEN** 请求的 `providers` 与队列任务不匹配，或 `available_slots` 为 0，或配额不足
- **THEN** 返回 204 且不产生 attempt、不改变配额、不写入 `quota_reservations` 与 `claim_requests`

#### Scenario: 状态限制
- **WHEN** Daemon 处于 `draining` 或 `quarantined` 时调用 Claim
- **THEN** 分别返回 409 `DAEMON_DRAINING` 与 409 `DAEMON_QUARANTINED`，均不创建 attempt

### Requirement: Claim 重放与参数冲突
系统 SHALL 对 `(daemon_id, request_id)` 的重放请求执行确定性响应矩阵且永不创建新 attempt、签发新 Lease、延长 TTL、递增 epoch、增加配额或写事件：请求指纹（含 `incarnation_id`）不一致 → 409 `CLAIM_REQUEST_CONFLICT`；原 attempt 状态 ∈ {`leased`, `running`} 且 lease 有效（`expires_at > clock_timestamp()`）、`current_attempt_id` 与 `fencing_epoch` 匹配且任务非 `cancelling` → 200 返回同一 Lease 与服务端按 lease 的 `key_version` 重算的同一 token（该版本密钥不可用 → 409 `CLAIM_REPLAY_UNAVAILABLE`）；任务已处于 `cancelling` 或带 `cancel_requested_at` → 200 返回相同 Lease 字段并附 `cancel_requested=true`、`task_status='cancelling'`，不授予启动执行授权；原 attempt 已终结 → 409 `CLAIM_SETTLED`（details 含原任务与 attempt 终态元数据）；原 attempt 仍活跃但 lease 已过期、被回收或被重分配（含新 epoch）→ 409 `CLAIM_EXPIRED`。新 incarnation 以旧 `request_id` 重放因指纹不同必然 409 `CLAIM_REQUEST_CONFLICT`，不会继承旧 Lease；旧 incarnation 的重放因 incarnation 不再是当前值返回 409 `STALE_INCARNATION`。已终结/已过期的历史请求在其 `key_version` 密钥被移除后仍按矩阵返回 409 `CLAIM_SETTLED`/`CLAIM_EXPIRED`，不重新签发 token、不恢复所有权。

#### Scenario: 响应丢失重放返回同一 Lease（RH-M1-015）
- **WHEN** Claim 已提交但响应丢失，同一 Daemon（同一当前 incarnation）以完全相同请求重试
- **THEN** 返回 200 与相同 `attempt_id`、`epoch`、`expires_at` 与相同 token，attempt 数量仍为 1

#### Scenario: Claim 成功但尚未 Start 时重放（RH-M1-020）
- **WHEN** Claim 已提交（attempt 为 `leased`、尚未 Start）且响应丢失，Daemon 重放同一请求
- **THEN** 重放命中成功条件并返回 200 同一 Lease；`expires_at` 与首次相同、epoch 不变、配额与 `quota_reservations` 不增加

#### Scenario: 换 incarnation 重放旧 request_id
- **WHEN** 同一 daemon_id 以新 `incarnation_id` 注册后使用旧 `request_id` 调用 Claim
- **THEN** 返回 409 `CLAIM_REQUEST_CONFLICT`，不继承旧 Lease

#### Scenario: 重放旧请求无法恢复所有权（RH-M1-016）
- **WHEN** 原 Lease 过期并被其他 Daemon 以新 epoch 领取后，旧 Daemon 以旧 request_id 重放
- **THEN** 返回 409 `CLAIM_EXPIRED`（已终结则为 `CLAIM_SETTLED`），不签发 Lease、不改变任务与配额

### Requirement: Heartbeat 端点
系统 SHALL 提供 `POST /internal/attempts/{id}/heartbeat`，接受 `epoch`、`token` 与调用方 `incarnation_id`，按全局锁顺序在持有 Daemon 行锁复验 incarnation/status 后，以单次采样 `decision_time = clock_timestamp()` 与所有权 CAS 条件（D4）原子延长 `expires_at`（`decision_time + lease_ttl`）并更新 `heartbeat_at = decision_time`、`daemons.last_seen_at`；成功返回 200，包含新的 `expires_at`、`cancel_requested`（布尔）与 `task_status`。允许续租的 attempt 状态为 `leased`、`running`（任务状态 `leased|running|cancelling`）；所有权不匹配、attempt 状态不允许、token/`key_version` 不匹配或 lease 已过期（含锁等待后跨过到期时刻）返回 409 `STALE_LEASE`；incarnation 不再匹配返回 409 `STALE_INCARNATION`。

#### Scenario: 续租并获知取消意图
- **WHEN** 持有有效 Lease 的 Daemon 在管理面已请求取消后调用 Heartbeat
- **THEN** 返回 200，`expires_at` 已延长且 `cancel_requested=true`、`task_status='cancelling'`

#### Scenario: 过期、伪造或陈旧 incarnation 的所有权
- **WHEN** 请求的 attempt 不存在、epoch/token 不匹配、attempt 状态不允许、incarnation 非当前值，或 lease 已过期/在锁等待后才到达
- **THEN** 分别返回 409 `STALE_LEASE` 或 409 `STALE_INCARNATION`，数据库无任何修改

#### Scenario: leased 状态的 attempt 可续租
- **WHEN** Claim 后尚未 Start（attempt 为 `leased`）的合法 Daemon 调用 Heartbeat
- **THEN** 返回 200 并延长 `expires_at`

### Requirement: Start 端点（leased → running）
系统 SHALL 提供 `POST /internal/attempts/{id}/start`，接受 `epoch`、`token` 与 `incarnation_id`，在事务内按全局锁顺序执行所有权 CAS 后把任务从 `leased` CAS 为 `running`、把 attempt 从 `leased` 转为 `running`、设置 `attempts.started_at`、递增 `tasks.version` 并写审计事件；同一 attempt 已处于 `running` 时重复调用 MUST 幂等返回 200 且不产生重复事件；所有权失败、attempt 状态不允许或 lease 过期返回 409 `STALE_LEASE`；incarnation 陈旧返回 409 `STALE_INCARNATION`；任务处于 `cancelling` 或带 `cancel_requested_at` 时 MUST 拒绝推进并返回 409 `CANCELLATION_REQUESTED`。

#### Scenario: 正常启动
- **WHEN** 合法 Daemon 对 `leased` 任务（attempt 为 `leased`）调用 Start
- **THEN** 返回 200，任务状态变为 `running`，attempt 状态变为 `running`，`started_at` 非空，`version` 递增

#### Scenario: 重复 Start 幂等
- **WHEN** 同一 attempt 以相同 epoch/token 再次调用 Start（任务已 `running`）
- **THEN** 返回 200 且状态不变，不产生重复审计事件

#### Scenario: 取消意图存在或 Lease 已过期时 Start 被拒绝
- **WHEN** 任务已处于 `cancelling`，或 lease 已过期后调用 Start
- **THEN** 分别返回 409 `CANCELLATION_REQUESTED` 与 409 `STALE_LEASE`，任务与 attempt 状态不变

### Requirement: Complete 端点（服务端终态裁决、结果指纹幂等与原始结果重放）
系统 SHALL 提供 `POST /internal/attempts/{id}/complete`，接受 `epoch`、`token`、`incarnation_id`、`outcome`（`succeeded|failed|cancelled`）、可选 `exit_code`、`error_code`、`termination_result`。若 attempt 仍活跃（`running`，或任务有取消意图时的 `leased`）：MUST 在同一事务内按全局锁顺序执行所有权 CAS（失败 409 `STALE_LEASE`，incarnation 陈旧 409 `STALE_INCARNATION`），若任务带取消意图则按任务生命周期的取消裁决（验证 `termination_result`，缺失返回 422 `TERMINATION_RESULT_REQUIRED`），否则按 outcome 与失败分类裁决；随后计算并存储 `result_fingerprint = SHA-256(canonicalJSON(outcome, error_code, exit_code, termination_result))`、`committed_task_status`、`termination_confirmed`、`execution_cleanup_status`，删除 lease 行并把 `tasks.current_attempt_id` 置为 NULL、按 `quota_reservations` 释放配额恰好一次、写审计事件，并返回提交结果信封 `{attempt_id, completion_accepted:true, idempotent_replay:false, committed_outcome, committed_task_status, attempt_status, error_code, exit_code, termination_result, termination_confirmed, execution_cleanup_status, result_fingerprint, finished_at, current_task_status}`。若 attempt 已终结：先 MUST 校验认证 daemon_id 等于 `attempts.daemon_id`、`SHA-256(token)` 等于 `attempts.lease_token_hash` 且 `key_version` 匹配（否则 409 `STALE_LEASE`），并要求请求 `incarnation_id` 等于当前已注册值（否则 409 `STALE_INCARNATION`）且等于 `attempts.incarnation_id`（当前 incarnation 复用旧 attempt 的 token → 409 `STALE_LEASE`，不得冒用）；随后按是否存在已提交的原始 Complete 结果分支：`attempts.result_fingerprint IS NULL`（由 Reconciler `lease_expired` 等非 Complete 路径终结）MUST 返回 409 `STALE_LEASE`，不写状态、不写事件、不重复释放配额；仅当 `result_fingerprint IS NOT NULL` 时比较指纹：一致 → 200 返回**原始提交结果信封**（由 attempt 持久化字段重建，`idempotent_replay:true`，`committed_*` 为首次提交时的值，`current_task_status` 为附加现时状态），不改状态、不写事件；不一致 → 409 `ALREADY_FINALIZED`。MUST NOT 仅凭 attempt 终态字面值判定是否允许重放。已终结重放仅为只读幂等响应：旧 incarnation 的一切 Complete（含重放）返回 409 `STALE_INCARNATION`，新 incarnation 不得复用旧 attempt 的 token；M1 不新增跨 incarnation 的内部历史结果查询端点，历史结果通过管理面 `GET /v1/tasks/{id}` 的 `latest_attempt` 等只读快照恢复。

#### Scenario: 成功完成
- **WHEN** 合法 Daemon 在无取消意图时对 `running` attempt 上报 `outcome=succeeded`
- **THEN** 返回 200 与 `committed_outcome=succeeded`、`committed_task_status=succeeded`、`idempotent_replay=false`、`termination_confirmed=true`，任务与 attempt 均为 `succeeded`，lease 行被删除，配额释放一次，审计事件可查

#### Scenario: Complete 与 Cancel 竞争（RH-011）
- **WHEN** Complete 与 Cancel 在重复多轮竞争测试中以屏障同时到达
- **THEN** 每轮只产生一个合法终态（`succeeded` 或 `cancelled`，不存在双终态），配额只释放一次，冲突方收到 409 或当前快照

#### Scenario: 旧 epoch 提交被拒绝
- **WHEN** 已被 Fencing 的旧 attempt 调用 Complete
- **THEN** 返回 409 `STALE_LEASE`，不影响新 attempt 与任务状态

#### Scenario: 租约过期回收后的迟到 Complete（RH-M1-027）
- **WHEN** attempt 已由 Reconciler 标记为 `lease_expired`（`result_fingerprint` 为 NULL），原 Daemon 持旧 token 发送 Complete
- **THEN** 返回 409 `STALE_LEASE`，不写入 `result_fingerprint`、不写事件、任务状态与配额不变

#### Scenario: 新 incarnation 不得复用旧 attempt 的 token 重放 Complete
- **WHEN** I1 以 `outcome=succeeded` Complete 某 attempt（`result_fingerprint` 非空）后，Daemon 以 I2 注册成为当前 incarnation，随后用该 attempt 的旧 token 发送相同的 Complete 请求；同时 I1 也尝试重放该 Complete
- **THEN** I2 的请求返回 409 `STALE_LEASE`、I1 的请求返回 409 `STALE_INCARNATION`，均不返回原始结果信封、不改变状态与事件；I2 只能通过管理面 `GET /v1/tasks/{id}` 快照（`latest_attempt`）只读获取历史结果

#### Scenario: 重复提交返回原始提交结果而非当前快照
- **WHEN** 某 attempt 以 `failed(timeout)` 提交后任务经重试由新 attempt 成功，旧 Daemon 重放完全相同的原始 Complete 请求（同 outcome/error_code/exit_code/termination_result）
- **THEN** 返回 200 与首次的结果信封（`idempotent_replay=true`、`committed_outcome=failed`、`committed_task_status=retry_wait`、`attempt_status=failed`），同时 `current_task_status=succeeded` 仅作现时参考；不产生新事件、不改变任何状态

#### Scenario: 重复提交指纹冲突
- **WHEN** attempt 已终结后到达具有不同 outcome/error_code/exit_code/termination_result 的 Complete
- **THEN** 返回 409 `ALREADY_FINALIZED`，不改状态、不写事件

#### Scenario: 旧 attempt 永远不能改变 Task 状态
- **WHEN** 用一个已终结 attempt 的合法 token 提交不同结果，或在任务已被新 attempt 接管后提交任何结果
- **THEN** 前者 409 `ALREADY_FINALIZED`、后者 409 `STALE_LEASE`，任务状态与 version 不变

#### Scenario: leased 状态的 attempt 确认取消
- **WHEN** 任务处于 `cancelling` 且 attempt 仍为 `leased`，Daemon 以 `termination_result=already_exited` 调用 Complete
- **THEN** 返回 200，任务与 attempt 为 `cancelled`，`execution_cleanup_status='not_required'`、`termination_confirmed=true`

### Requirement: 事件上传端点占位契约
系统 SHALL 注册路由 `POST /internal/attempts/{id}/events`，在 M1 阶段对已认证的 daemon 请求返回 501 `NOT_IMPLEMENTED`（不产生任何写入）。该端点在 M2 的语义已在 design D13 冻结：批量上传按所有权 CAS 校验、`(attempt_id, daemon_seq)` 去重（同指纹重复 → 200 幂等、不同 payload → 409 `EVENT_CONFLICT`）、payload ≤16KiB/事件且遵循固定安全 Schema、批量 ≤200 条且请求体 ≤1MiB、过载返回 429/503 并带 `Retry-After`。

#### Scenario: M1 占位行为
- **WHEN** 合法 daemon token 调用事件上传端点
- **THEN** 返回 501 `NOT_IMPLEMENTED` 且 `events` 表无新增行
