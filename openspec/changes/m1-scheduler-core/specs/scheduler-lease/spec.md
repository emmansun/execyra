## ADDED Requirements

### Requirement: 原子 Claim 与唯一有效 Lease
系统 SHALL 仅在 Claim 幂等前置判定未命中（见 Claim 幂等要求：先取 `(daemon_id, request_id)` 事务级 advisory lock 并查询 `claim_requests`，命中即只读重放、不申请任何表行锁）后，在单个数据库事务内按全局锁顺序（Task → Attempt → Lease → Quota 按 `scope_key` 升序 → Daemon）完成：以 `FOR UPDATE SKIP LOCKED` 选出可运行的 `queued` 任务（`next_run_at <= clock_timestamp()` 且 `cancel_requested_at IS NULL`，按 `priority DESC, created_at ASC`）、对已锁定的 Task 行执行 `fencing_epoch = fencing_epoch + 1`、创建状态为 `leased` 的 attempt、写入/更新 lease、锁定配额行校验容量并写入 `quota_reservations` 与递增 `in_use`、写入 `claim_requests`、持有 Daemon 行锁（`FOR UPDATE`）复验 `current_incarnation_id = 请求 incarnation_id` 且 `status='active'` 后更新 `last_seen_at`、将任务 CAS 为 `leased`（`version+1`）并写审计事件；incarnation 不匹配、`draining` 或 `quarantined` 时整个事务 MUST 回滚并返回 409 `STALE_INCARNATION`/`DAEMON_DRAINING`/`DAEMON_QUARANTINED`（不创建 attempt/lease/`quota_reservations`/`claim_requests`，不更新任务）；配额不足时整个事务回滚。与 `POST /internal/daemons/register` 通过 Daemon 行锁串行化，并以事务提交顺序线性化。任一时刻同一 Task 至多存在一行 lease（至多一个有效所有权），超额领取 MUST 为零。

#### Scenario: 并发 Claim 不重复不丢失（RH-002）
- **WHEN** 100 个 queued 任务、20 个并发 Claim 请求同步起跑（多连接池/多进程驱动）
- **THEN** 每个任务恰被一个请求成功领取，总领取数为 100，无任务存在双 Lease、无重复 attempt，未领取到任务的请求返回 204

#### Scenario: 无可用任务或配额不足
- **WHEN** 队列中没有满足条件的任务，或 `available_slots=0`，或配额不足，或无匹配 provider
- **THEN** Claim 返回 204 且不产生 attempt、不改变配额、不新增 `quota_reservations`、不在 `claim_requests` 留下记录

#### Scenario: 取消不能被并发 Claim 绕过（RH-M1-018）
- **WHEN** 对 queued 任务的 Cancel 请求与 Claim 请求以屏障同步并发到达
- **THEN** 若 Cancel 先提交则任务为 `cancelled` 且 Claim 不选中它；若 Claim 先提交则 Cancel 观察到 `leased` 并转为 `cancelling`；两种结果都不允许任务出现被取消后仍被领取或既 `cancelled` 又存在有效 lease

#### Scenario: Register 与 Claim 竞争（RH-M1-026）
- **WHEN** Daemon 当前 incarnation 为 I1，I1 的在途 Claim 与 I2 的 Register 请求以屏障并发到达并重复多轮
- **THEN** 以事务提交顺序线性化：若 Register(I2) 先提交，则 I1 的 Claim 必须整体回滚并返回 409 `STALE_INCARNATION`，不创建 attempt、lease 或 `quota_reservations`；若 Claim(I1) 先提交，则该 Claim 发生在新注册之前，I2 注册后其 Lease 立即对 I1 失效（I1 后续受控请求返回 409 `STALE_INCARNATION`）并等待 TTL 回收；全程无死锁、无配额泄漏，不存在 I2 已为当前而 I1 仍新建 Lease 的结果

### Requirement: Claim 幂等、请求指纹与重放矩阵
系统 SHALL 以 `(daemon_id, request_id)` 为主键保存 `claim_requests`（与领取在同一事务插入），并以 canonical JSON 计算 `request_hash`（包含 `incarnation_id`、排序去重的 `providers`、`available_slots`、规范化 `capabilities`、`version`，不含 `request_id`）。同一 `(daemon_id, request_id)` 的重复请求 MUST NOT 创建新 attempt、MUST NOT 签发新 Lease、MUST NOT 延长 Lease TTL、MUST NOT 递增 `fencing_epoch`、MUST NOT 增加配额或写事件。判定规则：`request_hash` 不一致 → 409 `CLAIM_REQUEST_CONFLICT`；原 attempt 状态 ∈ {`leased`, `running`} 且 lease 仍归属该 attempt、`task.current_attempt_id` 与 `task.fencing_epoch` 匹配且 `lease.expires_at > clock_timestamp()`、任务未处于 `cancelling` → 200 返回与首次完全一致的 Lease（token 按 lease 的 `key_version` 由服务端重算）；若任务处于 `cancelling` 或带 `cancel_requested_at` → 200 返回相同 Lease 字段并附 `cancel_requested=true` 与 `task_status='cancelling'`，不授予启动执行授权；attempt 已终结 → 409 `CLAIM_SETTLED` 并附带原任务/attempt 终态元数据；attempt 仍活跃但 lease 已过期或被重分配/新 epoch → 409 `CLAIM_EXPIRED`。Claim MUST 在取得任何表行锁之前对 `(daemon_id, request_id)` 获取事务级 advisory lock（`pg_advisory_xact_lock`，随事务提交/回滚自动释放；仅串行化同一请求的并发，不参与表行锁顺序、不与 D17 形成环）并先查询 `claim_requests`：已存在则直接进入只读重放矩阵（不锁 Task、不选任务、不创建 attempt、不预占配额、不写事件）；不存在才执行正常 Claim 事务并在事务末尾插入 `claim_requests`。`claim_requests` 主键唯一约束 MUST 保留作为最终保护：残余并发冲突（`23505`）回滚后进入重放路径，不得仅依赖先查后插。已终结/已过期的历史请求在其 `key_version` 密钥被移除后仍按矩阵返回 409 `CLAIM_SETTLED`/`CLAIM_EXPIRED`，不重新签发 token、不恢复所有权。

#### Scenario: 响应丢失后重放返回同一 Attempt（RH-M1-015）
- **WHEN** Claim 事务已提交但 HTTP 响应丢失，Daemon 以相同 `request_id`、相同参数重试
- **THEN** 返回 200 与相同的 `task_id`、`attempt_id`、`epoch`、`expires_at` 及同一 token，数据库仍只有该任务一条 attempt 且 epoch 不变

#### Scenario: Claim 成功但尚未 Start 时重放（RH-M1-020）
- **WHEN** Claim 已提交（attempt 为 `leased`、尚未 Start）且响应丢失，Daemon 重放同一请求
- **THEN** 重放命中成功条件并返回 200 同一 Lease；`expires_at` 与首次完全相同（不延长 TTL）、`fencing_epoch` 不变、attempt 与 `quota_reservations` 数量不增加

#### Scenario: 取消意图存在时的重放
- **WHEN** 任务在 Claim 提交后被取消为 `cancelling`，Daemon 以原 `request_id` 重放
- **THEN** 返回 200 的原 Lease 字段并带 `cancel_requested=true`、`task_status='cancelling'`，后续 Start 返回 409 `CANCELLATION_REQUESTED`，该响应不授予继续执行的授权

#### Scenario: 同 request_id 并发重试
- **WHEN** 同一 `(daemon_id, request_id)` 的 20 个 Claim 请求并发到达
- **THEN** 只创建一个 attempt，成功响应返回同一个 Lease；其余请求经前置判定与 advisory lock 串行化后直接走只读重放，不产生额外 attempt、配额变化、Task 锁或 `quota_reservations` 写入

#### Scenario: 同 request_id 不同参数
- **WHEN** 复用同一 `request_id` 但改变 `providers`、`available_slots`、`incarnation_id` 或 `capabilities`
- **THEN** 返回 409 `CLAIM_REQUEST_CONFLICT`，不修改任何状态

#### Scenario: 租约被重分配后重放旧请求（RH-M1-016）
- **WHEN** 原 Lease 已过期并被回收、另一 Daemon 已取得新 epoch 的 Lease 后，旧 Daemon 以旧 `request_id` 重放
- **THEN** 返回 409 `CLAIM_EXPIRED`（若原 attempt 已终结则 409 `CLAIM_SETTLED`），不签发 Lease、不创建 attempt、旧请求永远无法恢复所有权

#### Scenario: 已终结 Attempt 的重放
- **WHEN** 原 attempt 已处于 `succeeded|failed|cancelled|lease_expired` 后以同一 `request_id` 重放
- **THEN** 返回 409 `CLAIM_SETTLED`，details 包含原 `task_id`、`attempt_id`、`attempt_status`、`task_status`、`error_code`，数据库无写入

### Requirement: 确定性 Lease Token、key_version 轮换与 HMAC 非授权原则
系统 SHALL 以 `token = "k" || key_version || "." || base64url(HMAC-SHA256(secret[key_version], "v2|" || key_version || "|" || task_id || "|" || attempt_id || "|" || daemon_id || "|" || epoch))` 确定性派生 Lease Token，绑定 key_version、task_id、attempt_id、daemon_id 与 fencing epoch；`leases.key_version` 与 `attempts.lease_key_version` MUST 记录签发版本，数据库在 `leases.token_hash` 与 `attempts.lease_token_hash` 仅保存 `SHA-256(token)` 哈希，任何表列 MUST NOT 含明文 token。校验时 MUST 按记录中的 `key_version` 选择密钥并常量时间比较。密钥轮换规则：`current` 版本与 `previous` 版本共存，所有 API 实例使用相同的密钥与版本号；轮换窗口 MUST 覆盖所有仍有效且以旧 `key_version` 签发的 Lease；有效 Lease 在轮换过程中 MUST 仍能 Heartbeat/Complete；存在引用未配置密钥版本的有效 Lease 时启动自检 MUST 失败（fail fast）；仅当记录的 `key_version` 密钥对任一仍可能被重放的活跃 Lease 不可用时返回 409 `CLAIM_REPLAY_UNAVAILABLE`。历史已终结/已过期的 Claim 记录不要求保留旧密钥：旧密钥移除后重放返回 409 `CLAIM_SETTLED`/`CLAIM_EXPIRED`，不签发 token、不恢复所有权。HMAC 校验仅是必要条件，任何授权判定 MUST 同时通过任务当前 attempt、`tasks.fencing_epoch`、Lease 归属、incarnation、token 哈希、数据库时间与状态允许条件的 CAS 校验。

#### Scenario: Token 确定性、含 key_version 且不入库明文
- **WHEN** 对同一 `(task_id, attempt_id, daemon_id, epoch, key_version)` 重复派生 token，并检查数据库表
- **THEN** 派生结果一致且以 `k<key_version>.` 为前缀，数据库中只存在哈希值与 key_version，任何列不含明文 token

#### Scenario: 有效 Lease 不受密钥轮换影响（RH-M1-025）
- **WHEN** 以 key_version=1 签发的 Lease 仍有效时，API 以 key_version=2 为当前密钥、保留 key_version=1 为 previous 重启/部署
- **THEN** 该 Lease 的 Heartbeat 与 Complete 成功，重放可重算同一 token；之后的新 Claim 使用 key_version=2 签发

#### Scenario: 历史已终结 Claim 的重放不依赖旧密钥（RH-M1-030）
- **WHEN** 以 key_version=1 签发的 Lease 已终结（或已过期回收）后移除 key_version=1 密钥、仅保留 key_version=2 启动 API，再以该历史 `request_id` 重放 Claim
- **THEN** 启动自检通过（无有效 Lease 引用 k1），重放返回 409 `CLAIM_SETTLED`（若历史请求已过期回收则 `CLAIM_EXPIRED`），不签发 token、不创建 attempt、不恢复所有权

#### Scenario: 签名合法但 Lease 已失效
- **WHEN** 旧 attempt 持有一个 HMAC 校验通过的 token，但其 lease 行已被删除或 `expires_at` 已过
- **THEN** 所有受控操作返回 409 `STALE_LEASE`，签名合法性不构成授权

#### Scenario: 引用了未知密钥版本的启动被拒绝
- **WHEN** 数据库中仍有 `key_version=1` 的有效 lease，而 API 仅配置了 key_version=2 且无 previous
- **THEN** API 启动自检失败并报告缺失的 key_version，不开始监听

### Requirement: Task 级 Fencing Epoch 与所有权 CAS
系统 SHALL 以 `tasks.fencing_epoch` 为 epoch 的唯一权威来源（初始 0，每次成功 Claim 在已锁定的 Task 行内自增并写入新 attempt 与 lease），同一 Task 的 epoch 严格单调递增且不因 lease 行删除而回退。所有权敏感的写操作（Heartbeat、Start、Complete）MUST 在同一事务内按全局锁顺序以 CAS 同时验证：请求的 attempt 存在且状态属于该操作允许集合（Heartbeat：`leased|running`；Start：`leased`（已 `running` 的同一 attempt 幂等 200）；Complete：`running` 或任务有取消意图时的 `leased`）、`tasks.current_attempt_id` 等于该 attempt、`tasks.fencing_epoch` 等于请求 epoch、lease 行归属该 attempt 且 `owner_daemon_id` 等于认证 Daemon、在持有 Daemon 行锁（`SELECT ... FROM daemons WHERE id=$1 FOR UPDATE`）后复验请求 incarnation 同时等于 `attempts.incarnation_id` 与 `daemons.current_incarnation_id`（否则 409 `STALE_INCARNATION`；未注册 409 `DAEMON_NOT_REGISTERED`；`quarantined` 409 `DAEMON_QUARANTINED`）且 `daemons.status IN ('active','draining')`、`lease.token_hash` 等于请求 token 的哈希（常量时间比较，key_version 匹配）、取得全部相关行锁后单次采样 `decision_time = clock_timestamp()` 且 `leases.expires_at > decision_time`、任务状态允许该操作；任一不满足返回 409（`STALE_LEASE`、`STALE_INCARNATION` 或 `DAEMON_QUARANTINED`）且不修改任何状态。Daemon incarnation 校验 MUST 在事务内持 Daemon 行锁完成，不得只在认证中间件中检查一次。已终结 Attempt 的幂等 Complete Replay 同样要求请求 incarnation 等于当前已注册值且等于 `attempts.incarnation_id`（旧 incarnation 409 `STALE_INCARNATION`；当前 incarnation 复用旧 attempt 的 token 409 `STALE_LEASE`），不得由新 incarnation 冒用旧 token。

#### Scenario: Epoch 单调递增（含释放后重建）
- **WHEN** 同一任务经历 Claim → 终结 → 再 Claim，或 Claim → Lease 过期回收 → 再 Claim
- **THEN** 每次新 Claim 产生的 `fencing_epoch` 严格大于该任务所有历史值

#### Scenario: 旧执行者被 Fencing（RH-004）
- **WHEN** Daemon A 持 epoch=1，其心跳暂停导致 lease 过期并被 Reconciler 回收，Daemon B 取得 epoch=2，随后 A 尝试 Heartbeat、Start、Complete
- **THEN** A 的受控写全部返回 409（`STALE_LEASE` 或 `STALE_INCARNATION`），B 正常执行并可完成，任务终态与 B 的 attempt 一致

#### Scenario: 过期边界以取得行锁后的数据库时间为准（RH-010/RH-M1-024）
- **WHEN** 在租约到期边界前后分别发送 Heartbeat（含一个事务在 `expires_at` 之后才取得行锁的锁等待场景），且 Daemon 本地时钟被人为偏移
- **THEN** 判定只使用取得行锁后的 `clock_timestamp()`：锁等待跨过到期时刻的请求被拒绝（409 `STALE_LEASE`），边界处只有一方成功；客户端时钟偏差不改变判定结果

### Requirement: 配额预占（quota_reservations）、单次释放与对账
系统 SHALL 在 Claim 事务内对 `global` 与 `provider:<name>` 两个作用域的受管配额行（行存在时执行准入检查，否则视为不限）按 `scope_key` 升序加 `FOR UPDATE` 检查准入；仅当 `in_use < limit` 时才允许准入（`in_use >= limit` 拒绝），通过后对每个实际预占的作用域写入 `quota_reservations(attempt_id, scope_key)` 并使对应 `in_use` 加 1，该表是配额预占的唯一持久化凭证与作用域快照。释放 `release(attempt_id)` MUST 只在删除 lease 行的同一事务内执行，按 `DELETE FROM quota_reservations WHERE attempt_id=$1 RETURNING scope_key` 返回的行逐项递减 `in_use`，第二次调用影响 0 行即不递减，从而保证每个槽位至多释放一次、不泄漏，并严格按 Claim 时刻记录的作用域释放（不依赖当前配额配置）。数据库约束 MUST 仅为 `CHECK (in_use >= 0)` 与 `CHECK (limit >= 0)`，MUST NOT 设 `in_use <= limit`（否则配置降额会被数据库拒绝）：`limit` 是新任务准入限制，允许 `in_use > limit`，降低 `limit` 不自动取消或驱逐既有预占与运行中任务；`quota_reservations.attempt_id` 与 `scope_key` MUST 分别外键引用 `attempts(id)` 与 `quotas(scope_key)`（被预占引用的 Quota 行不可删除），`leases.attempt_id` MUST 唯一。数据库 `quotas` 表是运行时权威：启动时默认仅补插缺失作用域（`QUOTA_SYNC=true` 才按配置更新已有 `limit` 且从不重置 `in_use`），多实例启动不得互相覆盖。系统 MUST 提供 `VerifyQuotaInvariants`（每个 scope 的 `quotas.in_use` 等于 `quota_reservations` 中该 scope 的行数）；检查 MUST 在单个一致性快照内完成（在 `REPEATABLE READ READ ONLY` 事务中读取 `quotas` 与 `quota_reservations` 聚合后再比较），避免多实例并发 Claim/Complete 时跨语句读取不同时间点造成误报；API 启动时执行且不一致即拒绝启动（fail fast）。

#### Scenario: 并发配额不超售（RH-009）
- **WHEN** `provider:<name>` 配额为 1、存在多个可领取任务、20 个并发 Claim 同步起跑
- **THEN** 任意时刻有效执行数（lease 行数）≤ 1，其余请求返回 204，且完成/取消/回收后 `in_use` 与 `quota_reservations` 行数正确回到 0

#### Scenario: 配额释放仅一次（RH-011/Complete vs Reconciler）
- **WHEN** 同一任务先经 Complete 终结，随后 Cancel 与 Reconciler 并发或重复处理，或 Complete 与 Reconciler 同时竞争
- **THEN** 该任务的 `quota_reservations` 只被删除并递减一次，`in_use` 不出现负值或重复递减

#### Scenario: 配额配置变更后按原始预占作用域释放（RH-M1-022）
- **WHEN** 任务在 `global` 与 `provider:codex` 作用域下被 Claim 预占，随后配额配置被修改（例如新增/调整其他 provider 行或调整 `global` 限额），任务 Complete 终结
- **THEN** 释放严格按 `quota_reservations` 记录的两条作用域回减，`in_use` 回到预占前值且 `VerifyQuotaInvariants` 通过

#### Scenario: 配额 limit 动态降低（RH-M1-028）
- **WHEN** 某 scope 的 `in_use` 为 8、`limit` 为 10，数据库将 `limit` 更新为 5，随后在既有 Lease 仍有效时发起新 Claim，并让既有任务 Complete 后再发起 Claim
- **THEN** 更新 `limit=5` 成功（不被数据库约束拒绝）；既有 Lease 的 Heartbeat/Complete 不受影响；新 Claim 返回 204 且不新增 `quota_reservations`；释放后 `in_use` 自然下降，当其 < limit 时可再次 Claim，`VerifyQuotaInvariants` 通过

#### Scenario: 配额对账启动 fail fast
- **WHEN** 测试人为把 `quotas.in_use` 改为与 `quota_reservations` 聚合数不一致后启动 API
- **THEN** API 启动失败并输出不一致的 scope_key 与期望/实际值，不开始监听

#### Scenario: 配额对账不被并发写入误报
- **WHEN** 已有 API 实例并发执行 Claim/Complete 写入期间，另一实例启动并执行 `VerifyQuotaInvariants`
- **THEN** 对账在单一 `REPEATABLE READ READ ONLY` 快照中读取 `quotas` 与 `quota_reservations` 并比较，不因跨语句读取不同时间点而误报；若人为制造真实不一致仍 fail fast 并报告 scope

### Requirement: 失败分类、退避与重试边界
系统 SHALL 按以下规则安排重试：仅当错误码属于可重试集合且 `attempt_no < max_attempts` 时进入 `retry_wait`。退避参数为 `initial=30s`、`multiplier=4`、`max=300s`、`jitter=±0.2`：`base(n)=min(30s×4^(n-1), 300s)`，`delay=base(n)×(1+u)`（`u∈[-0.2,+0.2]`），带符号的 `jitter_ms` 与实际 `next_run_at` 写入审计事件；`max_attempts=3` 时仅使用 30s±20%（第 1 次失败后）与 120s±20%（第 2 次失败后）两档，300s 仅为封顶值。可重试集合：`lease_expired`（受执行安全策略约束）、`transient`、`provider_error`、`timeout`，以及默认开启且可配置的 `process_exit`（`EXECYRA_RETRY_ON_PROCESS_EXIT`）；不可重试集合：`setup_error`、`validation`、`invalid_config`、`auth_failed`、`cancelled`、`kill_failed`、`cancel_unconfirmed`，不可重试或次数耗尽时任务进入 `failed(error_code=...)` 并在事件中标记 `retry_exhausted=true`（若为次数耗尽）。

#### Scenario: 三次失败后不再重试且档位正确（RH-006）
- **WHEN** FakeDaemon 连续以 `timeout` 失败且 `max_attempts=3`，seed 固定
- **THEN** 恰好产生 3 个 attempt；第 1、2 次失败后分别处于 `retry_wait`，其 `jitter_ms` 位于 `[-0.2×base, +0.2×base]` 且 `next_run_at - failed_at` 落在 `[0.8×base, 1.2×base]`（base 依次 30s、120s）；第 3 次失败后任务为 `failed` 且不再被 Claim

#### Scenario: 不可重试失败直接终结
- **WHEN** Daemon 上报 `setup_error`、`auth_failed`、`kill_failed` 或 `process_exit` 且配置关闭了 `process_exit` 重试
- **THEN** 任务直接进入 `failed`（`error_code` 为对应分类），不进入 `retry_wait`

#### Scenario: 重试到期后重新可领取
- **WHEN** `retry_wait` 任务到达 `next_run_at` 且 Reconciler 扫描（或直接驱动 `ReconcileOnce`）
- **THEN** 任务转为 `queued` 并可被下一次 Claim 领取，产生 `attempt_no` 递增且 `fencing_epoch` 严格增大的新 attempt

#### Scenario: 超过 3 次时使用封顶档位
- **WHEN** `max_attempts=5` 且连续失败至第 4 次
- **THEN** 第 3 次及之后的失败后 `base` 均为 300s（不再增长），且 delay 仍落在 ±20% 范围内

### Requirement: Reconciler 回收过期 Lease
系统 SHALL 周期性（默认 10s，可配置，且提供单次执行入口）以无锁查询选取 `leases.expires_at <= clock_timestamp()` 的候选，并在每个独立事务内按全局锁顺序处理：锁 Task 行（`FOR UPDATE SKIP LOCKED`，取不到则跳过）→ 锁 Attempt → 锁 Lease 并在持锁后以单次采样 `decision_time = clock_timestamp()` 复检过期（不再过期则回滚跳过）→ 按 `scope_key` 升序锁配额行；随后将 attempt 标记为 `lease_expired`（`finished_at=decision_time`、`termination_confirmed=false`、`execution_cleanup_status='unknown'`、`result_fingerprint` 保持 NULL）、按 `quota_reservations` 删除预占并释放配额一次、在同事务内删除 lease 行并把 `tasks.current_attempt_id` 置为 NULL、写审计事件，并决定任务去向：若任务带 `cancel_requested_at` 或处于 `cancelling` → `failed(error_code=cancel_unconfirmed)`（不可重试，审计事件含 `termination_confirmed=false`）；否则若 `attempt_no < max_attempts` → `retry_wait` 并按退避设 `next_run_at`；否则 → `failed(error_code=lease_expired)`。同时将到期 `retry_wait`（`next_run_at <= clock_timestamp()`）任务按锁顺序 CAS 为 `queued`。同一 lease 被并发回收时 MUST 只有一方生效。Reconciler 产生的终态没有原始 Complete 提交结果，迟到的 Complete MUST 返回 409 `STALE_LEASE`（不得作为可重放结果）。

#### Scenario: Daemon 崩溃后 Lease 超时恢复（RH-003 服务端）
- **WHEN** Daemon A 领取任务后消失且不再续租，lease TTL 到期、Reconciler 扫描
- **THEN** 旧 attempt 被标记 `lease_expired` 且 `termination_confirmed=false`、`execution_cleanup_status='unknown'`，任务按剩余次数进入 `retry_wait` 或 `failed(lease_expired)`；新 attempt 生成时 `fencing_epoch` 严格递增且 `attempt_no` 不超过 `max_attempts`

#### Scenario: Complete 与 Reconciler 竞争（RH-M1-017）
- **WHEN** Reconciler 回收某过期 lease 与 Daemon 的 Complete 以屏障同时到达
- **THEN** 只有一方生效：若 Complete 先提交则任务按上报结果终结；若回收先提交则 Complete 返回 409 `STALE_LEASE`（无 `result_fingerprint`，不可重放）；不存在双重终态，配额只释放一次

#### Scenario: 过期回收后的迟到 Complete（RH-M1-027）
- **WHEN** Reconciler 已将 attempt 标记为 `lease_expired` 并删除 lease 后，原 Daemon 持旧 token 发送 Complete
- **THEN** 返回 409 `STALE_LEASE`，不写入 `result_fingerprint`、不写事件、不改变任务状态、不重复释放配额

#### Scenario: 回收后 current_attempt_id 清空（RH-M1-029）
- **WHEN** Reconciler 回收过期 Lease 使任务进入 `retry_wait`、`queued` 或终态
- **THEN** 回收事务内 `tasks.current_attempt_id` 被置为 NULL，`attempts` 仍保留该 attempt 的完整记录，任务快照 `current_attempt` 为 null 且 `latest_attempt` 指向它

#### Scenario: Claim / Complete / Reconciler 并发无死锁无泄漏（RH-M1-023）
- **WHEN** 多进程驱动并发执行 Claim、Complete、Cancel 与 `ReconcileOnce` 多轮
- **THEN** 不出现未处理的死锁/序列化失败残留，结束后无锁等待、无配额泄漏、`VerifyQuotaInvariants` 通过、每个任务至多一个权威 Lease

#### Scenario: 服务重启后任务不丢失
- **WHEN** `execyra-api` 进程被重启
- **THEN** 所有未终结任务的状态、version、attempt、lease 与事件仍然存在，并可被后续 Claim/Complete/Reconcile 正确处理

### Requirement: 事务冲突与幂等重放区分
系统 SHALL 按 PostgreSQL SQLSTATE 对事务错误分类处理：`40001`（serialization_failure）与 `40P01`（deadlock_detected）在服务端有界重试整个事务（指数小退避，最多 3 次），MUST NOT 因此创建新 attempt 或重复扣减配额，重试耗尽返回 503 `TX_CONFLICT_RETRY_EXHAUSTED`，调用方以同一 `request_id` 重试并命中幂等路径；`23505`（unique_violation）MUST NOT 统一盲目重试，而按约束分类：`claim_requests` 主键冲突回滚后进入重放矩阵（使用 D3 前置 advisory lock 时通常不会到达此分支，唯一约束仍为最终保护），`idempotency_keys` 主键冲突回滚后进入幂等创建查重，`attempts(task_id, attempt_no)`、`events(task_id, task_seq)`、`leases` 主键、`quota_reservations` 主键冲突视为实现缺陷信号、回滚并返回 500 `INTERNAL`。HTTP 响应丢失同理只触发请求重放，不触发任务重试。

#### Scenario: 事务冲突重试不产生额外 Attempt（RH-M1-019）
- **WHEN** 测试以并发事务在 `claim_requests` 主键或 Task 行上制造冲突/序列化失败后由服务端处理 Claim
- **THEN** 最终数据库该任务只有 1 个 attempt，配额只预占 1 次，调用方收到的响应与无冲突时等价

#### Scenario: 非暂时性唯一冲突不盲目重试
- **WHEN** 测试人为制造 `(task_id, attempt_no)` 或 `events(task_id, task_seq)` 唯一冲突
- **THEN** 服务端回滚该事务并返回 500 `INTERNAL`，不创建额外 attempt、不重复扣减配额、不留下部分写入

#### Scenario: 重试耗尽后同 request_id 重放仍幂等
- **WHEN** 测试注入持续 40001/40P01 使重试耗尽并得到 503，随后以同一 `request_id` 再次请求且冲突消失
- **THEN** 第二次请求按幂等规则返回已提交的同一 Lease 或新领取结果，且不会出现重复 attempt
