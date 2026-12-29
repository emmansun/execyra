## ADDED Requirements

### Requirement: FakeDaemon 测试客户端
系统 SHALL 在 `internal/testkit/fakedaemon` 提供仅通过 HTTP 驱动内部 API 的测试客户端，支持：以绑定该 daemon_id 的凭据调用注册端点（可设置/复用/切换 `incarnation_id`）；以当前 incarnation 发起 Claim（可指定/复用 `request_id`、可发送与认证身份不符的 `daemon_id` 断言 403、可在 Claim 提交后尚未 Start 时重放同一请求以验证 `leased` 状态重放）；Heartbeat（可暂停/恢复心跳以模拟 Lease Lost）；Start；Complete（可带 `termination_result`、可重复或乱序提交以验证原始结果信封与指纹冲突、可在 Reconciler 回收后以旧 token 发送迟到 Complete 断言 409 `STALE_LEASE`）；以旧 incarnation 发起受控请求断言 409 `STALE_INCARNATION`；读取并断言 `claim_requests` 重放矩阵与 `complete` 冲突的 409 错误码；记录每次响应与请求以供断言；可配置的本地时钟偏移（不参与所有权判定）。该客户端 MUST 不直接写入业务表或执行任何外部进程。

#### Scenario: 模拟 Daemon 完整生命周期
- **WHEN** 测试使用 FakeDaemon 依次执行注册、Claim、Heartbeat、Start、Complete(succeeded)
- **THEN** Claim 后 attempt 状态为 `leased`，随后任务经 `leased → running → succeeded`，FakeDaemon 记录到所有响应且断言字段完整

#### Scenario: 模拟心跳暂停触发 Lease Lost（RH-003/RH-004）
- **WHEN** 测试暂停 FakeDaemon 心跳并在 TTL 过期后由另一 FakeDaemon 领取任务
- **THEN** 原 FakeDaemon 的后续 Heartbeat/Start/Complete 均收到 409 `STALE_LEASE`（或 `STALE_INCARNATION`）

#### Scenario: 切换 incarnation 与旧 incarnation 被拒（RH-M1-021）
- **WHEN** 测试以同一 daemon token 注册新 incarnation I2 后，用 I1 的旧 Lease 发起 Heartbeat/Start/Complete
- **THEN** 请求均收到 409 `STALE_INCARNATION`，旧 Lease 不被继承且到期后由 Reconciler 回收

#### Scenario: Claim 未 Start 重放与伪造身份
- **WHEN** 测试在 Claim 成功但未 Start 时以同 request_id 重放，或在 lease 被重分配后重放旧 request_id，或以错误 daemon_id 发起 Claim
- **THEN** 分别收到 200 同一 Lease（同 `expires_at`/epoch）、409 `CLAIM_EXPIRED`（或 `CLAIM_SETTLED`）与 403 `DAEMON_IDENTITY_MISMATCH`

#### Scenario: 客户端时钟偏移不影响判定（RH-010）
- **WHEN** FakeDaemon 配置了任意本地时钟偏移后执行生命周期操作
- **THEN** 服务端响应与状态与未偏移时完全一致

#### Scenario: 迟到 Complete 与配额降额驱动（RH-M1-027/RH-M1-028）
- **WHEN** 测试在 Reconciler 回收后以旧 token 发送 Complete，并将某 scope 的 limit 降至低于 `in_use` 后发起 Claim
- **THEN** 分别收到 409 `STALE_LEASE` 与 204，且既有 Lease 仍可 Heartbeat/Complete

### Requirement: 可注入 Clock 与确定性 Reconciler 入口
系统 SHALL 提供 `internal/clock.Clock` 接口供退避抖动计算与调度循环使用，生产实现为系统时钟、测试提供 Fake Clock；退避抖动 MUST 支持固定随机种子以便复现；Reconciler MUST 暴露单次执行入口（如 `ReconcileOnce(ctx)`）使测试无需真实等待即可驱动过期回收与 `retry_wait → queued` 提升。

#### Scenario: 固定种子可复现退避
- **WHEN** 测试以固定种子多次运行同一失败序列
- **THEN** 每次计算出的带符号 `jitter_ms` 与 `next_run_at` 偏移一致，且 `delay` 落在 `[0.8×base, 1.2×base]` 范围内（base 依次 30s、120s、300s 封顶）

#### Scenario: 直接驱动 Reconciler
- **WHEN** 测试将会话内 lease TTL 配置为短值并等待过期后调用 `ReconcileOnce`
- **THEN** 该次调用内完成回收并返回处理计数，无需等待后台定时循环

### Requirement: PostgreSQL 集成测试夹具与多进程竞争驱动
系统 SHALL 提供基于 `testcontainers-go` 的 PostgreSQL 集成夹具：固定镜像版本、从**空库**自动执行全部 goose 迁移、提供每个测试独立的清理（truncate/独立 schema）与随机可用端口；并 MUST 提供多进程 harness 以独立进程方式启动 K 个独立 `execyra-api` 进程（re-exec 或 exec 构建出的真实二进制，CI 可用 `EXECYRA_API_BIN` 固化预构建二进制；每进程独立连接池、随机监听地址，共享相同 `LEASE_SECRET*` 与 `LEASE_KEY_VERSION`）供竞争用例经 HTTP 驱动，覆盖"go test -race 不替代多进程数据库竞争测试"的要求；竞争用例 MUST 支持通过环境变量设置重复轮次并记录随机种子。夹具 MUST 提供独立连接持锁辅助，用于在 `expires_at` 之后才释放行锁以验证 `clock_timestamp()` 语义（RH-M1-024），以及配额策略修改（含将 limit 降低到低于 `in_use`）、Register/Claim 并发竞争与重启用例构造辅助。夹具 MUST 识别 `EXECYRA_REQUIRE_DOCKER=1`：当未设置 `TEST_DATABASE_URL` 且 Docker provider 不可用时，将该条件下的跳过升级为失败，防止无数据库环境中集成用例静默空绿；并 MUST 提供启动失败夹具（`StartClusterExpectStartupFailure`），以独立进程启动真实 `execyra-api`，等待其因启动自检不变量失败而非零退出并返回合并的原始 stdout/stderr 日志（夹具本身不做脱敏，由测试用例断言日志不含任何 token/密钥；超时未退出则失败并确保子进程被清理）。

#### Scenario: 集成测试可重复运行
- **WHEN** 连续运行同一集成测试多次
- **THEN** 每次从空库启动并成功迁移，测试之间互不污染

#### Scenario: 多进程并发 Claim（RH-002/RH-009）
- **WHEN** 多进程 harness 启动 3 个 `execyra-api` 进程，测试以 20 个并发 HTTP 客户端经屏障同步发起 Claim
- **THEN** 断言不超配额、无重复有效领取、无任务丢失；测试报告记录轮次与随机种子

#### Scenario: 制造到期边界锁等待（RH-M1-024）
- **WHEN** 测试在独立连接上持有 Task 行锁直至超过 `expires_at` 后再提交 Heartbeat/Complete
- **THEN** 请求在取得行锁后以 `clock_timestamp()` 判定为已过期并返回 409 `STALE_LEASE`，不修改状态

#### Scenario: 环境退化不允许静默空绿
- **WHEN** 设置 `EXECYRA_REQUIRE_DOCKER=1` 且无可用 Docker/PostgreSQL，或某个集成用例（或其子测试）被跳过
- **THEN** 缺少数据库时以失败结束而非跳过，且结构化结果将跳过记为 `result:"skip"` 而非 `pass`，CI 对任何 SKIP 用例或 `result:"skip"` 判定失败

#### Scenario: 启动自检失败以真实进程验证（RH-M1-025/RH-M1-030）
- **WHEN** 测试以缺失的 `LEASE_KEY_VERSION` 密钥配置调用启动失败夹具
- **THEN** 真实 `execyra-api` 进程以非零退出码结束，夹具返回的原始日志包含租约密钥版本不变量错误，且测试断言日志不泄露任何 token/密钥

### Requirement: 双测试目标与里程碑验收用例映射
系统 SHALL 在 `test/integration` 中提供以测试计划用例编号命名的自动化测试，至少覆盖 RH-002、RH-003（服务端回收部分）、RH-004、RH-006、RH-007、RH-009、RH-010、RH-011、RH-013（服务端事件持久化与游标恢复部分）以及 M1 新增用例 RH-M1-015（Claim 响应丢失重放）、RH-M1-016（Lease 重分配后旧请求无法恢复所有权）、RH-M1-017（Complete vs Reconciler 唯一权威结果与配额单次释放）、RH-M1-018（Cancel vs Claim 不可绕过）、RH-M1-019（事务冲突按 SQLSTATE 分类重试且不产生额外 Attempt）、RH-M1-020（Claim 成功但未 Start 时响应丢失重放）、RH-M1-021（Daemon 重启 incarnation 改变后旧 incarnation 不能操作 Lease）、RH-M1-022（Quota 配置变更后按原始 `quota_reservations` 释放）、RH-M1-023（Claim/Complete/Reconciler 并发无死锁残留与配额泄漏）、RH-M1-024（Lease 到期边界锁等待不被接受）、RH-M1-025（有效 Lease 不受 Secret Rotation 影响）、RH-M1-026（Register vs Claim 竞争以提交顺序线性化）、RH-M1-027（Lease 过期回收后的迟到 Complete 返回 409）、RH-M1-028（Quota Limit 动态降低不影响既有预占但阻止新准入）、RH-M1-029（Lease 释放后 current_attempt_id 清空且历史 Attempt 保留）、RH-M1-030（Secret Rotation 后历史 Claim 重放不恢复所有权）。测试 MUST 将"至多一个权威 Lease"（M1 断言）与"至多一个运行中 Agent 进程"（M2 目标）作为两个独立目标分别记录，不得把前者当作后者已通过的证据。每个测试 MUST 可独立运行并输出结构化结果（包含用例编号、seed、通过/失败与关键断言），默认轮次在常规 PR 时长内完成（重度轮次通过环境变量开启）。RH-M1-020、RH-M1-021、RH-M1-023、RH-M1-024、RH-M1-026、RH-M1-027、RH-M1-028、RH-M1-029 同时作为 M1 Release Gate 用例。

#### Scenario: 用例编号可追踪
- **WHEN** 运行集成测试套件
- **THEN** 输出中每个用例均标注对应 RH/RH-M1 编号，失败的断言信息可直接定位到不变量（INV-01..07）或设计决策（D1..D17）

#### Scenario: 默认轮次满足 PR 时长约束
- **WHEN** 以默认环境变量运行全部 M1 集成测试
- **THEN** 所有用例通过且总时长满足常规 PR 反馈预期（重度 100/1000 轮需显式开启）

#### Scenario: 两个保证目标分别报告
- **WHEN** 生成 M1 集成测试结构化报告
- **THEN** 报告中"至多一个权威 Lease"标注为已由 M1 验证，"至多一个运行中 Agent 进程"标注为 M2 目标未在本阶段验证
