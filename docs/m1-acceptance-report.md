# M1 验收测试报告（scheduler-core）

- 变更：`openspec/changes/m1-scheduler-core`
- 日期：2026-12-29
- 范围：tasks 1.1–8.29 实现与验证；9.1 部署文件；9.2 本机与 Linux VM 补跑（heavy 受 VM 环境阻塞）；9.3 交付门槛自查

## 1. 验证环境与参数

| 项 | 值 |
|---|---|
| 操作系统 | Windows 11 (25H2)，`CGO_ENABLED=0`（无 gcc） |
| Go | go1.26.12 windows/amd64 |
| 数据库 | embedded PostgreSQL 16.9（`127.0.0.1:55432/execyra_test`，经 `TEST_DATABASE_URL` 注入）；CI 与 `deploy/compose` 固定 `postgres:16.4-alpine`，与 `internal/testkit/pg.Image` 一致 |
| 集成轮次 | 默认 20 轮（`EXECYRA_TEST_ROUNDS` 未设置）；`EXECYRA_TEST_MODE` 默认 |
| 随机种子 | `EXECYRA_TEST_SEED=20261229` |
| API 二进制 | 预构建 `execyra-api.exe`，经 `EXECYRA_API_BIN` 提供给 `cluster` 夹具 |

补跑环境（Linux VM，用于 gcc/-race 与 Docker 项）：

| 项 | 值 |
|---|---|
| 宿主 | Windows 11 (25H2) + VirtualBox 7.2.16 |
| VM | Ubuntu 24.04.3 LTS（Linux 7.0.0-44-generic x86_64），4 vCPU / 8GB，执行引擎 NEM（WHPX；宿主 VT-x 不可用，Core Isolation Memory Integrity 开启） |
| Go | VM 自带 go1.24.9，模块内 `GOTOOLCHAIN=auto` 自动切换为 go1.26.12 linux/amd64 |
| gcc | 13.3.0（Ubuntu 13.3.0-6ubuntu2~24.04.2），`-race` 用 `CGO_ENABLED=1` |
| 容器工具 | Docker 29.6.2，Docker Compose v5.3.1 |
| 数据库 | 容器 `postgres:16`（`127.0.0.1:5432/mydatabase`，经 `TEST_DATABASE_URL`）；同机 `redis:7` |
| 镜像 | `postgres:16.4-alpine`、`golang:1.26.12-alpine`、`alpine:3.22`、`docker/dockerfile:1`（VM 仅 HTTP 代理且 daemon 未配代理，经 crane 拉取后 `docker load` 导入） |

## 2. 本轮验证结果

| 检查 | 结果 |
|---|---|
| `gofmt -l cmd internal migrations test` | 空 |
| `go build ./...` / `go vet ./...` | 通过 |
| `go tool sqlc diff` | 无漂移 |
| `openspec validate m1-scheduler-core --strict` | 通过 |
| `go test ./internal/... ./cmd/... ./migrations/... -count=1` | 14 个包全部 `ok`（含 testkit 的 DB 用例：cluster / pg / pgapi / fakedaemon / compete） |
| `go test ./test/integration/ -count=1 -v`（默认 20 轮） | `ok`，29 个 Test，82.6s；16 条 `EXECYRA_CASE_RESULT` 全部 `pass`（pass=16 skip=0 fail=0），显式 SKIP 标记 0 |
| 无数据库运行集成套件 | 16 条结构化结果全部 `result:"skip"`，`pass=0`；`EXECYRA_REQUIRE_DOCKER=1` 时按预期 FAIL |
| 部署文件 | `deploy/compose/docker-compose.yml` YAML 可解析（services: postgres, execyra-api）；`Dockerfile` 与 `README.md` 已补齐 |

### 2.1 Linux VM 补跑结果（gcc + Docker）

| 检查 | 结果 |
|---|---|
| `go test -race -count=1 ./internal/... ./cmd/... ./migrations/...` | EXIT:0，14 个包全部 `ok`，无 DATA RACE |
| `go test ./test/integration/ -count=1 -v`（默认 20 轮） | EXIT:0，`ok ... 185.994s`，16 条 `EXECYRA_CASE_RESULT` 全部 `pass`（pass=16 skip=0 fail=0），含 8.24 真实失败路径 `TestRH_M1_025_SecretRotationDuringActiveLease` 两个子测试 |
| `go test -race -count=1 -timeout 120m -v ./test/integration/...`（默认 20 轮） | EXIT:0，200.302s，16 条 `EXECYRA_CASE_RESULT` 全部 `pass`（pass=16 skip=0 fail=0），无 DATA RACE；API 节点日志 panic=0，单用例最大 duration 4794ms |
| `docker compose` 实机冒烟（按 `deploy/compose/README.md`） | 通过：缺 `EXECYRA_LEASE_SECRET` 时 `config -q` fail-closed；`config --images` 仅固定 `postgres:16.4-alpine`；openssl 生成证书并经 chown 10001 + `tls.key` 0600；`up --build -d` 成功（镜像构建走代理）；`curl -k https://localhost:8443/` 返回 HTTP 404 + `X-Request-Id` + JSON `NOT_FOUND`；日志含 `tls_enabled:true`/`migrate:true`、`migrations applied count:1`、`startup checks passed`、`http server listening [::]:8443`；`down -v --remove-orphans` 清理完成 |
| `EXECYRA_TEST_MODE=heavy`（100 轮） | **未通过（环境阻塞）**：VM 在测试开始约 2 分钟后整机挂起（见下），未产出任何用例结果 |
| `EXECYRA_TEST_MODE=stress`（1000 轮） | 未运行：预计 2.5–3h，超过 `go test -timeout 120m` 与 job timeout 150m，已从 `.github/workflows/ci.yml` 的 workflow_dispatch 选项移除，仅保留 testkit 本地 opt-in |
| GitHub Actions 首轮 Linux runner | 尚未触发（需 push 或手动 workflow_dispatch） |

VM 阻塞证据：VBox.log 记录 NEM/WHPX 执行（`Attempting fall back to NEM: VT-x is not available`）、`TM: Giving up catch-up attempt at a 60 696 816 676 ns lag` / `126 005 952 152 ns lag`（累计约 42min）与 `vmmDevHeartbeatFlatlinedTimer: Guest seems to be unresponsive`（40s/124s）；本次冻结约 03:12 UTC 起 >15min 未自动恢复（截图帧缓冲冻结、客户机无心跳、进程仍占 ~1 核），只能 `VBoxManage controlvm poweroff` 硬下电后重启恢复。`integration-race` 前两轮也因同类挂起出现 RH-002 transport EOF/缺租约失败，重跑后通过；heavy 待 CI nightly（heavy 轮次）或 workflow_dispatch(mode=heavy) 补跑。

VM 补跑期间修正的部署/CI 问题：`deploy/compose/README.md` 与 `.github/workflows/ci.yml` 中 openssl 生成的 `tls.key` 在 `sudo chown 10001:10001` 后属主已非 runner 用户，后续 `chmod 0600` 必然 EPERM，已改为 `sudo chmod 0600`。

## 3. 两个测试目标分别标注

- **至多一个权威 Lease（INV-01）**：**M1 已验证**。由 PostgreSQL 行锁、Task 级 `fencing_epoch`、所有权 CAS、`quota_reservations` 预占与单次释放保证；16 条结构化结果中的 `guarantees` 标注 `target: M1, verified_in_m1: true`。
- **至多一个运行中 Agent 进程**：**M2 目标，M1 未验证**。M1 仅保证逻辑所有权唯一与权威状态写入受控，不承诺旧 Attempt 物理进程已停止；该承诺由 M2 Runtime Daemon（进程组终止、隔离）实现。

## 4. G1 服务端验收自查

M1 范围内 G1 服务端验收用例均在默认 20 轮（seed 20261229）真实 PostgreSQL 运行通过：

| 用例 | 测试 | 结果 |
|---|---|---|
| RH-002 | `TestRH002_AtomicClaim` | PASS |
| RH-004 | `TestRH004_FencingOldOwnerRejected` | PASS |
| RH-009 | `TestRH009_QuotaLifecycle` | PASS |
| RH-011 | `TestRH011_CompleteVsCancelRace` | PASS |
| RH-M1-015 | `TestRH_M1_015_ClaimReplayAfterLostResponse` | PASS |
| RH-M1-016 | `TestRH_M1_016_OldClaimCannotRestoreOwnership` | PASS |
| RH-M1-017 | `TestRH_M1_017_CompleteVsReconcilerRace` | PASS |
| RH-M1-018 | `TestRH_M1_018_CancelVsClaimNoBypass` | PASS |
| RH-M1-019 | `TestRH_M1_019_ClaimFaultInjection` | PASS |
| **RH-M1-020（Release Gate）** | `TestRH_M1_020_ClaimReplayWithoutStart` | PASS |
| **RH-M1-021（Release Gate）** | `TestRH_M1_021_DaemonRestartIncarnation` | PASS |
| RH-M1-022 | `TestRH_M1_022_QuotaReleaseUsesOriginalReservationScopes` | PASS |
| **RH-M1-023（Release Gate）** | `TestRH_M1_023_ConcurrentClaimCompleteReconciler` | PASS |
| **RH-M1-024（Release Gate）** | `TestRH_M1_024_LeaseExpiryBoundaryLockWait` | PASS |
| RH-M1-025 | `TestRH_M1_025_SecretRotationDuringActiveLease` | PASS |
| **RH-M1-026（Release Gate）** | `TestRH_M1_026_RegisterVsClaimRace` | PASS |
| **RH-M1-027（Release Gate）** | `TestRH_M1_027_LateCompleteAfterLeaseExpiration` | PASS |
| **RH-M1-028（Release Gate）** | `TestRH_M1_028_QuotaLimitReduction` | PASS |
| **RH-M1-029（Release Gate）** | `TestRH_M1_029_CurrentAttemptLifecycle` | PASS |
| RH-M1-030 | `TestRH_M1_030_SecretRotationAfterClaimSettlement` | PASS |

补充服务端覆盖（同属 M1 服务端范围）：RH-007（`TestRH007_IdempotentCreate`）、RH-013 事件持久化与游标恢复（`TestRH013_EventPersistenceAndCursorRecovery`）、安全与认证（`TestSecurityAndAuthIntegration`）、API 集群重启不丢任务（`TestAPIClusterRestartPreservesTasks`）、取消中 Lease 过期（`TestCancellingLeaseExpiryFailsCancelUnconfirmed`）、取消后 Complete 裁决（`TestCancelCompleteAdjudication`），均 PASS。

## 5. G2 服务端恢复部分自查

| 用例 | 测试 | 结果 |
|---|---|---|
| RH-003（服务端 Lease 过期回收部分） | `TestRH003_LeaseExpiryRecovery` | PASS |
| RH-006 | `TestRH006_RetryPolicyBackoff` | PASS |
| RH-010 | `TestRH010_LeaseBoundaryAndClockOffset` | PASS |

## 6. 遗留到 M2–M4 的项

- **物理执行相关 G1/G2 余项（M2）**：真实 `execyrad` 的注册/Claim/执行/终止确认/事件上传（`POST /internal/attempts/{id}/events` 当前为 501 占位）；"至多一个运行中 Agent 进程"与进程组终止；Daemon 崩溃恢复（Daemon Crash Recovery）；`execution_cleanup_status='confirmed'` 的真实清理确认；活跃执行期 Lease 丢失处理（Lease Loss During Active Execution）；故障隔离与 worktree 生命周期。
- **G3 / G5 / G6（M2–M4）**：依赖真实 Daemon、Provider Adapter 与故障注入能力，按测试计划后续里程碑覆盖。
- **G4 CLI 日志追踪部分（M2/M3）**：CLI 子命令与执行时间线归 M3。
- **M3**：Qoder / Claude Code / Codex Provider Adapter 兼容性与版本探测。
- **M4**：故障注入、E2E CVE Remediation Demo、Test Report、Execution Timeline、Audit Event Export（CLI 交付）。
- **环境补跑清单（9.2 状态）**：
  - 已在 Linux VM（Ubuntu 24.04 + gcc + Docker）通过：`go test -race ./internal/... ./cmd/... ./migrations/...`、`integration` 默认 20 轮（含 8.24 真实失败路径）、`integration-race` 默认 20 轮、`docker compose` 实机冒烟。
  - 仍未完成：`EXECYRA_TEST_MODE=heavy`（VM 的 NEM/WHPX 环境整机挂起阻塞，待 CI nightly 或 workflow_dispatch(mode=heavy) 补跑）；GitHub Actions 首轮全流程（待 push/手动触发）；`EXECYRA_TEST_MODE=stress`（仅本地 opt-in，不纳入 CI，未运行）。
- **低危遗留**：`StartClusterExpectStartupFailure` 的超时 Kill / 边界退出分支尚无独立的包内假二进制测试（N6），留待后续补齐。
