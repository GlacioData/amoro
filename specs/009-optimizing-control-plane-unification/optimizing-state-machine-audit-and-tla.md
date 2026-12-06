<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file
 - distributed with this work for additional information
 - regarding copyright ownership.  The ASF licenses this file
 - to you under the Apache License, Version 2.0 (the
 - "License"); you may not use this file except in compliance
 - with the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing,
 - software distributed under the License is distributed on an
 - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 - KIND, either express or implied.  See the License for the
 - specific language governing permissions and limitations
 - under the License.
 -->

# Optimizing 全链路隐式状态机审计与 TLA+ 形式化验证报告

**基线分支**: `feat/ams-scheduling-control-plane` (`50443105a`) -> `feat/ams-optimizing-control-plane`
**审计范围**: `amoro-ams` 生产启动主链（`AmoroServiceContainer`、`DefaultOptimizingService`、`OptimizingQueue`、`TaskRuntime`、`OptimizingCommitExecutor`、`DefaultTableRuntime`、`DefaultTableRuntimeStore`、`ProcessService`、`server/controlplane/*`）
**形式化验证工具**: Official `tlc2.TLC` (`tla2tools.jar v1.8.0`, rev `ee917f6`) on Java `11.0.28`

---

## 1. 现状核心诊断：008 控制面“平行未接流”与旧巨石队列现状

经全量静态调用链核查，`feat/ams-scheduling-control-plane` 上已落地的 26 个 `server/controlplane/*` 类中：
- 仅 **3 个**被生产主链主动调用（`EpochShardCoordinator`、`TaskTimeoutReaper`、`TableRemovalCause`）；
- **3 个**仅被 `DefaultTableRuntimeStore` 引用 `STATE_KEY` 常量防止删除（`VersionPinStore`、`CommitReceiptStore`、`ActionLaneStore`，生产均未实例化）；
- 其余 **20 个核心内核类**（`SingleFlightMailBoxScheduler`、`TableLifecycleController`、`TableTransitions`、`ReadyProcessRing`、`FencedCommitCoordinator`、`TableControlEnvelope`、`ConfigProfilePool`、`AsyncExternalActionTracker` 等）及 PR-06 全部 `FormatLifecyclePlugin` 均为 **0 生产调用**。

`AmoroServiceContainer.initializeOptimizingService()` (`L258–331`) 仍 100% 启动并运行 **2,988 行巨石类 `OptimizingQueue`**（其中内部类 `TableOptimizingProcess` 独占 **1,267 行**，`L1721–2987`），堆积 **12 项跨层职责**：

1. 分组表注册与阻塞表过滤（每次规划拉取全表扫描 `table_blocker`）
2. 异步规划准入、`planningTables`、`planningSlots` 信号量与 `scheduleLock`/`Condition` 等待唤醒
3. `planInternal` 刷新表、消费 `FormatTableAnalysis`、格式规划路由与健康度采集
4. 规划前 `process_id` 归属规范化与 15 分钟僵尸过程回收
5. 多阶段归属权与优化资格围栏（4 个检查点）
6. 启动/HA 接管恢复、`PendingRecovery` 指数退避重试与损坏载荷严格关闭
7. 历史任务反序列化与默认执行工厂回填（硬编码 5 种格式类）
8. 子任务派发、按表配额记账（`optimizingTasksMap`）、`breakQuotaLimit` 降级与同线程陈旧任务重置
9. `ackTask` / `completeTask` / `retryTask` 回调、重试上限、部分提交与过程失败决策
10. 双轨湖提交与 Paimon 专属 `OptimizingCommitGuard` / `FullCompactionCompletion` / `RECOVERY_REPLAY`
11. `table_process` / `optimizing_process_state` / `task_runtime` / `rewrite_input` 持久层事务
12. `ResourceGroup` 元数据维护与 `OptimizerGroupMetrics` 指标注册

---

## 2. 全部显式与隐式状态机映射

### 2.1 显式状态机（3 套未统一真相源）

| 状态机 | 存储位置 | 枚举态 | 缺陷与现状 |
| :--- | :--- | :--- | :--- |
| **`OptimizingStatus`** | `table_runtime.status_code` | `IDLE(700)`, `PENDING(600)`, `PLANNING(500)`, `MINOR/MAJOR/FULL_OPTIMIZING(300/200/100)`, `COMMITTING(400)` | `DefaultTableRuntimeStore.updateStatusCode()` **无状态迁移守护表**，11 处散落调用点可任意覆写；`controlplane/` 零引用，与 `ControlPhase` 双真相割裂。 |
| **`TaskRuntime.Status`** | `task_runtime.status` | `PLANNED`, `SCHEDULED`, `ACKED`, `SUCCESS`, `FAILED`, `CANCELED` | 虽有 `nextStatusMap`，但 `OptimizingProcessMapper.updateTaskRuntime` **无 `shard_epoch`/`attempt_id`/期望状态围栏**；`cancelTasks()` 逐行循环更新而非批量取消。 |
| **`ProcessStatus`** | `table_process.status` | `UNKNOWN`, `PENDING`, `SUBMITTED`, `RUNNING`, `CANCELING`, `SUCCESS`, `CANCELED`, `CLOSED`, `KILLED`, `FAILED` | `OptimizingQueue` 仅写 `RUNNING`/`SUCCESS`/`FAILED`/`CLOSED` 且使用**非 CAS** `updateProcess`；`TableTransitions` 写 `CANCELED`，语义未对齐。 |

### 2.2 隐藏的 15+ 隐式状态机（内存标志 / 集合 / 锁 / DB 状态键）

| 隐式状态变量 | 所在类 | 隐藏状态跳转语义 | 已知风险 |
| :--- | :--- | :--- | :--- |
| `detached` (`volatile boolean`) | `TableOptimizingProcess` | `false -> true`（单向不可逆脱离闩锁） | `completeProcess` 在 SQL commit 前提前清空 `tableRuntime.optimizingProcess`，回滚后与 `detached=false` 撕裂。 |
| `hasCommitted` (`boolean`) | `TableOptimizingProcess` | 仅在标准 `commit()` 湖提交后置 `true` | 纯内存态，崩溃丢失；`commitWithGuard()` 从不设置该位。 |
| `completionPending` (`boolean`) | `TableOptimizingProcess` | `persistAndSetCompleted` 置 `true`，`afterCommit` 清 `false` | 仅靠内存记忆 DB 补写重试，重启不可恢复。 |
| `fullSkipDecision` (`volatile`) | `TableOptimizingProcess` | `null -> STALE_FULL / REPLAN / REPLAN_PUBLISHED` | 与 `OptimizingCommitGuard`、`FullCompactionCompletion` 交错，拦截 5 条路径。 |
| `replanOnRecovery` + `commitMode` | `TableOptimizingProcess` | `FULL && Paimon` 决定走 `commitWithGuard` 或 `RECOVERY_REPLAY` | 硬编码 `TableFormat.PAIMON` 分支；`cancelProcess` 传 `needCommit=true` 绕过 `replanOnRecovery` 检查。 |
| `optimizingTasksMap` | `OptimizingQueue` | 按表 `AtomicInteger` 计在途任务数 | **仅在 `acceptResult` 递减，从未在 `resetTask`（超时/驱逐/陈旧线程重置）递减 -> 永久配额泄漏饥饿！** |
| `planningTables` + `planningSlots` | `OptimizingQueue` | 规划单飞集合 + 信号量，同时门控 `breakQuotaLimit` | `releaseTable`/`detachTable` 不围栏在途 `planInternal`，且非全局单飞，并发改组/脱离重挂可造成脏发布或双规划。 |
| `pendingRecoveries` + `recoveryGate` | `OptimizingQueue` | `(tableId, pid)` 恢复去重 + 30s~300s 退避 + `fullSkip` 分叉 | 依赖 `OptimizingConfigWatcher` 粗粒度轮询触发，未接入单飞邮箱。 |
| `dispatchLocks` (`ReentrantReadWriteLock(true)`) | `DefaultOptimizingService` | `poll/ack/complete` 持 `readLock`，`reapQueue` 持 `writeLock` | **公平锁下 1s 超时回收被 3s `awaitPlanningCompleted` 堵死 -> 全组 RPC 最长 3 秒集体冻结！** |
| `corruptedProcessCloseReservation` | `DefaultTableRuntime` | 损坏载荷关闭期间阻止恢复重挂 | 与主状态机分离的私有 `synchronized` 隐藏位。 |
| `tableAnalysisSlot` + `currentAnalysisKey` | `DefaultTableRuntime` | 刷新产物暂存槽位（Paimon PK 无文件数上限） | 无内存预算准入，慢规划时大量 `PENDING` 表驻留全量 `DataFileMeta` 引发 OOM。 |
| `PROCESS_ID_KEY` (`table_runtime_state`) | `DefaultTableRuntime` | 表归属 `process_id`（直接读库绕过 `store.states` 缓存） | 每次空闲表刷新触发 2 次 live DB `SELECT`，且与内存 `states` 缓存双真相。 |
| `optimizing_commit_guard` | `OptimizingCommitGuard` | `0`（清空）/`+pid`（未决）/`-pid`（封禁） | **持独立 DB 事务与行锁跨远端 S3/HDFS/Paimon 提交**，10 个并发提交即占满 50% 的 20 连接池。 |
| `table_lifecycle` (`table_runtime_state`) | `TableTransitions` | 008 控制面权威阶段存储键（当前 `STATE_KEY` 仅包可见） | **`DefaultTableRuntimeStore.restoreStates()` 未将其加入豁免集，初始化时会主动删除该行！** |

### 2.3 指令 -> 状态跳转全景矩阵（现状 vs 目标统一内核）

| 外部/内部指令 | 现状跳转缺陷 | 009 统一控制面目标跳转 |
| :--- | :--- | :--- |
| **`pollTask`** | 公平 `readLock` 持锁 3s + `O(P×M)` 扫描 + `tryLock(10ms)` 串联 + `6K logK` JSON 解析 | 无组级阻塞锁；双层 `ReadyProcessRing`（`eligible`/`overflow`）$O(\log K_{\text{ready}})$ 选取 + 统一锁序围栏 `PLANNED -> SCHEDULED` + `afterCommit` 计入 `QuotaLedger` + 锁内复核 64 位 `dispatchGen` 轻量唤醒 |
| **`ackTask`** | 线性扫 `tableQueue` + 非 CAS `updateTaskRuntime` | $O(1)$ `ProcessIndex` 定位 + 统一锁序围栏 `SCHEDULED -> ACKED`（校验 `optimizer_token`、`thread_id`、`attempt_id`） |
| **`completeTask`** | 持进程锁反序列化+重序列化+GZIP + 非 CAS 写库 + 独立 `insertTaskQuota` 事务 | 锁外流式白名单解码校验 + 统一锁序围栏 `ACKED -> SUCCESS/FAILED` + `afterCommit` 精确递减 `QuotaLedger` 并释放输入载荷引用 |
| **`timeout / evict`** | 每秒拿公平 `writeLock` 阻塞全组 + `resetTask` 泄漏 `optimizingTasksMap` + 无限超时重试可活锁 | 无组级写锁；独立 `timeout_retry_count` 有界上限（达上限走 `failTimedOutTaskFenced` -> 部分提交或 `DRAINING`）+ `afterCommit` 精确归还 `QuotaLedger` |
| **`commit`** | 持进程锁 + `OptimizingCommitGuard` 持 DB 连接/行锁做远端提交 + 回滚前提前清空内存 | 短事务写 `IN_FLIGHT` `CommitReceipt` 后立即释库连接/锁 -> 无锁远端提交 -> `afterCommit` 原子脱离；回滚或崩溃保持 DB/内存一致并经 `RECONCILING_COMMIT` + `CommitPublicationProbe` 确定性收敛 |
| **`cancelProcess` / `configChange`** | `close(true)` 绕过 `replanOnRecovery`；`refresh()` 改组前用旧组名重注册指标；在途规划无围栏 | 持久化 `cancelRequested` 至 `table_lifecycle`；`PLANNING`/`EXECUTING`/`COMMITTING(NONE)`/`RECONCILING_COMMIT` 全阶段由单飞邮箱串行收敛；`replanOnRecovery` 强制经 `DRAINING` + 封禁存证；在途规划以 `specGeneration` 条件围栏防污染新世代 |
| **`haFailover / takeover`** | `task_runtime` 写库无 `shard_epoch` 围栏；恢复时 `optimizingTasksMap` 从 0 开始漂移 | 先锁 `table_runtime(shard_epoch)` 再更 `task_runtime` 使失权旧主 100% 拒写（跨 Derby/MySQL/PG 无 MVCC 穿透、无 ABBA 死锁）；新主对齐世代后回填 `attempt_id`、由 DB 权威重算 `QuotaLedger`、`FULL` 执行/未发提交走 `DRAINING`、`IN_FLIGHT` 存证直入 `RECONCILING_COMMIT` |

---

## 3. 线上 7 项实锤高危并发与正确性缺陷清单（009 必清项）

| 编号 | 缺陷名称 | 源码定位 | 根除机制（009） | 验证方式 |
| :--- | :--- | :--- | :--- | :--- |
| **BUG-01** | `optimizingTasksMap` 超时/重置永久配额泄漏 | `OptimizingQueue.java:1766, 2085, 2274` | `QuotaLedger` 在所有 `SCHEDULED/ACKED` 离开路径（含超时重置/超限失败/驱逐/陈旧重置/取消/脱离）经 `afterCommit` 精确同步，接管时从 DB 重算 | TLA+ `Inv_ExactQuotaAccounting` + 混沌回归 |
| **BUG-02** | Fair `dispatchLock` 3 秒全组 RPC 冻结 | `DefaultOptimizingService.java:355, 368, 1008` | 移除组级公平读写锁；以严格锁内复核的 64 位 `dispatchGen` 两阶段检查-挂起替代 | TLA+ `Prop_WaiterAlwaysWakes` + 压测基准 |
| **BUG-03** | `completeProcess` 事务提交前提前置空内存句柄 | `DefaultTableRuntime.java:991, 1025-1026` | 全部内存句柄脱离、指标更新与分析失效移入 `NestedSqlSession.registerAfterCommit` | TLA+ `CommitPersistenceRollback` + `Inv_CommitMemoryDbCoherence` + 混沌回归 |
| **BUG-04** | `task_runtime` SQL 更新无 `shard_epoch` 围栏 | `OptimizingProcessMapper.java:332-351` | 任务级事务首步锁 `table_runtime(table_id, shard_epoch)` 校验后再条件更新 `task_runtime`（单锁序防 MVCC 穿透与死锁）；批量取消调用 `cancelUnfinishedTasksFenced` | TLA+ `StaleOwnerAttemptWrite`（跨接管持续存活）+ `Inv_ZeroOrphanActiveTask` + 混沌回归 |
| **BUG-05** | `cancelProcess` 绕过 `replanOnRecovery` 护栏 | `OptimizingQueue.java:1952` | 跨阶段持久化取消意图；`replanOnRecovery` 在 `EXECUTING`/`COMMITTING(NONE)` 强制经 `DRAINING` 与 `CommitReceipt.SEALED` | TLA+ `ReconcileCancel*` + `Inv_PartialCommitSoundness` + `Inv_ZeroGhostCommit` |
| **BUG-06** | `planInternal` 与删表/脱离/重挂/改配竞态 | `OptimizingQueue.java:1327-1374` | 节点全局 `planningTables(tableId -> specGeneration)` + `PlanningMemoryBudget`，旧规划退出做世代条件 CAS 清理，零污染新重挂世代 | TLA+ `ReattachOrReenableTable` + `Inv_ZeroStalePlanPublish` + `Inv_SlotConservation` + `Inv_MemoryBudgetConservation` |
| **BUG-07** | 改组指标错注旧组 + `"table_lifecycle"` 未豁免 | `DefaultTableRuntime.java:898-903`; `DefaultTableRuntimeStore.java:301-311` | `optimizerGroupChanged(newGroupName)` 移至 `afterCommit`；`TableTransitions.STATE_KEY` 升为 `public` 并加入 `PROTECTED_STATE_KEYS` | 单元测试与混沌回归（`TestOptimizingUnificationChaosRegression`） |

---

## 4. TLA+ 形式化穷举验证结果（5 套全绿，盲审加固后实测）

通过带 SHA-256 校验的一键脚本 [verify-optimizing-tla.sh](./tla/verify-optimizing-tla.sh) 在 **Java 11.0.28 + 官方 `tlc2.TLC`（`tla2tools.jar v1.8.0`, rev `ee917f6`）** 下完成全可达状态空间穷举检验（**0 深度截断、0 报错、0 死锁**）：

| 规约模块 | 来源 | 生成状态数 | 去重状态数 | 最大深度 | 验证的安全不变式与时间活性 | 结果 |
| :--- | :---: | :---: | :---: | :---: | :--- | :---: |
| **`OptimizingTaskLifecycleAndQuota.tla`** | **009 新增（加固版）** | **5,931,110** | **1,678,229** | **37** | **8 Safety** (`Inv_TypeOK`, `Inv_ExactQuotaAccounting`, `Inv_OptimizingStatusExactProjection` [检验持久化 `dbStatusCode`], `Inv_ZeroGhostCommit` [按 `pid` 映射 + 跨迁移在途湖 RPC], `Inv_ZeroOrphanActiveTask`, `Inv_PartialCommitSoundness`, `Inv_CommitMemoryDbCoherence`, `Inv_AttemptMonotonicity`) + **1 Liveness** (`Prop_EventuallyConvergesToIdle`) | **PASS (0 errors)** |
| **`PlanningAdmissionAndPayloadBudget.tla`** | **009 新增（加固版）** | **87,118** | **16,143** | **21** | **6 Safety** (`Inv_TypeOK`, `Inv_SlotConservation`, `Inv_MemoryBudgetConservation`, `Inv_ZeroStalePlanPublish`, `Inv_IdleZeroRetention`, `Inv_AnalysisPayloadStateBinding`) + **3 Liveness** (`Prop_WaiterAlwaysWakes` [严格双阶段检查-挂起], `Prop_InFlightPlanAlwaysTerminates`, `Prop_ExecutingAlwaysReleasesPayload`) | **PASS (0 errors)** |
| `NextGenReconcileKernel.tla` | 008 回归 | 511 | 274 | 33 | 6 Safety + 1 Liveness | **PASS (0 errors)** |
| `NextGenMultiFormatCoordinator.tla` | 008 回归 | 27,987 | 5,664 | 19 | 5 Safety（含 Lance 冲突矩阵与 `GPU_VECTOR` 亲和） | **PASS (0 errors)** |
| `NextGenShardedScaleScheduler.tla` | 008 回归 | 46,557 | 7,351 | 18 | 5 Safety（分片世代单提交者 + 自愈租约 + 两阶段资源） | **PASS (0 errors)** |
| **合计（5 套模型）** | **全链路** | **6,093,283** | **1,707,661** | — | **30 Safety Invariants + 5 Temporal Liveness** | **100% PASS** |

### 4.1 形式化建模与对抗盲审捕获的 4 项高价值设计洞见

1. **毒丸任务无限超时活锁 -> 独立 `timeout_retry_count` 上界 + `failTimedOutTaskFenced`**：首轮 TLC 暴露若超时重置不计入独立上限，毒丸任务反复超时将永久阻滞 `Prop_EventuallyConvergesToIdle`。现已将 `timeout_retry_count` 与 `retry_num`（执行失败重试）完全解耦，触顶时经围栏 SQL 转入 `FAILED` 收敛。
2. **等待通知世代回绕 ABA & 双阶段检查-挂起锁纪律**：TLC 证明低位宽回绕计数器会触发 ABA 漏唤醒；盲审进一步加固为两阶段模型（`ACTIVE -> OBSERVED -> PARKED`），严格要求在 `Condition` 锁内二次复核 `dispatchGen == seenGen` 且唤醒**仅**依赖显式 `signalAll()`，在 16,143 去重态（10 条时间分支）下证明零漏唤醒。
3. **跨阶段异步取消与 `CompleteTaskSuccess` 潜在死锁**：盲审指出原版仅在 `EXECUTING` 同步取消且 `CompleteTaskSuccess` 在 `cancelRequested=TRUE` 时停滞。加固版拆分异步 `RequestUserCancel`（覆盖 `PLANNING`/`EXECUTING`/`COMMITTING`/`RECONCILING_COMMIT`）与邮箱调和动作，并用 3 任务模型（`Tasks = {1, 2, 3}`）在 1,678,229 去重态下穷举验证了部分提交批量取消兄弟任务与全阶段取消零死锁。
4. **脱离后立刻重挂与旧世代规划线程重叠**：盲审指出原版 `DETACHED` 为终态未覆盖切组/重挂重叠。加固版将 `inFlightPlans` 建模为世代集合并引入节点全局 `planningOwnerGen`，证明旧规划线程退出时采用世代条件 CAS 清理（`remove(tableId, capturedGen)`），零破坏新世代单飞占锁与内存预算。
