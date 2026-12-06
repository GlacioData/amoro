<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance with
 - the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# Apache Amoro 任务调度 TLA+ 形式化验证模型与 Route A 声明式控制面蓝图

> [!IMPORTANT]
> 本模型采用图灵奖得主 **Leslie Lamport** 发明的时序逻辑规约语言 **TLA+（Temporal Logic of Actions）** 编写，并已通过官方 **TLC 模型检验器（`tlc2.TLC` v2026.12 / rev `5073dc5`）** 完成实机穷举检验：
> - **`Mode = "DEV_AS_BUILT"`（当前 `dev` 分支忠实映射）**：TLC 自动穷举证伪全部 **15 条安全性（Safety）与活性（Liveness）定理**，给出最短数学反例路径（3 至 11 步）。
> - **`Mode = "TARGET_FIXED"`（Route A 声明式单写者 + 世代栅栏调和模型）**：在相同状态空间上遍历全部 **1,901 个可达异构状态、9,093 次状态转移**，实现 **0 Safety 违例、0 死锁、0 Temporal Liveness 违例**。

---

## 一、TLA+ 验证套件结构与可执行文件索引

遵循分布式系统正交协议切片建模范式（Newcombe et al., *How Amazon Web Services Uses Formal Methods*, CACM 2015），我们将 `amoro-ams` 调度内核拆解为 **3 个正交且均可由 TLC 100% 穷举完毕的 TLA+ 模块**：

| 模块文件 | 形式化建模边界 | 状态变量数 | `TARGET_FIXED` 穷举规模 | `DEV_AS_BUILT` 捕获定理违例 |
|---|---|---|---|---|
| [AmoroOptimizingStateMachine.tla](./tla/AmoroOptimizingStateMachine.tla) | `TableRuntime` × `OptimizingQueue` × `TableOptimizingProcess` × `TaskRuntime` × `NestedSqlSession` × `OptimizingCommitGuard` × `TableBlocker` | 21 | 180 异构状态 / 深度 20 / **0 错误** | **7 / 7 违例**（6 Safety + 1 Temporal Liveness） |
| [AmoroHAShardingFencing.tla](./tla/AmoroHAShardingFencing.tla) | 多 AMS 节点 HA Lease × `leadershipRevoked` × `AmsAssignService` 分片迁移 × `syncBucketTables` × `OptimizerKeeper` × 湖表提交 Fencing | 14 | 1,681 异构状态 / 深度 16 / **0 错误** | **4 / 4 违例**（双主提交、失主断跳、切主雪崩、永久失权） |
| [AmoroDualTrackProcess.tla](./tla/AmoroDualTrackProcess.tla) | `ProcessService` × `DefaultTableProcessStore` × `TableProcessExecutor` × `Spark/Local` 引擎 × Track 1/Track 2 同表快照竞争 | 11 | 40 异构状态 / 深度 9 / **0 错误** | **4 / 4 违例**（重试全死、双发作业、迁桶误杀、快照过期 NPE） |

---

## 二、数学规约核心公式（TLA+ 形式化定义）

每个模块遵循拉姆波特标准时序逻辑范式：

$$
\text{Spec} \;\triangleq\; \text{Init} \;\land\; \Box[\text{Next}]_{\text{vars}} \;\land\; \text{Fairness}
$$

系统同时受两类形式化性质约束：
1. **状态不变式（Safety Invariants，$\Box P$）**：在任意可达状态上必须恒成立（无幽灵提交、无双主并发写湖、无内存-DB 撕裂、无孤儿任务）。
2. **时序活性（Temporal Liveness，$\Box(Q \Rightarrow \Diamond R)$）**：在强公平假设 $\text{SF}_{\text{vars}}(A)$（基础设施瞬时故障可恢复）下，任何进入非 `IDLE` 态的表必在有限步内收敛回 `IDLE`：

$$
\text{Prop\_EventuallyIdle} \;\triangleq\; \Box\big(\text{dbTableStatus} \neq \text{"IDLE"} \;\Rightarrow\; \Diamond(\text{dbTableStatus} = \text{"IDLE"})\big)
$$

---

## 三、TLC 穷举找出的 15 条 `dev` 最短反例轨迹与源码行号映射

以下每一条反例均由 `tlc2.TLC` 实机 BFS 搜索得出（最短步数保证，完整输出见 [03-tlc-counterexample-traces.md](./03-tlc-counterexample-traces.md)）：

| 编号 | 被证伪定理 | TLC 最短反例步数与关键交织序列 | 精确对应的 `dev` 源码漏洞根因 |
|---|---|---|---|
| **TLA-01** | `Inv_NoGhostCommitOrClosedResurrection` | **10 步**：`... -> CompleteTaskSuccess(1) -> CommitExecutorLatchProcess -> CancelActiveProcess(1) -> CommitNonGuardedSuccess` | `OptimizingCommitExecutor` 先拿到 `process` 引用等待 `process.lock`；取消操作完成 `CLOSED` 后未置 `detached=true`；`commit()` 未检查 `status == RUNNING`，**将已取消进程强行提交到湖表并把 DB 状态从 `CLOSED` 篡改回 `SUCCESS`**（`OptimizingQueue.java:2354-2402`） |
| **TLA-02** | `Inv_MemDbStatusCoherence` | **7 步**：`... -> PollTaskSuccess(1) -> AckTask(1) -> CompleteTaskOuterTxRollback(1)` | `TaskRuntime.complete()` 在外层 `NestedSqlSession` 未提交前调 `future.complete()` -> 内层 `makeVisible()` 提前把内存改为 `COMMITTING`；外层 JDBC 失败回滚后 DB 退回 `OPTIMIZING`，**内存与 DB 永久撕裂**（`TaskRuntime.java:150-154`、`DefaultTableRuntimeStore.java:398-415`） |
| **TLA-03** | `Inv_NoRunningProcessWithFinishTime` | **11 步**：`... -> CommitExecutorLatchProcess -> CommitNonGuardedBuildFail -> CommitExecutorLatchProcess -> CommitNonGuardedRepeatBranch` | `commit()` 在 `2374` 行先置 `hasCommitted = true` 再调 `buildCommit()`；若读库抛 `PersistenceException`，下周期命中 `if (hasCommitted)`，**写入 `status = RUNNING` 且 `finish_time > 0` 的畸形行并吞掉提交**（`OptimizingQueue.java:2365-2425`） |
| **TLA-04** | `Inv_NoOrphanPlannedTask` | **5 步**：`EvaluateToPending -> StartAsyncPlanning -> PlanPersistAndOffer -> PollTaskPersistFail(1)` | `poll()` 先执行 `taskQueue.poll()` 再执行 `task.schedule()` 写库；DB 异常回滚后任务状态恢复 `PLANNED` **但已永久丢失在 `taskQueue` 之外**，进程永远无法完成（`OptimizingQueue.java:1731-1740`） |
| **TLA-05** | `Inv_BlockerCommitMutualExclusion` | **8 步**：`... -> PollTaskSuccess(1) -> AcquireBlocker -> AckTask(1) -> CompleteTaskSuccess(1)` | `skipBlockedTables()` 仅在入规划前检查一次，`block()` 不校验 `status_code`（且 `TableBlocker.java:58-77` 漏写 `setPrevBlockerId`），外部锁与 Compaction 提交双向穿透 |
| **TLA-06** | `Inv_NoStrandedActiveTable` | **4 步**：`EvaluateToPending -> StartAsyncPlanning -> PlanFenceUnknownOwnership` | 规划栅栏遇 `ownership == UNKNOWN` 将表移出 `scheduler`；`completePlanning -> recoverOwnedTable` 因非 `OWNED` 正常返回，外层执行 `removePendingRecovery`，**表永久失联卡死在 `PLANNING`**（`OptimizingQueue.java:226-270`） |
| **TLA-07** | `Prop_EventuallyIdle`（时序活性） | **5 步（含无限 Stuttering 环）** + **守卫 `+pid` 死锁支路** | 除 `PLANNING` 失联外，Paimon PK FULL 在 `OptimizingCommitGuard` Tx1 写入 `+pid` 后若 Tx2 回滚，`seal()` 要求 `value <= 0` 永久抛异常，同时 `OptimizingCommitExecutor` 每 60s 抛 NPE/ISE，**表永久锁死在 `COMMITTING`**（`OptimizingCommitGuard.java:56-94`） |
| **TLA-08** | `Inv_NoSplitBrainCommit` | **8 步**：`n1` 加载 `b1` -> Leader 将 `b1` 迁给 `n2` -> `n1`（因空分片早退 + 无提交 Fencing）与 `n2` **并发执行 `BeginLakehouseCommit`** | `syncBucketTables()` 在 `assignedBucketIds.isEmpty()` 时直接 `return` 跳过卸载（`DefaultTableService.java:490-495`），叠加非 Paimon-PK-FULL 零提交 Fencing，双主并发写坏快照甚至在 Mixed-Hive 下物理误删数据文件 |
| **TLA-09** | `Inv_ServingNodeHasActiveHeartbeat` | **6 步**：`AcquireLease("n1") -> LeaderAssignBucket -> ExpireLease -> LoseLeadershipOnRenewFail("n1") -> SyncBucketTables("n1")` | `leadershipRevoked` 置真后在 `HeartbeatRunnable` 顶部直接 `return` 跳过 `upsertNodeHeartbeat()`，节点停止心跳却仍在 Master-Slave 模式下继续服务旧分片（`DataBaseHighAvailabilityContainer.java:244-255`） |
| **TLA-10** | `Inv_NoHealthyOptimizerMassacre` | **3 步**：`AcquireLease("n1") -> LeaderRunOptimizerKeeper("n1")`（或 Follower 晋升 Leader） | Follower `loadOptimizersFromDatabase()` 仅增删差集从不刷新内存 `touchTime`；切主 `onBecomeLeader()` 后立即将全集群健康 Optimizer 误判超时集中注销（`DefaultOptimizingService.java:748-808`） |
| **TLA-11** | `Inv_NoPermanentLeadershipRevocation` | **4 步**：`AcquireLease("n1") -> ExpireLease -> LoseLeadershipOnRenewFail("n1")` | 单次瞬时 DB 抖动丢租即永久锁死 `leadershipRevoked = true`，若所有节点先后抖动一次则**全集群永久无主**（`DataBaseHighAvailabilityContainer.java:69`） |
| **TLA-12** | `Inv_RetryBudgetEffective` | **4 步**：`... -> RegisterAndSubmitProcess -> EngineJobFails` | 5 参构造器将 `retryNumber (0)` 赋给 `maxRetryTime`，`0 >= 0` 使 `FAILED` 立即成终态，重试预算 100% 失效（`ProcessService.java:550-555`） |
| **TLA-13** | `Inv_AtMostOneLiveEngineJob` | **4 步**：`RegisterAndSubmitProcess -> TransientUnknownPollStatus -> RegisterAndSubmitProcess` | Spark HTTP 瞬时异常折叠为 `UNKNOWN` -> 退出轮询不改 DB 并 `untrack` 内存 -> 下周期再拉起第 2 个并发 Spark 维护任务（`HttpRemoteSparkStandAloneSubmit.java:182-217`） |
| **TLA-14** | `Inv_BucketMigrationPreservesJob` | **3 步**：`RegisterAndSubmitProcess -> BucketMigrateOutTableRemoved` | 分片再平衡触发 `fireTableRemoved` 时，`ProcessService` 未区分删表与迁桶，无条件 `cancelProcess` 强杀运行中的外部 Spark 作业（`ProcessService.java:737-748`） |
| **TLA-15** | `Inv_DualTrackSnapshotSafety` | **3 步**：`OptEnterPlanningSelectSnapshot -> RunSnapshotExpiration` | `PLANNING.isProcessing == false` 使快照过期删掉刚规划的 `targetSnapshotId`（提交时 NPE 或截断 Paimon CommitGuard 校验链），`deferCommitRecovery` 后 `getOptimizingProcess() == null` 直接触发维护器 NPE（`DefaultTableMaintainerContext.java:96-107`） |

---

## 四、Route A：一步到位声明式控制面（Declarative Control Plane）重构主轴

经 `TARGET_FIXED` 穷举验证通过的代数模型，锁定以下 **五大核心架构契约**：

1. **声明式 `Spec / Status + (ShardEpoch, StateVersion) CAS` 单一状态源**：
   - 外部命令（REST / 配置刷新 / 运维触发）只写期望态 `Spec`；控制循环只推进实际态 `Status`。
   - 所有状态写回强制附带 `(shardEpoch, stateVersion)` 乐观 CAS（等价于 `applyIf(sameResourceVersion)`），彻底废除无版本盲写的 `TableRuntimeMapper.updateRuntime` 与散落的 5 重隐式内存集合。
   - 根除 `NestedSqlSession` 内层提前 `makeVisible()`：所有内存投影发布与事件派发严格在顶层 JDBC 事务提交成功后触发。
2. **全格式统一的幂等提交栅栏（Unified Fenced Commit Protocol）**：
   - 将 `(shardEpoch, processId, status == RUNNING)` 提交前置栅栏与可幂等收敛的 `CommitGuard`（通过 Iceberg/Paimon 快照发布探测将悬空 `+pid` 确定性收敛至 `SUCCESS` 或 `-pid`）覆盖 **Paimon（PK & Append）与 Iceberg / Mixed 全格式**，零容忍幽灵提交与双主写湖。
3. **三轨合一的表级协调代数（Unified Table Action & Snapshot Pinning）**：
   - 将自优化（Track 2）、通用维护动作（Track 1）与内联治理（Track 3）收敛到统一的表级调和器与持久化 `pinnedSnapshotRange` / 修正版 `TableBlocker` 契约下，根除快照截断、双发维护作业与维护期 NPE。
4. **O(1) 事件驱动 `DelayQueue` Reconciler 取代全表轮询与线程阻塞**：
   - 以每资源单实例幂等单步 `Controller.invoke() -> TransitionResult {COMPLETED, FINISHED, UNCOMPLETED, FAILED}` + 斐波那契退避抖动 `DelayQueue` 取代 `TableProcessExecutor` 阻塞 `Thread.sleep(5000)` 与 `pollTask` 锁等待，支撑单节点 10 万级表调和。
5. **世代隔离的无损分片接管与健康租约状态机**：
   - 解除 `leadershipRevoked` 永久自杀门闩、修复 `syncBucketTables` 空分片卸载、补齐 Follower `touchTime` 同步与未认证 `Resource` 对账状态机，分片迁移时仅优雅脱离（Detach）本地控制器句柄而不误杀远端作业。
