<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance
 - with the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# Phase 0 Research: 面向十万级多格式湖仓表的声明式统一调度控制面重构

**Feature**: `specs/008-ams-scheduling-control-plane`
**Branch**: `feat/ams-scheduling-control-plane`（基于 `dev@b2871f13d`）
**Formal Verification Baseline**: [NextGenReconcileKernel.tla](./tla/NextGenReconcileKernel.tla) · [NextGenMultiFormatCoordinator.tla](./tla/NextGenMultiFormatCoordinator.tla) · [NextGenShardedScaleScheduler.tla](./tla/NextGenShardedScaleScheduler.tla)

本文件汇总进入 Phase 1 详细数据模型与接口契约设计前的 **8 项关键架构决策（R-01 ~ R-08）**，全部立足于当前 `amoro-ams` / `amoro-common` / `amoro-format-*` 源码、`ams-{mysql,postgres,derby}-init.sql` 数据库结构及 `amoro_optimizing_service.thrift` 协议实证，逐一消解规模瓶颈、并发缺陷与多格式扩展张力。

---

## R-01：如何承载 `100,000+` 湖仓表而不发生堆内存爆炸与线程饥饿？

- **Decision**:
  1. **极简常驻信封（`TableControlEnvelope`）+ 配置享元池（`ConfigProfilePool`）**：
     - 将每张受管表在 JVM 内的常驻对象收敛为定长标量结构 `TableControlEnvelope`（仅持有 `tableId`、`shardId`、`shardEpoch`、`stateVersion`、`specGeneration`、`phaseCode`、`activeProcessId`、`observedVersionId`、`lastReconciledVersionId`、`minPinnedVersionId`、`activeActionMask`、`configProfileId`、`nextDesiredNanos`、`backoffStep` 与打包 `mailBoxState/dirtyBit` 的 `AtomicInteger`），单表空闲常驻严格控制在 `256B ~ 512B`（`100,000` 表 $\approx 51\text{ MB}$）。
     - 同一集群中大量表共享相同或近乎相同的 `table_config` 属性组合，通过不可变内容哈希享元池 `ConfigProfilePool`（带弱引用/LRU 清理）去重，消除十万份重复 `HashMap<String, String>`；仅在 `EVALUATING/PLANNING` 活跃窗口短暂按需水合 `AmoroTable` 与分析快照，退出即释放。
  2. **全局唯一单飞邮箱调度器（`SingleFlightMailBoxScheduler`）**：
     - 废除原先为每张表在 `TableRuntimeRefreshExecutor`、`OptimizingCommitExecutor`、`BlockerExpiringExecutor`、`ProcessDataExpiringExecutor` 及 $M$ 个 `ActionCoordinatorScheduler` 中重复创建 `6+` 个定时任务的做法（十万表即 `600,000+` 队列节点）。
     - 统一收敛为 **每表至多 1 个排队槽位** 的单飞邮箱：外部唤醒（Catalog 提交、REST 指令、Task 完成回调）仅做 O(1) `AtomicInteger` CAS（`IDLE -> QUEUED` 入堆，`RUNNING` 时置 `dirtyBit = 1`），Worker 线程弹出独占执行无阻塞 `Controller.invoke()` 后再决定重排或归于 `IDLE`。
     - 冷表（`observedVersionId == lastReconciledVersionId` 且无活跃动作）采用 AIMD + 斐波那契退避上限与启动均匀打散抖动，防止十万表启动齐步共振。
  3. **全链路非阻塞异步化（Zero `Thread.sleep`）**：
     - 调和 Worker 线程纯 CPU / 内存判定与轻量 DB CAS，所有远程存储扫描/规划、湖表提交及外部 Spark/Flink 状态探查均委托至有界异步池（`EvalPlanPool`、`CommitProbePool`、`AsyncExternalPoller`），调用即返回 `TransitionResult.UNCOMPLETED`，完成后回调 `mailBox.wakeUp(tableId)`，彻底消灭 `TableProcessExecutor` 的 `while + Thread.sleep(5000)` 线程池饥饿。
  4. **数据库分片加载索引补齐**：
     - 核查 `ams-mysql-init.sql:131-144` 发现 `table_runtime` 仅有 `PRIMARY KEY (table_id)` 与 `idx_status_and_time`，**缺失 `bucket_id` 索引**！十万表规模下 `selectRuntimesByBucketIds` 退化为全表扫描。必须新增 `idx_bucket_id (bucket_id)`，并对启动加载实行分页流式读取。
- **Rationale**:
  - 内存占用从 `O(N_tables * (MapSize + AnalysisSize + 6 * FutureNode))` 降至 `O(N_tables * 512B + K_active * ActivePayload)`，堆开销降低 `20x ~ 50x`；
  - 单飞邮箱在结构上消除同表并发重入，天然杜绝 `L1 <-> L2` ABBA 死锁（[DefaultTableRuntime.java:1109-1113](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableRuntime.java)）。
- **Alternatives considered**:
  - *纯保留 `ScheduledThreadPoolExecutor` 仅调大线程数*：无法消除 `600k+` 定时节点、无法解决 `TableProcessExecutor` 阻塞睡眠、无法提供单表零重入保证。
  - *引入外部消息队列（Kafka/RocketMQ）驱动表调和*：显著增加 AMS 运维部署复杂度，破坏 Apache Amoro 轻量级单二进制 + RDBMS 开箱即用体验。

---

## R-02：如何彻底根除 `NestedSqlSession` 内存-DB 撕裂与无版本盲写？

- **Decision**:
  1. **引入顶层事务提交后置屏障（`TransactionSynchronization` / `NestedSqlSession.afterCommit`）**：
     - 在 `NestedSqlSession`（`amoro-ams/.../persistence/NestedSqlSession.java:71-85`）维护当前线程最外层事务绑定的 `List<Runnable> afterCommitHooks` 与 `afterRollbackHooks`。
     - `DefaultTableRuntimeStore` / `VersionedTableControlStore` 在内层 `commit()` 期间不再立即调用 `makeVisible()` 或派发 `RuntimeHandlerChain` 事件，而是向 `NestedSqlSession` 注册 `afterCommit` 钩子；只有当 `nestCount` 归零且真正 JDBC `connection.commit()` 成功后，才按序刷新内存 `TableControlEnvelope`、注册 `ReadyProcessRing` 与触发 `wakeUp`；一旦外层回滚，清空钩子列表，**实现 100% 内存-DB 强一致**（证明见 `NextGenReconcileKernel::Inv_ExactMemDbCoherence`）。
  2. **全表与状态行双元 CAS（`shard_epoch` + `state_version`）**：
     - 在 `table_runtime` 新增 `state_version BIGINT NOT NULL DEFAULT 0` 与 `shard_epoch BIGINT NOT NULL DEFAULT 0`，在 `table_process` 新增 `state_version BIGINT NOT NULL DEFAULT 0`；
     - `TableRuntimeMapper.updateRuntimeIfVersion` 与 `TableProcessMapper.updateProcessIfVersion` 强制附带 `WHERE ... AND shard_epoch = #{expectedShardEpoch} AND state_version = #{expectedStateVersion}` 并断言返回 `affectedRows == 1`（`0` 行抛 `RuntimeStateConflictException` 由调和器下轮重读收敛，绝不盲写覆盖）。
     - 启用 `table_runtime_state` 上全部核心控制键（`version_pins`、`commit_receipt`、`action_lanes`、`optimizing_state`）的乐观并发校验（`StateKey.withOptimisticConcurrency()`）。
- **Rationale**:
  - `table_runtime_state` 表本身已存在 `state_version` 字段与 `setStateValueIfVersion` SQL，此前因所有业务 `StateKey` 均未开启乐观校验而形同虚设；配合 `afterCommit` 钩子即可一次性消除 TLA-02（内存-DB 撕裂）与多节点盲写覆写。
- **Alternatives considered**:
  - *改用悲观 `SELECT ... FOR UPDATE` 贯穿规划与提交*：长事务持有数据库行锁会迅速打满 RDBMS 连接池并引发跨表锁升级，无法支撑十万表高并发。

---

## R-03：如何以统一契约兼容 Iceberg、Paimon、Mixed、Hudi 与 Lance（含向量索引与异构硬件路由）？

- **Decision**:
  1. **定义格式无关的 `FormatLifecyclePlugin` SPI（置于 `amoro-common`）**：
     - 保留现有 `ProcessFactory` / `TableOptimizingPlanner` / `TableOptimizingCommitter` 接口的向后兼容桥接层，在 `org.apache.amoro.controlplane.spi` 新增面向新一代控制面的统一插件契约：
       - **五大标准动作类别（`TableActionClass`）**：`REWRITE_DATA`、`BUILD_INDEX`、`EXPIRE_VERSIONS`、`RECLAIM_STORAGE`、`SYNC_METADATA`；
       - **统一版本坐标系（`TableVersionStamp`）**：将 Iceberg `snapshotId/seq`、Paimon `snapshotId`、Lance Dataset `manifest.version (uint64)` 抽象为单调可比的长整型版本标识；
       - **冲突矩阵契约（`ActionConflictPolicy`）**：由格式插件声明同表动作对 `(a1, a2)` 是否互斥（例如 Lance `REWRITE_DATA` 合并片段会改变行地址，与同表 `BUILD_INDEX` 向量索引构建声明为互斥串行；Iceberg/Paimon 的 `EXPIRE_VERSIONS` 与 `RECLAIM_STORAGE` 互斥）；
       - **异构能力标签（`CapabilityTag`）**：规划结果可为子任务声明能力需求（默认 `CPU_GENERAL`，可扩展 `HIGH_MEM`、`ROCKSDB_DISK`、`GPU_VECTOR`、`SIMD_NATIVE`），零修改 Thrift 协议，直接通过现有 `OptimizingTask.properties`（`amoro.task.capability`）与 `OptimizerRegisterInfo.properties`（`amoro.optimizer.capabilities`）透传；
       - **幂等发布探测契约（`CommitPublicationProbe`）**：要求每个支持集中提交的格式实现只读探测方法 `ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt)`，返回 `{PUBLISHED, NOT_PUBLISHED, INDETERMINATE}`。
  2. **消除 `amoro-ams` 中所有格式私有分支与三轨混写**：
     - Track 1（维护动作）、Track 2（数据合并/索引构建）与 Track 3（内联状态刷新/过期）统一注册为 `TableController` 托管的 `TableAction`，共享同一套 `ActionArbiter`、`VersionPin`、`table_process`（带 `action_class` / `process_type` 明确分类隔离）与控制台取消接口。
     - `AmsOptimizingHistory` 与 `DefaultTableManager.selectTableMaxProcessIds` 严格按 `action_class IN ('REWRITE_DATA', 'BUILD_INDEX')`（兼动态 `OptimizingType.values()`）过滤，彻底避免高频维护任务冲刷表优化概览。
- **Rationale**:
  - 核查 `amoro_optimizing_service.thrift:23-49`：`OptimizingTask.properties`、`OptimizerRegisterInfo.properties` 与 `OptimizingTaskResult.summary` 均已是原生 `optional map<string, string>`，承载能力标签与 `TASK_ATTEMPT_ID` 实现 **0 Thrift IDL 破坏性变更**、新旧 Optimizer 100% 滚动兼容。
  - 核查 `remotes/czy/lance-8.0.0-upgrade` 中的 `amoro-format-lance` 模块结构：Lance 的核心运维需求恰恰是 Fragment Compaction（`REWRITE_DATA`）、Vector/Scalar Index 构建（`BUILD_INDEX` + `GPU_VECTOR` 路由）与 Dataset Version Prune（`EXPIRE_VERSIONS` + `VersionPin`），该抽象无需在 `amoro-ams` 写一行 `if (format == LANCE)`。
- **Alternatives considered**:
  - *为 Lance 另建一套独立的 `VectorIndexService` 调度器*：将制造第 4 条平行调度轨，重演 Track 1 vs Track 2 的同表快照碰撞与资源争抢灾难。

---

## R-04：如何用可探测提交存证（`CommitReceipt`）根除幽灵提交（TLA-01）与 `+pid` 永久死锁（TLA-07）？

- **Decision**:
  1. **废除脆弱内存布尔门闩 `hasCommitted` 与不可恢复正数 `+processId` 护栏**，改为持久化四态记录 `CommitReceipt(processId, shardEpoch, state ∈ {EMPTY, IN_FLIGHT, COMMITTED, SEALED}, commitToken, updatedAt)`：
     - **取消 / 排空路径（`ToDraining -> IDLE`）**：在 CAS 事务内原子写入 `CommitReceipt.state = SEALED`、`table_process.status = CLOSED/CANCELED`、`task_runtime -> CANCELED`、`table_runtime.phase = IDLE` 并置本地句柄 `detached = true`。
     - **提交通道前置栅栏**：进入提交前先在短事务内执行 CAS：`EMPTY -> IN_FLIGHT`（强制校验 `shard_epoch == expected`、`table_process.status == RUNNING`、`phase == COMMITTING`、`activeBlocker(OPTIMIZE) == false`）。任意一项失败则立即退出，**零幽灵提交可能**。
     - **无数据库行锁持有下执行湖表提交**：释放短事务锁后调用格式层 `TableOptimizingCommitter.commit()`（并携带 `commitToken = processId` 写入快照/提交元数据），避免持 RDBMS 行锁阻塞外部 I/O。
     - **正常结束与崩溃自愈（`RECONCILING_COMMIT`）**：若提交正常返回，原子写 `IN_FLIGHT -> COMMITTED` 归档回 `IDLE`；若提交期间抛出不确定异常或 AMS 崩溃重启，下一轮调和自动进入 `RECONCILING_COMMIT`，调用格式插件的只读 `CommitPublicationProbe.probe()`：
       - `PUBLISHED` $\Rightarrow$ 确定性推进 `IN_FLIGHT -> COMMITTED`、`table_process = SUCCESS`、推进水位回 `IDLE`；
       - `NOT_PUBLISHED` $\Rightarrow$ 确定性封禁 `IN_FLIGHT -> SEALED`、`table_process = FAILED/CLOSED`、保留水位回 `IDLE`；
       - `INDETERMINATE`（如瞬时存储不可达）$\Rightarrow$ 保持 `RECONCILING_COMMIT` 交由单飞邮箱斐波那契退避重探。
- **Rationale**:
  - 在 `NextGenReconcileKernel.tla` 中已通过 TLC 穷举证明 `Inv_ZeroGhostCommit` 与时序活性 `Prop_AlwaysConvergesToIdle` 在任意崩溃点（提交前崩、提交后崩、取消竞争）下 100% 成立。
  - 同时释放了旧 `OptimizingCommitGuard` 在 Tx2 中**持 MySQL 行锁执行远程 S3/HDFS 湖表提交**的高危连接池阻塞隐患。
- **Alternatives considered**:
  - *仅在旧 `OptimizingCommitGuard` 增加一个手工运维 REST 接口强制清零 `+processId`*：属于人工救火补丁，无法保证自动化活性收敛，且存在人工误清导致重复提交风险。

---

## R-05：如何实现 $O(\log K_{\text{ready}})$ 公平派发与先落库后出队（根除 TLA-04）？

- **Decision**:
  1. **构建按 `(groupName, capabilityTag)` 分区的 `ReadyProcessRing`**：
     - 仅在 `afterCommit` 确认进程存在 `PLANNED` 任务时将其登记入环，所有 `PLANNED` 任务派发完毕或进入 `COMMITTING/DRAINING` 时立即移出环（活跃度 $K_{\text{ready}} \ll N_{\text{total}}$）。
     - 队列排序采用基于虚拟配额完成时间（Virtual Finish Time = `max(groupVirtualClock, tableVirtualTime) + taskCostWeight / tableQuotaWeight`）的索引最小堆，无缝兼容既有 `QuotaOccupySorter` 与 `BalancedSorter` 公平语义，单次 `pollTask` 耗时严格 $O(\log K_{\text{ready}})$。
  2. **先落库 CAS 后出队（Commit-Before-Dequeue）**：
     - `pollTask` 从就绪过程 `peek()` 首个 `PLANNED` 任务，先执行单次原子 DB 更新（`UPDATE task_runtime SET status = 'SCHEDULED', optimizer_token = ..., thread_id = ..., properties = ... WHERE process_id = ? AND task_id = ? AND status = 'PLANNED'`），**仅在 DB 提交成功后的 `afterCommit` 回调中**才将该任务从内存就绪队列移除并递增在途配额计数。若 DB 失败，任务完好留在就绪队列，零孤立任务。
  3. **取消 `pollTask` 中的 `3s` 全局条件锁阻塞**：
     - 无就绪任务时立即返回 `null` 给 Optimizer（由客户端自身短退避重试），并将待规划表的触发彻底交由 `SingleFlightMailBoxScheduler` 异步驱动，彻底解耦 Thrift IO 线程与 Planning 线程。
  4. **修复 `TaskRuntime` 可见性与 `PartialCommit` 排空**：
     - `TaskRuntime` 核心状态字段全部加 `volatile`；进入 `PartialCommit` 前先原子排空并取消剩余未完成任务，从就绪环注销该过程，根除并发派发与后续失败覆盖已进入 `COMMITTING` 进程的竞态。
- **Rationale**:
  - 彻底消解 `OptimizingQueue.pollTask` 的全表锁竞争、TLA-04 孤立任务及漏洞 #7（PartialCommit 误判失败）。
- **Alternatives considered**:
  - *继续在 `pollTask` 同步触发 `fillPlanningSlots` + `awaitPlanningCompleted`*：将 Thrift RPC 工作线程池与规划吞吐死耦，十万表高并发拉取下必然引发线程雪崩。

---

## R-06：如何实现全周期版本窗口钉住与链式原子 `TableBlocker`（根除 TLA-05 / TLA-15）？

- **Decision**:
  1. **持久化 `VersionPin`（`table_runtime_state["version_pins"]`）**：
     - 任何 `REWRITE_DATA` 或 `BUILD_INDEX` 在 `EVALUATING -> PLANNING` 转换时，将 `(processId -> minPinnedVersionId)` 与状态流转在同一事务内持久化写入 `version_pins`，并同步投影到 `TableControlEnvelope.minPinnedVersionId`；仅当过程进入 `IDLE`（`COMMITTED` 或 `SEALED`）时释放。
     - `EXPIRE_VERSIONS` 与 `RECLAIM_STORAGE` 执行前统一从持久化 `VersionPinStore` 读取 `effectivePinFloor = min(allActivePins)`，彻底替代原先依赖内存 `tableRuntime.getOptimizingProcess().getTargetSnapshotId()` 的易碎路径——即使在 `PLANNING`、`RECONCILING_COMMIT` 或重启恢复窗口下，也绝无 NPE 且绝不误删基准快照或截断 Paimon/Lance 校验链。
  2. **修复 `TableBlocker` 链式唯一索引与事务原子性**：
     - 修复 `TableBlocker.buildTableBlocker()` 遗漏的 `tableBlocker.setPrevBlockerId(prevBlockerId)`；
     - 将 `DefaultTableManager.block()` 的 `deleteExpired -> selectActive -> conflictCheck -> computeMaxPrevId -> insert` 收敛到单事务并按表粒度串行保护（避免并发 `releaseBlocker` 撕裂 `uq_prev` 链导致两把互斥锁同时插入）；
     - `ActionArbiter` 在规划准入与提交前置栅栏两处均强检 `BlockableOperation.OPTIMIZE` 租约，实现 Blocker 与 Compaction 提交双向零穿透。
- **Rationale**:
  - 直接对应 `NextGenMultiFormatCoordinator.tla` 中的 `Inv_PinnedVersionNeverExpired` 与 `Inv_BlockerChainConsistent`，一次性消灭双轨快照碰撞与 `uq_prev=0` 故障。
- **Alternatives considered**:
  - *仅把 `OptimizingStatus.PLANNING.isProcessing` 改为 `true`*：仍无法解决 `deferCommitRecovery` / 重启恢复期间内存 `optimizingProcess == null` 的 NPE，也无法支撑多动作并发钉住不同版本下界。

---

## R-07：如何根除 HA 失主自杀门闩、空分片双主与分片迁移误杀（TLA-08 ~ TLA-14）？

- **Decision**:
  1. **可自愈 DB HA 租约 + 心跳彻底解耦**：
     - 移除 `DataBaseHighAvailabilityContainer.leadershipRevoked` 单向自杀门闩；
     - 将 `upsertNodeHeartbeat()` 独立于选主状态之外无条件执行（除非节点处于 `shutdown`），使降级后的节点持续健康上报存活心跳并在租约空闲时重新参选；
     - `HaLeaseMapper` 与 `BucketAssignMapper` 租约/心跳超时判定统一采用 DB 服务端时间（`CURRENT_TIMESTAMP` / 数据库毫秒函数）或带单调 `version` 相对窗口，免疫跨节点时钟漂移。
  2. **单桶原子世代表 `bucket_shard_epoch` + 空分片安全卸载**：
     - 新增 `bucket_shard_epoch (cluster_name, bucket_id, owner_node_key, shard_epoch, updated_at)`，分片迁移按单桶执行原子 CAS 递增 `shard_epoch`（废除非事务逐节点覆盖的 `persistAssignments` 竞态窗口）；
     - 移除 `DefaultTableService.syncBucketTables()` 第 `490-495` 行 `if (assignedBucketIds.isEmpty()) return;` 早退逻辑——空分片时完整卸载所有本地 `TableControlEnvelope`；
     - `PeriodicTableScheduler`（过渡期）与 `SingleFlightMailBoxScheduler` 均校验 `(tableId, shardEpoch)` 身份匹配，彻底根除迁出再迁回时的旧实例饥饿。
  3. **分片迁移无损脱离（Detach）与每节点独立任务超时巡检**：
     - 区分 `TableRemovalCause.TABLE_DROPPED`（关闭并清理 DB 进程）与 `TableRemovalCause.SHARD_MIGRATED`（仅本地 `detach` 邮箱与观察句柄，严禁取消共享外部作业）；
     - 通用流程 `DefaultTableProcessStore` 修复 5 参构造器 `maxRetryTime` 误传 Bug，远程探查瞬时 `UNKNOWN` 作为可重试观测保留跟踪，本地引擎任务跨重启按 `nodeSessionId` 自动识别旧句柄失效并重置；
     - 每个分片归属节点各自对本节点持有的活跃表执行 `TaskTimeoutReaper`（`ackTimeout` / `execTimeout`），消除 Master-Slave 模式下 Follower 表任务永不超时的盲区。
- **Rationale**:
  - 全部 7 条分布式缺陷已在 `NextGenShardedScaleScheduler.tla` 中完成 46,557 次转移穷举证明（0 错误）。
- **Alternatives considered**:
  - *要求所有多节点集群必须部署 ZooKeeper、废弃 DB HA*：违背 Amoro 面向云原生轻量部署提供零外部组件依赖 DB HA 的产品定位。

---

## R-08：如何重塑两阶段执行资源状态机与切主心跳保真（TLA-10 & Resource Leak）？

- **Decision**:
  1. **落地两阶段 `ResourceStatus` 持久态（`PROVISIONING -> AUTHENTICATED -> DRAINING -> RELEASED`）**：
     - 在 `resource` 表新增 `resource_status VARCHAR(32) NOT NULL DEFAULT 'AUTHENTICATED'` 与 `provision_deadline_ts BIGINT DEFAULT NULL`；
     - 扩缩容顺序改为 **先写 DB `PROVISIONING` 记录 -> 再调容器基础设施拉起并回填外部句柄**（若提交前崩溃，超时对账器可自动清理或回滚；若基础设施失败则立即标记清理）；
     - `OptimizerGroupKeeper` 计算可用核心数时统计 `SUM(PROVISIONING 未超时 + AUTHENTICATED)`，根除 K8s/YARN 慢启动期间的 Pod 超发风暴；
     - `OptimizerController.releaseOptimizer(resourceId)` 移除 `Preconditions.checkState(!optimizerInstances.isEmpty())` 死锁断言——对 `PROVISIONING` 状态资源直接按 `resource` 属性销毁底层容器并删库，对 `AUTHENTICATED` 资源同步调用 `DefaultOptimizingService.evictOptimizerNow(token)` 立刻清理内存授权并重排其名下在途任务。
  2. **Follower 心跳刷新与 Leader 晋升水合**：
     - Follower 周期 `loadOptimizersFromDatabase()` 同步更新 `localTokens ∩ dbTokens` 已有实例的 `touchTime`；
     - `onBecomeLeader()` 启动 `OptimizerKeeper` 前强制全量从 DB 水合最新 `touchTime`，彻底根除主从切换全群健康 Optimizer 误杀雪崩。
- **Rationale**:
  - 完全闭环 `AbstractOptimizerContainer` 长期悬空的 `ResourceStatus` 枚举，并将 `OptimizerController`、`DefaultOptimizerManager` 与 `DefaultOptimizingService` 的三方割裂收敛为单一真实状态源。
- **Alternatives considered**:
  - *仅在 `OptimizerGroupKeeper` 内存里放一个临时冷却计时器防重复扩容*：AMS 重启或切主后内存冷却丢失，且仍无法解决未认证卡死容器无法释放的运维死锁。
