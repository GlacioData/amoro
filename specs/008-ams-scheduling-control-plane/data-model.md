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

# Phase 1 Data Model: 面向十万级多格式湖仓表的声明式统一调度控制面

**Feature**: `specs/008-ams-scheduling-control-plane`
**Canonical Constraint Reference**: 本文档是 `amoro-common`、`amoro-ams` 及各格式插件模块中全部控制面实体、持久化表结构演进、内存信封布局与状态转移不变量的唯一权威定义；下游 `/speckit-tasks` 通过 `Entity.field` 精确引用此处约束。

---

## 1. `TableControlEnvelope`（十万表级极简常驻内存信封 — 对应 `PR-03`）

单张受管表在 AMS JVM 中唯一的常驻控制记录（空闲态严格 $\le 512\text{ B}$，$100,000$ 表总常驻 $\le 64\text{ MB}$），通过 `ConcurrentHashMap<Long, TableControlEnvelope>` 按 `tableId` 索引。

| 字段 (`Entity.field`) | 类型 | 内存开销与不变量约束 |
| :--- | :--- | :--- |
| `TableControlEnvelope.tableId` | `long` (8B) | 不可变全局唯一表 ID，与 `table_identifier.table_id` 严格一致。 |
| `TableControlEnvelope.formatCode` | `byte` (1B) | 映射至注册 `TableFormat` 索引（`ICEBERG`、`MIXED_ICEBERG`、`MIXED_HIVE`、`PAIMON`、`HUDI`、`LANCE` 等动态扩展）。 |
| `TableControlEnvelope.bucketId` | `short` (2B) | 所属分片桶号（interned ID）；`shardEpoch` 必须与本节点当前加载的权威分片世代一致。 |
| `TableControlEnvelope.shardEpoch` | `long` (8B) | 分片归属单调世代号；所有 DB CAS 与湖表提交均必须核对该值，落后则立刻触发本地卸载。 |
| `TableControlEnvelope.stateVersion` | `long` (8B) | 与 `table_runtime.state_version` 严格同步的乐观并发版本号；**仅在顶层 JDBC `afterCommit` 钩子内递增更新**。 |
| `TableControlEnvelope.specGeneration` | `long` (8B) | 外部期望态（`enabled`、`groupName`、手动触发/取消指令）单调代次号，供调和器判断是否存在未收敛期望变更。 |
| `TableControlEnvelope.phase` | `volatile ControlPhase` (4B) | 七态控制枚举：`IDLE`, `EVALUATING`, `PLANNING`, `EXECUTING`, `COMMITTING`, `RECONCILING_COMMIT`, `DRAINING`。 |
| `TableControlEnvelope.activeProcessId` | `volatile long` (8B) | 当前主活跃过程 ID（`0L` 表示无主活跃过程）；与 DB `table_runtime_state["process_id"]` 仅在 `afterCommit` 同步。 |
| `TableControlEnvelope.observedVersionId` | `volatile long` (8B) | 最近一次元数据探查观测到的表头版本（Iceberg/Paimon `snapshotId` 或 Lance `manifest.version`）。 |
| `TableControlEnvelope.lastReconciledVersionId` | `volatile long` (8B) | 上次完成评估/优化的表版本水位；两者相等且无周期维护到期时，表自动进入冷表长退避巡检。 |
| `TableControlEnvelope.minPinnedVersionId` | `volatile long` (8B) | 持久化 `version_pins` 中当前所有活跃动作钉住的最小版本下界（`Long.MAX_VALUE` 表示无钉住）。 |
| `TableControlEnvelope.activeActionMask` | `volatile int` (4B) | 位掩码（bit 0..4 对应 `REWRITE_DATA`、`BUILD_INDEX`、`EXPIRE_VERSIONS`、`RECLAIM_STORAGE`、`SYNC_METADATA`），提供 O(1) 活跃动作快筛。 |
| `TableControlEnvelope.configProfileId` | `volatile int` (4B) | 指向不可变 `ConfigProfilePool` 享元配置对象的整数句柄（十万张同模板表共享同一份只读配置对象，零重复 `HashMap`）。 |
| `TableControlEnvelope.mailBoxBits` | `AtomicInteger` (16B) | 低 2 位编码单飞邮箱状态：`IDLE(0)`、`QUEUED(1)`、`RUNNING(2)`；第 2 位编码 `dirtyWakeup(4)`；第 3 位编码 `detached(8)`。 |
| `TableControlEnvelope.nextDesiredNanos` | `volatile long` (8B) | 下次调和单调纳秒时间戳（`System.nanoTime()`）；仅在邮箱所有权转换或入队时更新。 |
| `TableControlEnvelope.backoffStep` | `volatile short` (2B) | 当前连续异常退避步数，索引斐波那契退避表 `{3,3,5,8,13,21,34,55}s` + `<=250ms` 抖动，成功即归零。 |

---

## 2. `SingleFlightMailBox`（单飞调和邮箱状态机 — 对应 `PR-03`）

取代分散的 `6+` 套 `ScheduledThreadPoolExecutor`，保证单表在全进程内天然串行、零漏唤醒、零嵌套锁。

| 状态/动作 (`Entity.field`) | 转移条件与原子语义 |
| :--- | :--- |
| `SingleFlightMailBox.wakeUp(envelope, delayNanos)` | 循环 CAS `mailBoxBits`：<br>1. 若 `detached == 1`，忽略返回；<br>2. 若 `state == IDLE`，CAS 改为 `QUEUED` 并插入 `DelayQueue`/分层时间轮（全系统每表至多 **1** 槽）；<br>3. 若 `state == RUNNING`，CAS 置 `dirtyWakeup = 1` 并 O(1) 返回；<br>4. 若 `state == QUEUED` 且 `delayNanos == 0` 需立即唤醒，更新 `nextDesiredNanos = now` 并按需触发早醒。 |
| `SingleFlightMailBox.acquire(envelope)` | Worker 从延迟队列弹出后，CAS `QUEUED -> RUNNING` 同时清 `dirtyWakeup = 0`；若 `detached == 1` 则直接丢弃不入队。 |
| `SingleFlightMailBox.release(envelope, result)` | Worker 执行完 `TableController.invoke()` 后：<br>1. 若抛 `TerminalState.INSTANCE` 或 `detached == 1`，CAS 转 `IDLE` 且不再入队；<br>2. 若 `result == UNCOMPLETED`、或 `dirtyWakeup == 1`、或存在下次周期到期时间，CAS `RUNNING -> QUEUED` 并按退避/周期计算 `nextDesiredNanos` 重入队；<br>3. 否则（纯稳态空闲且无定期任务），CAS `RUNNING -> IDLE` 零内存排队休眠。 |

---

## 3. `VersionedTableControlPersistence`（数据库演进与双元 CAS 持久化模型 — 对应 `PR-02`）

严格遵循 **Expand-Contract 零停机演进**，在 MySQL / PostgreSQL / Derby 三库 init 与 upgrade 脚本中仅做增量加列/加表/加索引，不删除任何存量字段。

| 持久化表 / 键 (`Entity.field`) | 新增列 / 结构定义 | 并发与索引不变量 |
| :--- | :--- | :--- |
| `table_runtime`（增量加列与索引） | 新增 `state_version BIGINT NOT NULL DEFAULT 0`、`shard_epoch BIGINT NOT NULL DEFAULT 0`；新增二级索引 `idx_bucket_id (bucket_id)` | 1. 废除无版本盲写 `updateRuntime`，所有状态演进必须调用 `updateRuntimeIfVersion`（`WHERE table_id = ? AND shard_epoch = ? AND state_version = ?`），要求影响行数 `== 1`；<br>2. `idx_bucket_id` 使十万表按分片加载从全表扫描降至 $O(\log N + K_{\text{bucket}})$ 索引范围扫。 |
| `bucket_shard_epoch`（新增权威分片世代表） | `PRIMARY KEY (cluster_name, bucket_id)`，列：`owner_node_key VARCHAR(128)`、`shard_epoch BIGINT NOT NULL DEFAULT 0`、`updated_at BIGINT NOT NULL` | 每次分片迁出/迁入对单行执行原子 CAS（`WHERE cluster_name = ? AND bucket_id = ? AND shard_epoch = ?`）递增 `shard_epoch`，根除多节点非原子 `persistAssignments` 导致的同分片双归属窗口。 |
| `table_process`（增量加列与索引） | 新增 `state_version BIGINT NOT NULL DEFAULT 0`、`action_class VARCHAR(32) DEFAULT NULL`；新增索引 `idx_table_status (table_id, status)` | 1. `updateProcessIfVersion` 强校验 `WHERE process_id = ? AND table_id = ? AND state_version = ?`；<br>2. 存量行 `action_class == NULL` 读取时按 `process_type` 懒映射（`MINOR/MAJOR/FULL -> REWRITE_DATA`，其余映射对应维护动作类），零迁移停机；<br>3. `ProcessDataExpiringExecutor` 物理删除 SQL 强制附加 `AND status IN ('SUCCESS','FAILED','CLOSED','CANCELED','KILLED')`，永不误删活跃行。 |
| `table_runtime_state["version_pins"]` | 启用 `.withOptimisticConcurrency()`；JSON 结构：`{"pins": [{"processId": 101, "actionClass": "REWRITE_DATA", "minVersionId": 42, "pinnedAt": ...}]}` | 进入 `PLANNING` 前原子写入，退回 `IDLE` 时原子摘除；`EXPIRE_VERSIONS` 与 `RECLAIM_STORAGE` 必须将 `min(pins[*].minVersionId)` 作为硬性保留下界（对应 `NextGenMultiFormatCoordinator::Inv_PinnedVersionNeverExpired`）。 |
| `table_runtime_state["commit_receipt"]` | 启用 `.withOptimisticConcurrency()`；JSON 结构：`{"processId": 101, "shardEpoch": 7, "state": "EMPTY|IN_FLIGHT|COMMITTED|SEALED", "commitToken": "amoro-101", "updatedAt": ...}` | 替代旧 `optimizing_commit_guard` 正负整数编码；取消/排空原子置 `SEALED`，正常提交 `EMPTY -> IN_FLIGHT -> COMMITTED`，崩溃恢复经 `CommitPublicationProbe` 确定性收敛至 `COMMITTED` 或 `SEALED`（对应 `NextGenReconcileKernel::Inv_ZeroGhostCommit` & `Prop_AlwaysConvergesToIdle`）。 |
| `table_runtime_state["action_lanes"]` | 启用 `.withOptimisticConcurrency()`；JSON 结构：`{"active": [{"processId": 101, "actionClass": "REWRITE_DATA", "actionName": "major-optimizing", "urgency": "REWRITE", "engine": "AMORO"}]}` | 单表全动作统一活跃槽记录，消除 Track 1（仅内存 `activeTableProcess`）与 Track 2（DB `process_id`）双轨互盲。 |
| `NestedSqlSession.afterCommitHooks` | `ThreadLocal` 栈绑定的顶层事务回调队列（`List<Runnable> afterCommit` / `afterRollback`） | 内层 `nestCount > 0` 的 `commit()` 仅追加回调而不执行内存投影；仅当 `nestCount == 0` 且 JDBC `commit()` 成功返回后按 FIFO 执行全部 `afterCommit`（更新 `TableControlEnvelope`、挂入 `ReadyProcessRing`、调用 `wakeUp`）；回滚则清空并执行 `afterRollback`。 |

---

## 4. `UnifiedTableAction` & `ActionArbiterModel`（多格式动作与冲突仲裁模型 — 对应 `PR-01` & `PR-04`）

| 字段 (`Entity.field`) | 类型 | 约束与多格式语义 |
| :--- | :--- | :--- |
| `UnifiedTableAction.actionClass` | `enum TableActionClass` | 五值封闭代数：`REWRITE_DATA`, `BUILD_INDEX`, `EXPIRE_VERSIONS`, `RECLAIM_STORAGE`, `SYNC_METADATA`。 |
| `UnifiedTableAction.urgency` | `enum ActionUrgency` | 确定性紧迫度偏序：`EMERGENCY(100) > CRITICAL_BLOCKER(90) > REWRITE(70) > INDEX(60) > NORMAL_MAINTENANCE(40) > LOW_GC(20)`；同级按格式插件声明的 `priorityOrder` 与等待时长打破平局。 |
| `UnifiedTableAction.capabilityTag` | `CapabilityTag` 值对象 | 规范化小写标识（默认 `cpu-general`；内置常量 `high-mem`、`rocksdb-disk`、`gpu-vector`、`simd-native`；支持插件自定义）；通过 `OptimizingTask.properties["amoro.task.capability"]` 与 `OptimizerRegisterInfo.properties["amoro.optimizer.capabilities"]` 零协议改造透传。 |
| `UnifiedTableAction.conflictPolicy` | `ActionConflictPolicy` | 函数契约 `boolean conflictsWith(ActionDescriptor active, ActionDescriptor candidate)`：<br>- 全局基线：同 `actionClass` 同范围互斥；`EXPIRE_VERSIONS` 与 `RECLAIM_STORAGE` 互斥；<br>- **Lance 专属规则**：`REWRITE_DATA`（Fragment Compaction 变更物理 `fragment_id`/行地址）与同表 `BUILD_INDEX`（`IVF_PQ`/`HNSW`/标量索引）声明为互斥串行；<br>- **Paimon / Iceberg 规则**：按分区/分桶作用域及 `VersionPin` 边界判定兼容。 |
| `UnifiedTableAction.executionMode` | `enum ExecutionMode` | `OPTIMIZER_TASKS`（1-to-N 扇出至 `ReadyProcessRing` + 可选集中 `CommitReceipt` 提交）或 `EXTERNAL_ASYNC_ENGINE`（非阻塞提交外部 Spark/Flink/Local 作业 + 邮箱异步轮询，瞬时 `UNKNOWN` 保持跟踪不丢句柄）。 |

---

## 5. `ReadyProcessRingModel` & `TaskRuntimeCasModel`（高吞吐派发与任务模型 — 对应 `PR-04`）

| 字段 (`Entity.field`) | 类型 | 约束与复杂度不变量 |
| :--- | :--- | :--- |
| `ReadyProcessRingModel.partitionKey` | `(String groupName, CapabilityTag capabilityTag)` | 每个资源组按能力标签独立分环；`Optimizer` 拉取时按自身声明的能力集合（老版本默认 `{cpu-general}`）在对应分环中竞争最优任务。 |
| `ReadyProcessRingModel.virtualQuotaHeap` | 索引最小堆 `IndexedMinHeap<ReadyProcessEntry>` | 仅存放当前至少有 `1` 个 `PLANNED` 任务的活跃过程（大小 $K_{\text{ready}}$）；键为虚拟完成时间 `virtualFinishTime`，`poll` / `updateQuota` / `remove` 严格 $O(\log K_{\text{ready}})$。 |
| `TaskRuntimeCasModel.commitBeforeDequeue` | 原子派发协议 | `pollTask` 执行顺序：① `peek()` 获取候选 `TaskRuntime` -> ② DB 执行 `UPDATE task_runtime SET status='SCHEDULED', optimizer_token=?, thread_id=?, start_time=?, properties=? WHERE process_id=? AND task_id=? AND status='PLANNED'`（校验 `affectedRows == 1`）-> ③ 仅在 `afterCommit` 内从内存待派发列表弹出任务并更新 `optimizingTasksMap` 计数。 |
| `TaskRuntimeCasModel.volatileFields` | `volatile` 状态与代次字段 | `TaskRuntime` 的 `status`、`token`、`threadId`、`startTime`、`attemptId` 全部声明 `volatile`；`TaskTimeoutReaper` 在归属分片节点本地对超时任务二次持锁校验 `(status, attemptId)` 后再执行 CAS 复位 `-> PLANNED` 并重新入环。 |

---

## 6. `LinkedTableBlockerModel`（链式互斥租约模型 — 对应 `PR-02` & `PR-04`）

| 字段 (`Entity.field`) | 类型 | 约束与校验规则 |
| :--- | :--- | :--- |
| `LinkedTableBlockerModel.prevBlockerId` | `long` | 修复 `TableBlocker.buildTableBlocker()` 遗漏赋值：`tableBlocker.setPrevBlockerId(prevBlockerId)`；无活跃前驱时取 `-1L`，存在活跃锁时取 `max(activeBlockerIds)`，严格命中 `uq_prev(catalog_name, db_name, table_name, prev_blocker_id)` 唯一索引允许同表多把不冲突锁安全共存。 |
| `LinkedTableBlockerModel.atomicBlockTx` | 单事务表级串行化 | `DefaultTableManager.block()` 将 `deleteExpiredBlockers -> selectBlockers -> conflictCheck -> insert` 收敛于同一事务且经表级互斥序列化，杜绝并发 `releaseBlocker` 撕裂 `uq_prev` 链导致两把互斥锁同时创建。 |
| `LinkedTableBlockerModel.bidirectionalFence` | 规划 + 提交双边界栅栏 | 1. 存在有效 `OPTIMIZE` 租约时：`ActionArbiter` 拒绝 `REWRITE_DATA` / `BUILD_INDEX` 新规划，且 `FencedCommitCoordinator` 在 `EMPTY -> IN_FLIGHT` 提交前置校验阶段拦截提交并触发 `DRAINING`；<br>2. 可配置策略决定 `block(OPTIMIZE)` 面对已在 `COMMITTING` 中的表是立刻抛 `BlockerConflictException` 还是等待短窗口排空。 |

---

## 7. `TwoPhaseResourceModel`（两阶段执行资源与 HA 模型 — 对应 `PR-05`）

| 字段 (`Entity.field`) | 类型 | 约束与状态转移 |
| :--- | :--- | :--- |
| `TwoPhaseResourceModel.resourceStatus` | `resource.resource_status VARCHAR(32) NOT NULL DEFAULT 'AUTHENTICATED'` | 显式四态：`PROVISIONING` -> `AUTHENTICATED` -> `DRAINING` -> `RELEASED`（存量行默认 `AUTHENTICATED` 零停机兼容）。 |
| `TwoPhaseResourceModel.provisionDeadlineTs` | `resource.provision_deadline_ts BIGINT DEFAULT NULL` | 扩容先落库 `PROVISIONING` 行（设 `provisionDeadlineTs = now + provisionTimeout`）再调用容器基础设施 `requestResource` 并回填句柄；`OptimizerGroupKeeper` 计入未超时的 `PROVISIONING` 核心数防重复超发风暴；超期或人工调用 `releaseOptimizer` 时允许零依赖 `optimizer` 表直接销毁底层容器。 |
| `TwoPhaseResourceModel.evictOnRelease` | 主动释放闭环 | `OptimizerController.releaseOptimizer` 释放已认证资源后，同步通知 `DefaultOptimizingService.evictOptimizerNow(token)` 驱逐内存授权并立刻重排其名下在途 `SCHEDULED/ACKED` 任务。 |
| `TwoPhaseResourceModel.leaderHydrateTouch` | 切主心跳水合 | Follower `loadOptimizersFromDatabase()` 刷新全部交集 token 的 `touchTime`；`onBecomeLeader()` 必须先同步 DB 最新 `touchTime` 再启动 `OptimizerKeeper`。 |
| `TwoPhaseResourceModel.recoverableHaLease` | 可自愈 HA 租约 | 移除 `DataBaseHighAvailabilityContainer.leadershipRevoked` 不可逆门闩；`upsertNodeHeartbeat()` 独立周期执行不因降级中断；租约过期判定使用 DB 服务端时间/相对窗口抗时钟漂移。 |
