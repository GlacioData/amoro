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

# Phase 0 Architecture Research: 统一生命周期控制面全量切流、三通道调度重构与多湖 SPI 收口

**Feature**: `010-unified-lifecycle-scheduling-spi`
**Date**: 2026-12-13 (Post-Codex `/code-review-and-quality` Revision)
**Baseline**: `feat/ams-unified-lifecycle-scheduling`（基于 `feat/ams-optimizing-control-plane` `2f27be945`；Java 11 为测试与验收运行环境，生产代码严格通过 JDK 8 标准库 API 兼容检查）

---

## R-01: 生产全量切流、评估期执行要求与三层资格解耦（FR-001 / Q3 / C-05 / C-07 / C-19）

- **Decision**:
  1. **表级生命周期纳管解耦**：调整 `OptimizingControlPlaneRuntime` 真实入口（`attach()` / `attachAndRecover()` / `attachInternal()`，`OptimizingControlPlaneRuntime.java:227–237`），将其 `OptimizingGroupCoordinator` 参数放宽为 `@Nullable`，并全面消除 `L267/270/289–296/617` 的隐式 `group` 非空解引用；所有受管表均独立挂载至统一控制面，`TableRuntimeRefreshExecutor`（`L122–129`）在版本或配置变更时无论自优化开关真假均唤醒控制面邮箱。
  2. **评估期显式声明 `ExecutionRequirement`（消除 C-05 仲裁信息盲区）**：在 `TableActionEvaluation`（必要结果）上绑定不可变、带判别式工厂的 **`ExecutionRequirement`**（`OPTIMIZER_TASKS(capability)` / `LOCAL_AMS_MAINTENANCE(concurrencyLimit, pinCapability)` / `EXTERNAL_ASYNC_ENGINE(engineName, pinCapability)`）。仲裁器在 `plan()` 之前即可精确识别每个候选动作的通道、外部引擎、动作并发限额与 Pin 排除能力——即使同名同类的 Paimon `clean-orphans` 也能按表状态清晰区分为“静态表本地围栏推水位”与“非静态表远程 Spark 提交”；若 `plan()` 期间表状态漂移导致所需通道改变，必须返回 `REPLAN_REQUIRED` 释放本次准入并重回仲裁。
  3. **三层独立判定与规划许可去环（消除 C-07）**：
     - 取消 `TableTransitions.java:555` 与 `L472–500` 的生产跳过和 `!optimizingAllowed` 短路（**PR3 将统一维护执行、恢复、重试与接管全量门控关闭、仅由隔离测试注入启用，生产维持唯一旧所有者 `ProcessService`；PR4 单一原子切换解除旧 Handler/恢复/重试权并开启新维护恢复与准入，彻底消除 C-19 / F07 双重调度与双恢复窗口**）；
     - 将“优化资源等待需求”与“占槽执行 owner”彻底分离：分布式优化候选未获规划许可或缺少在线核/能力标签时，仅向 `OptimizingGroupCoordinator` 登记**可撤回的表级需求**（不依赖占槽 PID checkpoint，不写 `ActionLane`），表停留在 `IDLE`（通过 `pendingUrgency > 0` 投影 `PENDING`）；当资源就绪唤醒邮箱时与维护动作公平竞争；若维护胜出，立即撤回未消费的规划许可。
- **Rationale**: 源码证实 `ActionDescriptor` 与 `TableActionEvaluation` 均不含执行通道与引擎名（C-05），且原 `TableTransitions.java:468–471,644–670` 在选出动作后才生成 PID 并向 `OptimizingGroupCoordinator.hasPlanningGrant(envelope, processId)` 申请许可（C-07）。引入评估期 `ExecutionRequirement` 并拆离可撤回需求后，三层解耦在逻辑与源码调用序上完全闭合。
- **Alternatives Considered**:
  - *先调用 `plan()` 再做资源仲裁*：否决——会对不具备资源的表反复触发昂贵的对象存储清单扫描。
  - *按 `TableActionClass` 硬编码推导执行通道*：否决——Paimon 远程 `expire-snapshots`、Iceberg 本地 `expire-snapshots` 与 Paimon 静态表 `clean-orphans` 证明同类动作可映射不同通道。

---

## R-02: 单表严格串行、两阶段 Lane 校验与真实到期防饥饿（FR-002 / Q4 / C-06 / C-08）

- **Decision**:
  1. **分离 `admitNewAction` 与 `publishOwnedPlan`（消除 C-06 自冲突）**：
     - **`admitNewAction(...)`**：要求当前 `activeLanes` 严格为空（硬单表串行上限 `≤ 1`），且无未解除的遗留恢复屏障；
     - **`publishOwnedPlan(planningProcessId, expectedEpoch, descriptor, activeLanes, ...)`**：要求 `activeLanes` 中**仅存在唯一一条属于本规划过程 `(planningProcessId, actionClass, actionName)` 的条目**，杜绝 `TableTransitions.java:919–950` 在规划发布时被自己写下的 Lane 拒绝；
     - 在 `ActionLaneStore` 持久层边界硬拒绝写入第二个不同 `processId` 的 owner；当规划发布将临时 PID 替换为最终 PID 时，在同一 `FencedTableTransaction` 内原子迁移 `ActionLane`、`VersionPin`、`LifecycleCheckpoint` 与 `table_process`；`parkPending()`、`discardPlan()`、规划异常与取消路径（`TableTransitions.java:738–748,1054–1072`）全部对称释放本过程拥有的 Lane。
  2. **基于真实计划截止时间的 `ActionScheduleState` 防饥饿（消除 C-08 反例）**：
     - 在 `LifecycleCheckpoint` 中按稳定动作身份键 `actionKey = actionClass.name() + ":" + actionName` 维护紧凑结构 **`ActionScheduleState { nextDueAtMs, firstDueAtMs, backoffUntilMs, consecutiveFailures, lastSuccessAtMs }`**；
     - 摒弃“首次观测到才写 `putIfAbsent(now)`”的缺陷算法（长优化占槽 50 分钟会令 00:05 与 00:10 先后到期的维护在 00:50 同时归零！）：**`firstDueAtMs` 直接由周期动作的真实计划截止时刻 `nextDueAtMs` 计算**（`min(existingFirstDueAtMs, scheduledDueAtMs)`，跨表版本与跨重启持久保留）；
     - 评估请求上下文 `ActionEvalContext` 显式携带待评估的 `actionKey`，即便插件返回无 `descriptor` 的 `TableActionEvaluation.notNecessary(...)`（`TableActionEvaluation.java:99–104`），控制面仍能精确定位并清除该 `actionKey` 的 `firstDueAtMs` 并推进 `nextDueAtMs`；
     - 解除 `TableTransitions.java:501–510,572–579` 对 `table.group != null` 的周期调度耦合，单动作允许再次评估时刻按 **`eligibleAtMs = Math.max(nextDueAtMs, backoffUntilMs)`**（跳过未设置哨兵 `<= 0`）计算，表级下次唤醒时刻为 `min(eligibleAtMs of enabled actions)`，且将退避过滤前移至存储型插件评估之前（避免已退避动作反复触发无效慢评估，同时保持 `firstDueAtMs` 原值不变，B-04）；`ActionScheduleState.lastSuccessAtMs` 同时为无 `TableCleanupState` 字段的动作（`auto-create-tags`、`sync-hive-tables`、`sync-table-meta`）提供持久化周期水位；
     - 当最早到期动作连续失败时，仅推进其自身 `backoffUntilMs` 与 `consecutiveFailures`（不占槽），允许次早到期的超期维护动作立即接棒，杜绝单动作坏死拖垮整表其他维护。
- **Rationale**: 直接堵住了 C-06 自拒绝死锁、C-08 长优化期间多维护先后到期丢失真实等待时长、`notNecessary` 缺 descriptor 无法清理以及 `TableCleanupState` 仅存 4 个时间戳的真实源码缺口。

---

## R-03: 三通道执行契约、`TableMaintainer` 原生融入与完整 `VersionPin` 保留下界（FR-003 / FR-004 / C-15 / C-16 / R-05 / R-09）

- **Decision**:
  1. **最小化无冗余 SPI（吸收 R-09）**：
     - `ExecutionMode` 新增 `LOCAL_AMS_MAINTENANCE`；`TableActionPlan` 新增 `TableActionPlan.localMaintenance(descriptor, pinnedVersion, processId, LocalMaintenanceSpec)`；
     - 消除重复声明：资源需求、并发限额与 Pin 排除能力统一归口评估期 `ExecutionRequirement`；`LocalMaintenanceSpec` 仅作为纯净执行载荷（判别式二选一：`StandardMaintenanceOp` + `CleanupTimestampPolicy`，或 `LocalActionTask` 轻量本地同步任务）；
     - `LocalActionExecutionContext` **不暴露可随意写库的原始 `TableRuntime`**，仅提供只读 `TableIdentifier`/`TableFormat`/`TableConfiguration`、`AmoroTable<?> loadTable()`、`TableMaintainerContext`、`isCancelled()`、绑定上下文 `tableId + shardEpoch` 的 `syncExternalTableMetadata(snapshot)`（R-02），以及受围栏的单键格式状态写入能力（供 `PaimonTableCreationTime.KEY` 使用）。
  2. **保护完整 `VersionPin` 保留下界（消除 C-16 信息丢失）**：
     - 在 `TableMaintainerContext` 新增 `default List<VersionPin> getActiveVersionPins()` 与 `default List<VersionPin> getActiveVersionPins(String versionDomain)`（保留既有 `getPinnedVersionIds` 兼容），向 `IcebergTableMaintainer` / `MixedTableMaintainer` 传递包含 `processId`、`actionClass`、`versionDomain`、`pinnedVersionId`、`retentionOrderMillis`（含未知时间戳对应的保守 `0` 下界！）的完整不可变 `VersionPin` 视图，杜绝按 snapshotId 重建 Pin 丢失更早 `retentionOrderMillis` 的漏洞；
     - `PinExclusionCapability` 默认值强制保守为 **`NONE`**，仅在具体格式 + 具体本地维护器动作经过保留下界与 branch/ref 守卫验证后才声明 `FINE_GRAINED_LOCAL_MAINTAINER`（Iceberg/Mixed `expire-snapshots`、`clean-orphan-files` 等具备完整 Pin 上下文的本地标准动作；Paimon 远程 Spark、不透明动作及无法解析 Pin 的场景一律保守延期）。
  3. **修正 Pin-only 越权释放漏洞（消除 C-15）**：
     - 修正 `TableTransitions.java:293–334`：无 checkpoint 仅发现 `VersionPin` 时，**严禁自动合成可由本控制面释放的 `DRAINING` owner**；仅当存在可验证的过程记录、匹配 `ActionLane` 或合法 `CommitReceipt` 所有权证据时才允许释放对应 `processId` 的 Pin，外部/孤立 Pin 保持保护并输出告警；同步修复 `TableTransitions.java:317–323` 使无 checkpoint 的 `ActionLane` 恢复正确识别 `LOCAL_AMS_MAINTENANCE`（而非将所有非 `AMORO` 误归远程通道）。
  4. **精确区分 4 类本地执行结果与 Mixed 边界（R-05）**：
     - 原生插件在 `evaluate()` 阶段明确过滤格式不适用动作（如 Mixed 跳过 `auto-create-tags`、`clean-dangling-delete-files`，非 `MIXED_HIVE` 跳过 `sync-hive-tables`）；
     - `LocalMaintenanceExecutor` 通过统一分发器将 `TableMaintainer.autoCreateTags()`（`void`）与其余 4 个 `Map<String, String>` 方法规范化，严格区分：**不适用跳过** / **配置启用但 `TableMaintainerProvider` 或 `MixedHiveExtension` 缺失显式报错告警**（`sync-hive-tables` 显式启用时必须用强校验加载器，消除 `MixedHiveExtensionLoader.java:100` 静默跳过！）/ **空变更成功** / **异常失败退避**。

---

## R-04: 远程异步引擎完整状态机、类型化意图探针与原子尝试事务（FR-003 / FR-009 / Q1 / C-09 / C-10 / C-11 / R-03 / R-04 / R-12）

- **Decision**:
  1. **类型化恢复能力与探针结果（消除 C-10 语义模糊）**：
     - 在 `ExecuteEngine` 增加默认方法：
       - `default SubmitRecoveryCapability submitRecoveryCapability()` -> `SubmitRecoveryCapability.NONE`（枚举：`NONE`, `IDEMPOTENT_SUBMIT`, `LOOKUP`, `IDEMPOTENT_SUBMIT_AND_LOOKUP`）；
       - `default String submitTableProcess(TableProcess process, @Nullable String submitIntentKey)` -> 委托 `submitTableProcess(process)`；
       - `default SubmitProbeResult probeSubmitIntent(String submitIntentKey)` -> `SubmitProbeResult.unknown()`（值对象，`Outcome { FOUND, DEFINITELY_NOT_SUBMITTED, UNKNOWN }`，`FOUND` 必带非空 `externalId`）；
     - 严格禁止仅凭 `Optional.empty()` 重提，也禁止在 `cancelRequested == true` 时通过幂等重提进行探测；`HttpRemoteSparkStandAloneSubmit` 在发送 HTTP 前完成全部参数校验与 Spark SQL 合法性转义（R-03），确定未发往远端时抛出 `RemoteSubmitRejectedBeforeDispatchException`，其 `submitRecoveryCapability()` 如实返回 `NONE`。
  2. **闭合 `DefaultTableProcessStore` 与 `AsyncExternalActionTracker` 的 `CANCELING` 全路径（消除 C-09）**：
     - 升级 `ProcessEvent` 与 `DefaultTableProcessStore.validTransition()` / `highestPriority`（`DefaultTableProcessStore.java:321–398`）：允许 `CANCEL_REQUESTED` 从 `PENDING/SUBMITTED/RUNNING/UNKNOWN` 转入 `CANCELING`（远端已接受取消指令）或 `CANCELED`（已证明未提交）；**`CANCELING` 态允许后续接收远端真实终态（`SUCCESS` / `FAILED` / `KILLED` / `CANCELED`）且不被 `highestPriority` 拒绝**；
     - 将持久化 `cancelRequested` 意图与远程观测态分离：每个尝试只按有界退避发送一次有效取消请求，收到 `CANCELING` 后持续轮询 `getStatusInfo(externalId)` 直至远端返回明确终态；无论 `RUNNING` 还是 `CANCELING`，连续 `UNKNOWN` 超宽限期均不得在缺少远端终结证据时直接转 `FAILED` 释放槽位，而是转保守槽位保护 + 告警。
  3. **资源预留、两阶段 `PREPARED -> DISPATCHING` 与原子尝试事务（消除 C-11 & R-12）**：
     - 在进入持久化发送前先完成真实资源预留（池容量 + 动作并发许可 + 必要 timer slot），杜绝 `remainingCapacity()` TOCTOU 竞争把未发出的拒绝变成虚假 `UNKNOWN_SUBMIT_HOLD`（R-12）；
     - **初始规划发布围栏事务**：一次性创建 `table_process`（`status = PENDING`, `process_stage = 'prepared'`），固化**不可变业务参数**（已校验转义的 Spark SQL `hql`、冻结的 `older_than`、冻结的 `clean-orphans-trigger-time`）与初始 `submitIntentKey`，进入 `remoteSubmitState = PREPARED`；仅当真正开始传输 HTTP 前切为 `DISPATCHING`（传输前遭队列拒绝则安全回退释放预留，绝不误标 `UNKNOWN`）；
     - **失败重试原子围栏事务与取消守卫（消除 FAILED->PENDING 崩溃断点与取消/重试边界错误，B-05 / F10）**：在同一 `FencedTableTransaction` 内重新读取并校验 `processId`、`shardEpoch`、`retryNumber`、`stateVersion`，严格区分**创建下一次尝试** `canCreateNextAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber < maxRetryCount` 与**派发当前 `PREPARED` 尝试** `canDispatchPreparedAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber <= maxRetryCount`（确保 `maxRetryCount == 0` 首发成功且最后一次已创建重试可正常派发）；仅当 `currentExternalId` 非空时才执行并强校验 `qid` 归档至 `summary["qids"]`（确定未发送的无 `qid` 失败允许直接退避/重试不强求归档）；若 `cancelRequested == true` 时收到远端 `FAILED`，记录真实终态并严禁创建下一次尝试；允许重试时 `retry_number + 1`、轮换 `submitIntentKey`、清空 `external_process_identifier = NULL`、记录 `nextRetryAtMs` 并直接转回 `PREPARED`（同时修复 `TableTransitions.java:1944–1946` 硬编码 `0` 次重试缺陷）；
     - **成功原子围栏事务**：单次 `FencedTableTransaction` 内同时更新 `table_process = SUCCESS`、按冻结触发时间/完成时间回写 `TableCleanupState`（经 `DefaultTableRuntime.writeManagedState`）、清 `ActionLane` 与更新 `table_lifecycle`（消除 `AsyncExternalActionTracker.java:451–468` 写终态后才调 `afterComplete()` 的崩溃丢水位窗口）；
     - **历史清理终态解耦（消除 C-11 ④）**：当任何过程永久失败终结（本地单次失败、远程前置拒绝耗尽或达重试上限）时，持久化显式终结标记 `process_stage = 'failed_terminal'`；`TableProcessMapper.selectExpiredTerminalIds` 与 `deleteExpiredTerminalProcesses` 条件升级为 `status IN ('SUCCESS','CLOSED','CANCELED','KILLED') OR (status = 'FAILED' AND (process_stage = 'failed_terminal' OR retry_number >= #{maxRetryTime}))`，彻底消除调大/调小重试上限或单次本地失败导致的永久孤儿行。

---

## R-05: 执行所有权两阶段迁出排空、可验证存活证据、无死锁锁序与安全删表（FR-009 / Q2 / C-01 / C-02 / C-03 / C-04 / R-02）

- **Decision**:
  1. **主动迁移两阶段交接（消除 C-01 顺序颠倒）**：
     - 将本地排空协议前移至 **`EpochShardCoordinator.transferBucket()` 之前**（而非 `SHARD_MIGRATED` 卸载之后！）：
       1. Leader/迁移协调器发布 bucket 排空意图 -> 旧主立即停止该 bucket 内全部表的新动作准入，禁止已入队但尚未开始 I/O 的本地任务进入存储层；
       2. 旧主以**工作线程 `finally` 真实退出信号**（`CountDownLatch`/`CompletableFuture`，严禁以 `Future.cancel(true)` 返回值代替）等待正在运行的本地任务真实退出；
       3. 线程真实退出后，旧主在**原 `shard_epoch` 仍有效时**经 `FencedTableTransaction` 持久化带 `(processId, ownerIncarnationId, shardEpoch, localGracefulReleased = true)` 的排空确认；
       4. Leader 收到排空确认后才调用 `EpochShardCoordinator.transferBucket()` 推进 `shard_epoch`；若排空超时，Leader 推进迁移进入异常失权路径，**同时补齐超时候的迟到退出确认通道（B-01）**：旧主工作线程在 `drain-timeout` 之后才于 `finally` 真实退出时，向新主递交绑定 `(tableId, processId, oldEpoch, ownerIncarnationId)` 的不可变退出凭据（绝不写旧业务状态），新主验证匹配后在当前 `shard_epoch` 围栏事务中安全收敛并释放槽位，彻底消除“31s 退出但旧 JVM 持续健康心跳导致新主永久 `DRAINING`”的死锁。`SHARD_MIGRATED` 仅负责内存卸载。
  2. **可验证存活证据与存储安全边界（消除 C-02）**：
     - 摒弃非 Leader 返回空的 `ha_lease`（`DataBaseHighAvailabilityContainer.java:403–423`），在 DB HA（`bucket_assignments.node_heartbeat_ts`）与 ZK HA（`BucketAssignStoreFactory`）之上抽象统一三态节点存活探针 **`OwnerLiveness { ALIVE, EXPIRED, UNKNOWN }`**，并在 `LifecycleCheckpoint` 持久化绑定于具体过程的 `(localOwnerNodeKey, localOwnerIncarnationId, localStartedAtMs, localLeaseObservedExpiryMs, localGracefulReleased)`；
     - 新主仅在满足下列可证明安全条件之一时才直接收敛失败并释放槽位：
       - `localGracefulReleased == true`（旧主已确认线程真实退出）；
       - 同节点重启确认（同一独占节点身份启动的新 `incarnationId` 确认旧进程已终止）；
       - `OwnerLiveness == EXPIRED` **AND** `dbNow >= leaseExpiry + lifecycle.local-maintenance.takeover-safety-window` **AND** 已覆盖该动作的最大安全 I/O 边界（对无法保证在安全窗口内中断退出的超长破坏性本地操作，继续保持 `DRAINING` 占槽与告警指标 `ams_lifecycle_local_handoff_wait_tables`，严禁盲目放槽造成存储层重叠）。
  3. **三类互斥锁序消除全部死锁环（消除 C-04）**：
     - **路径 A（独立 runtime 公开写 `DefaultTableRuntimeStore.updateState`）**：`JVM tableLock` → `TableRuntimeMapper.lockTableRuntimeAtEpoch` → `setStateValueIfVersion` CAS；
     - **路径 B（控制面原子事务 `FencedTableTransaction`）**：可选 `lockTableIdentifier` → `lockRuntimeRow` + `selectShardEpoch`（冲突抛既有 **`RuntimeStateConflictException`**）→ `table_process` / `table_runtime_state`（**直接复用 `DefaultTableRuntime.writeManagedState(...)` CAS + `session.afterCommitProjection(...)`，严禁回调获取 `JVM tableLock` 的 `runtime.updateState()`**） / `task_runtime`（全部 **7** 条既有围栏语句，`OptimizingProcessMapper.java:164,184,218,256,282,303,324`）→ `afterCommit` 投影；**事务持 `table_runtime` 行锁期间严禁反向查询 `bucket_shard_epoch`（彻底消灭 Derby READ COMMITTED 下 `bucket ↔ runtime` 反向等待环！）**，改用内存本地分片世代 + 已锁定的 `table_runtime.shard_epoch` 校验；
     - **路径 C（分片迁移 `EpochShardCoordinator`）**：`bucket_shard_epoch` CAS → 按 `table_id` 升序推进 `table_runtime.shard_epoch`。
     - 同步修正 `ExternalTableMetadataSyncer`（真实路径 `org.apache.amoro.maintainer.ExternalTableMetadataSyncer`，R-02 / F06）：以受限上下文绑定的可信 `(expectedTableId, expectedShardEpoch)` 调用 `syncFenced(expectedTableId, expectedShardEpoch, snapshot)`，强校验 `snapshot.getTableIdentifier().getId() == expectedTableId`，同 `NestedSqlSession` 内先锁 `table_runtime` 再更新 `table_metadata`，默认 `syncFenced` 抛 `UnsupportedOperationException` 严禁降级无围栏 `sync()`，`ServiceLoader` 缺失或重复 provider 时显式失败。
  4. **全路径安全两阶段删表（消除 C-03 & B-03 旁路丢凭据）**：
     - 将删表闭环收归 **`S010-PR3`/`PR4`**（`PR2` 仅做底层持久能力）：在显式删表入口 **`DefaultTableManager.dropTableMetadata(...)`**（`L112–132`）以及内外目录探索删表旁路 **`DefaultTableService.disposeTable(...)`**（`L890–906,986–1001,1194–1222`）进入破坏性目录或运行态销毁事务之前，统一复用幂等 **`prepareTableDrop(tableId)`**（禁新准入 → 持久化取消意图 → **在 DB 事务外**执行本地排空或远程 `CANCELING` 轮询）；对未确认停止的远程作业（`CANCELING` / `UNKNOWN_SUBMIT_HOLD`，含外部目录已消失的表）或未退出本地任务，**保留 runtime、过程与 checkpoint 追踪凭据并拒绝/延迟本次销毁**；确认安全退后后才进入最终销毁事务并由 `ManagedProcessFinalizer.closeDroppedTable()` 做最终围栏核验（重校验 `shard_epoch`、全非终态过程、Pin 与 Receipt）。

---

## R-06: 废弃旧配置、`FormatLifecyclePluginManager` 事务化装配与状态键归属（FR-005 / FR-006 / FR-007 / C-14 / C-21 / R-06 / R-07 / R-08）

- **Decision**:
  1. **事务化分阶段 `FormatLifecyclePluginManager`（吸收 R-07）**：
     - 不盲目依赖 `AbstractPluginManager` 的无序安装/无序关闭/吞异常 `forEach`/空配置静默通过行为，改为明确 7 步管线：**`discover -> parse & validate all YAML (拒空顶层键/重复名/未知插件/未知键/非法值) -> check format ownership conflicts -> open(props) -> initializeServerRuntime(serverConf) -> availableExecuteEngines(engines) -> publish immutable registry`**；
     - 任意一步失败立即**逆序关闭**已打开插件，绝不发布半初始化实例；覆盖 `AmoroServiceContainer` 基础启动、Leader 启停、失主重选主全生命周期的对称创建与逆序关闭；禁用插件严禁触发 `open()` 或 `initializeServerRuntime()`（彻底移除 `AmoroServiceContainer.java:806–810` 无条件扫描）；
     - 废弃检测覆盖全部旧配置路径（`dist/src/main/amoro-bin/conf/plugins/process-factories.yaml` 与仓库已跟踪的 **`prev-conf/plugins/process-factories.yaml`**，C-21）：旧新并存打 WARN 仅载新配置，仅存旧文件启动快败给迁移指引。
  2. **单一状态键所有权表（消除 R-08 冲突与误删）**：
     - 公共运行态状态（`optimizing_state` / `process_id` / `cleanup_state` / `optimizing_commit_guard`）归 `DefaultTableRuntime`；
     - 格式固有状态（含 **`PaimonTableCreationTime.KEY`**）保留在既有 **`TableRuntimeSupport`（`PaimonRuntimeSupport.java:42–45`）**——禁用 `paimon` 插件时绝不会触发 `DefaultTableRuntimeStore.restoreStates()` 误删合法持久化状态，且 `PaimonFormatLifecyclePlugin.requiredStates()` 不重复声明（避免触发 `DefaultTableRuntimeFactory.java:179–183` 重复键快败！）；
     - 健康状态归 `TableHealthSupport`，四控制面键归 `PROTECTED_STATE_KEYS`，仅未来插件真正独有的持久化状态通过 `FormatLifecyclePlugin.requiredStates(TableFormat)` 声明。
  3. **提前清理损坏 SPI 与全量生产引用清单（消除 C-21 & R-06）**：
     - 在 **`S010-PR1`** 首步删除工作区 2 份失效未跟踪 Paimon SPI 文件（`TableMaintainerProvider` / `TableFormatPlugin`）与 `amoro-ams` 重复 `ExecuteEngine` 注册，保障 `S010-PR3` 首次 `ServiceLoader<TableMaintainerProvider>` 零炸裂；
     - 删除清单按“删除定义 / 修改生产调用方 / 迁移测试 / 清理配置资源 / 发行包扫描”五类完备列出（完整覆盖 `TableRuntime.java`、`OptimizingRecoveryCoordinator`、`OptimizingControlPlaneRuntime`、`AbstractTableRuntime`/`SupportProcessManagement`、`MixedHiveExtension*`、`HiveCommitSyncProcess`、`PaimonTableMetaSyncProcess`、`prev-conf/plugins/process-factories.yaml` 及 3 处 Javadoc）。

---

## R-07: 全链路 8 维隔离、冻结 P2 零改动与三通道统一取消（FR-008 / FR-011 / FR-012 / C-17 / C-18 / R-01 / R-11）

- **Decision**:
  1. **冻结 20+2 个 P2 类严格零改动（消除 C-18）**：
     - `ServerTableDescriptor.java:325–335,398–402` 已将 `PAIMON`/`ICEBERG`/`MIXED_ICEBERG`/`MIXED_HIVE` 全部路由至 `AmsOptimizingHistory.getProcesses()`，故 `S010-PR2` **仅修改 `AmsOptimizingHistory` 与 `TableProcessMapper`，零触碰 `MixedAndIcebergTableDescriptor` 与 `ServerTableDescriptor`**；
     - 在 `DashboardServer.java:316–321`（非 P2 类）将既有 `POST /tables/.../optimizing-processes/{processId}/cancel` 与新增 `POST /tables/.../processes/{processId}/cancel` 统一路由至 `ProcessController` 统一取消服务，**零触碰 `TableController`**！
  2. **统一 `OptimizingProjectionPolicy`（消除 C-17 全路径漏洞）**：
     - 每次状态转换基于**本轮转移的源动作分类 `transitionActionClass`**（在进入 `IDLE` 清空 `next.action` 之前捕获！）生成唯一 `OptimizingProjectionPolicy`：仅当 `transitionActionClass.isOptimizingLane()` 为 `true` 时，才允许写入 `table_runtime.status_code`、`TableControlEnvelope.projectedStatus`、`pendingInput`/`pendingFileCount`/`pendingBytes`、优化完成时间/快照水位（`DefaultTableRuntime.java:868–897`、`TableTransitions.java:870–885,1736–1751,2381–2392`）以及用户可见优化配额（`ManagedOptimizingProcess.java:299–308`、`OptimizingGroupCoordinator.java:286–291` `publishTaskQuota`、`DefaultTableRuntime.addTaskQuota`）；分布式通道执行非优化维护动作时内部 `QuotaLedger` 正常记账，但绝不污染对外七态或优化配额。
  3. **统一取消服务与严格归属校验（R-01）**：
     - `UnifiedProcessCancelService.cancel(long tableId, long processId)`（由 `ProcessController` 解析 `{catalog}/{db}/{table}` 取得真实 `tableId`，Thrift `OptimizingService.cancelProcess(long processId)` 按 `processId` 解析后复用同一核心）：**所有归属校验（跨表 PID 拒绝）先于幂等返回**；完整覆盖三通道活跃过程、尚未落库 `table_process` 的 `PLANNING` 过程、遗留多 PID 并发追踪过程、已终态幂等重复请求与非本地分片显式错误。
  4. **统一 Java 与三库兼容 SQL 历史动作分类口径（R-11 / B-08）**：
     - 因仓库锁定 Derby `10.14.2.0`（`pom.xml:161`）不内置 SQL `REPLACE` 标量函数（DERBY-5597），`ProcessChannelResolver` 与三库 SQL 谓词（`listOptimizingProcessMeta*`、`selectTableMaxOptimizingProcessIds` 及 PostgreSQL 部分索引）统一使用便携显式别名集：`action_class IN ('REWRITE_DATA', 'BUILD_INDEX') OR (action_class IS NULL AND UPPER(process_type) IN ('MINOR', 'MAJOR', 'FULL', 'REWRITE', 'REWRITE_DATA', 'REWRITE-DATA', 'BUILD_INDEX', 'BUILD-INDEX'))`；未知历史类型返回显式 `UNRESOLVED`（绝不静默归入 `SYNC_METADATA`）；`OptimizingRecoveryCoordinator` 恢复前安全解析 `OptimizingType`（对 `REWRITE_DATA`/`BUILD_INDEX` 等非 `OptimizingType` 名称走控制面通用优化恢复而不崩溃）。

---

## R-08: 通用恢复屏障、独立 010 升级脚本、邮箱真零 I/O 与 Lance 闭环（FR-009 / FR-010 / FR-011 / FR-012 / C-12–C-14 / C-22 / C-23 / R-10 / R-13–R-15）

- **Decision**:
  1. **通用恢复屏障与禁用插件纯追踪（消除 C-12 / C-13 / C-14）**：
     - 首次挂载或分片接管时，**无论 `table_lifecycle` 存在与否、处于 `IDLE` 还是其他阶段**，一律按 `(table_id, process_id)` 游标与显式批量上限分页拉取 `selectNonTerminalProcesses(tableIds, afterTableId, afterProcessId, limit)`（覆盖全部 5 态：`PENDING`/`SUBMITTED`/`RUNNING`/`CANCELING`/`UNKNOWN`），并与 `table_lifecycle`、`ActionLane`、`VersionPin`、`CommitReceipt`、优化 owner 合并校验（优先保障未决分布式提交恢复）；
     - 存在多条存量历史远程作业时，建立**表级新动作准入屏障**（屏障解除前禁止提交任何新业务动作），同时**并行轮询**所有已具 `externalId` 的遗留过程、按 PID 独立记录取消意图，避免单条 `UNKNOWN` 饿死其他已知作业（C-13）；遗留集合直接由 `table_process` 分页重建而非在 JSON checkpoint 中无限堆积列表（R-14）；
     - 对已禁用插件/动作遗留的外部作业，直接凭持久化的 `execution_engine`（从 `ExecuteEngineManager` 查找）、`processId`、`externalId`、不可变 `process_parameters`（010 权威冻结业务参数与完成水位指令，009 遗留记录只读兼容回退 `summary`）与 `summary` 构造**只读追踪/取消代理对象**，零实例化或 `open()` 已禁用插件（C-14 / F17）。
  2. **独立 010 数据库升级脚本与实测索引选型（消除 C-22 & R-13）**：
     - 严禁向 `upgrade-control-plane-1.0.x.sql` 追加 010 DDL（避免已升级 009 的库重放失败）；新增独立 **`upgrade-unified-lifecycle-010.sql`**（`derby/`、`mysql/`、`postgres/`），并同步更新三库 `init.sql`；
     - 明确承认 `(table_id, action_class, process_id)` 在 `IN (...) OR IS NULL` 条件下的多分支合并排序限制（R-13）：在 `S010-PR2` / `S010-PR7` 对 `(table_id, process_id)`、`(table_id, action_class, process_id)` 及 PostgreSQL 优化部分索引实测三库 `EXPLAIN` 与首页/深分页/COUNT 性能后再锁定最优索引组合。
  3. **消除邮箱既有同步 DB/存储 I/O 并收紧三层资源预算（消除 C-23 & R-14）**：
     - 将 `TableLifecycleController.java:235–237` 的所有权 DB 校验、`ActiveBlockerCache` 过期刷新、`TableLifecycleController.java:285–304`/`TableTransitions.java:251–272` 的初次恢复与恢复重试，以及 `TableTransitions.java:238–248,1087–1098,1566–1578` 中 `EXECUTING`/`DRAINING` 的 DB 读取全部移至有界异步持久/执行池，邮箱线程仅做唤醒合并、内存状态判定、结果消费与任务派发；
     - 将涉及底层元数据/存储 I/O 的维护评估（如 Paimon snapshot 计数与 `lastCommitTime` 读取）路由至独立有界维护评估容量，杜绝维护评估挤占 `evalPlanExecutor()` 优化规划资源；
     - 同步建立三类独立预算指标（Envelope 常驻 `≤ 384 B/表` + 完整控制面常驻成本、4 种场景下 checkpoint JSON 字节上限、单次仲裁/恢复瞬时分配量），并在 `PR7` 基准中直接统计邮箱线程上的 JDBC/HTTP/存储调用数（硬断言 `== 0`）及调和 P99 / `pollTask` P99 `< 10 ms`。
  4. **Lance 真实控制面测试闭环（R-10）**：
     - `S010-PR4` 升级 `LanceFormatLifecyclePlugin` 解析 `optimizing.enabled`、`prune-versions.enabled`（默认 `false`）、`reclaim-storage.enabled`（默认 `false`），并将两项维护动作切至 `LOCAL_AMS_MAINTENANCE` 接口预留（零生产级存储/维护实现）；
     - `S010-PR6` 在 `amoro-ams/pom.xml` 添加 `amoro-format-lance` 的 `<scope>test</scope>` 依赖，配合独立测试 `lifecycle-plugins.yaml` + 测试级 `TableRuntimeSupport` + 测试桩 `TableMaintainerProvider` 跑通真实配置装配、五条件指标、分布式重写/GPU 索引及本地维护预留通道（生产依赖图 `amoro-ams -> amoro-common <- amoro-format-lance` 零循环）。
