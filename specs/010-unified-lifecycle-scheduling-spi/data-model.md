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

# Phase 1 Data Model: 统一生命周期控制面实体、三通道状态机与持久化演进模型

**Feature**: `010-unified-lifecycle-scheduling-spi`
**Date**: 2026-12-13 (Post-Codex `/code-review-and-quality` Revision)
**Scope Guard**: 严守浅层收口守恒——保留 `TableControlEnvelope` 双版本快照结构、`DefaultTableRuntime` 主体结构与对外七态 `OptimizingStatus` 集合本身，不修改任何冻结的 20+2 个 P2 外圈类。

---

## 1. 实体与三通道控制面关系全景

```mermaid
erDiagram
    FORMAT_LIFECYCLE_PLUGIN_MANAGER ||--|{ FORMAT_LIFECYCLE_PLUGIN : "staged open/init/engines/reverse-close"
    FORMAT_LIFECYCLE_PLUGIN_MANAGER ||--o{ EXECUTE_ENGINE : "injects via standalone ExecuteEngineManager"
    TABLE_CONTROL_ENVELOPE ||--|| LIFECYCLE_CHECKPOINT : "persists table_lifecycle (bounded JSON)"
    TABLE_CONTROL_ENVELOPE ||--o| ACTION_LANE_ENTRY : "single-owner hard slot (0..1 active)"
    TABLE_CONTROL_ENVELOPE ||--o{ VERSION_PIN : "owner-verified active pins (version_pins)"
    TABLE_CONTROL_ENVELOPE ||--o| COMMIT_RECEIPT : "fences distributed commit (commit_receipt)"
    TABLE_CONTROL_ENVELOPE ||--o{ TABLE_PROCESS : "unified history + parallel legacy barrier"
    TABLE_PROCESS ||--o{ TASK_RUNTIME : "OPTIMIZER_TASKS only"
    TABLE_PROCESS ||--o| LOCAL_MAINTENANCE_EXECUTION : "LOCAL_AMS_MAINTENANCE (TableMaintainer / LocalActionTask)"
    TABLE_PROCESS ||--o| EXTERNAL_ASYNC_TRACKING : "EXTERNAL_ASYNC_ENGINE (PREPARED->DISPATCHING->TRACKING/CANCELING)"
    LOCAL_MAINTENANCE_EXECUTOR }o--|| TABLE_MAINTAINER_PROVIDER : "ServiceLoader by TableFormat"
    LOCAL_MAINTENANCE_EXECUTOR }o--|| VERSION_PIN_STORE : "full immutable VersionPin context"
```

---

## 2. 核心实体与字段演进规范

### 2.1 `TableControlEnvelope`（严格复用既有字段，维持 `≤ 384 B/表` 基线）

严格对齐真实源码 `TableControlEnvelope.java:62–100,350–357`，不新增与 `activeActionMask` 重复的字段：

| 字段 | 真实类型 / 变更 | 语义与不变式 |
| :--- | :--- | :--- |
| `groupName` | `@Nullable String`（既有已支持空值，`L350–357`） | 未绑定优化资源组时为 `null`；全部调用方（`OptimizingControlPlaneRuntime`、`TableTransitions`）解除非空假设，允许本地/远程维护照常运行（FR-001） |
| `activeActionMask` | `int`（**复用既有字段**，不再新增冗余 `activeActionClass`） | 位掩码标识当前活跃动作分类；配合 `OptimizingProjectionPolicy` 判断是否允许投影 |
| `activeExecutionMode` | `byte`（**010 唯一新增标量**，`-1` 表示无活跃执行） | `OPTIMIZER_TASKS(0)` / `LOCAL_AMS_MAINTENANCE(1)` / `EXTERNAL_ASYNC_ENGINE(2)`，用于快速诊断与取消路由 |
| `projectedStatus` | `OptimizingStatus` 枚举引用（既有 `L62`，修正原文档类型笔误） | **硬不变式（C-17 / FR-008）**：仅在 `OptimizingProjectionPolicy.allowStatusProjection()` 为 `true`（即转移源动作属于优化类）时经 `OptimizingStatusProjector` 更新；任何维护动作（含分布式通道维护）期间严禁覆写 |
| `pendingFileCount` / `pendingBytes` / `lastOptimizingTimeMs` | 既有字段（**守卫收窄**） | 仅在 `OptimizingProjectionPolicy.allowPendingAndMetricsUpdate()` 为 `true` 时读写 |

### 2.2 `LifecycleCheckpoint`（持久化于 `table_runtime_state["table_lifecycle"]`，精确 10 项增量字段）

在既有 JSON 载荷基础上新增下列向后兼容可选字段（缺省零值安全回退，兼容 009 记录）：

| # | JSON 字段 | 类型 | 默认值 | 语义与边界约束 |
| :-: | :--- | :--- | :---: | :--- |
| 1 | `actionSchedules` | `Map<String, ActionScheduleState>` | `{}` | 键为稳定 `actionKey = actionClass.name() + ":" + actionName`；值包含 `{nextDueAtMs, firstDueAtMs, backoffUntilMs, consecutiveFailures, lastSuccessAtMs}`（**C-08 / R-14**：按真实计划截止时间计算 `firstDueAtMs`，单表受插件已启用周期动作数上限约束） |
| 2 | `submitIntentKey` | `@Nullable String` | `null` | 远程通道预提交确定的意图键 `amoro-<tableId>-<processId>-r<retryNumber>`（Q1） |
| 3 | `remoteSubmitState` | `@Nullable String` | `null` | `NONE / PREPARED / DISPATCHING / TRACKING / CANCELING / UNKNOWN_SUBMIT_HOLD`（**R-12**：显式区分未发送的 `PREPARED` 与已发送的 `DISPATCHING`） |
| 4 | `nextRetryAtMs` | `long` | `0` | 远程尝试原子失败重试的下次可发送时间戳（**C-11**） |
| 5 | `localOwnerNodeKey` | `@Nullable String` | `null` | 启动本地维护的 AMS 节点身份（与 `bucket_shard_epoch.owner_node_key` 对齐） |
| 6 | `localOwnerIncarnationId` | `@Nullable String` | `null` | 启动本地维护的 AMS JVM 实例 UUID（用于区分同节点重启与活旧主，Q2） |
| 7 | `localStartedAtMs` | `long` | `0` | 本地维护真实开始执行时间（**C-02 / R-14**，结合安全窗口与最大 I/O 边界校验） |
| 8 | `localLeaseObservedExpiryMs` | `long` | `0` | 启动/续约时观测到的旧主 HA 租约截止时间证据（DB HA / ZK HA 统一抽象） |
| 9 | `localGracefulReleased` | `boolean` | `false` | 旧主在两阶段迁移排空或优雅停机确认工作线程**真实退出**后于原 epoch 写入 `true`（**C-01**） |
| 10 | `legacyRecoveryBarrierActive` | `boolean` | `false` | 存在未终结历史并发外部过程时为 `true`（**C-12 / C-13 / R-14**：仅存布尔屏障标记，具体遗留 PID 列表每次从 `table_process` 按 `(table_id, process_id)` 游标分页重建，彻底消除 checkpoint JSON 平方级重写与无界增长！） |

> **复用既有受约束字段（F23）**：单活跃 owner 路径下，`LifecycleCheckpoint.cancelRequested`（`boolean`，默认 `false`，继承自 `009`）用于持久化单表当前活跃动作的取消意图（与对应过程行围栏同步）；在 `legacyRecoveryBarrierActive == true` 的多遗留并发 PID 屏障下，各遗留过程通过各自 `table_process` 行的持久化取消状态（`status = CANCELING` + `table_process.state_version` CAS）独立记录取消意图，确保仅取消 PID A 时 PID B 在 AMS 重启后仍继续正常运行。

> **三类资源预算门禁（R-14）**：
> 1. **常驻堆内存**：`TableControlEnvelope` 维持 `≤ 384 B/表`（仅新增 1 字节 `activeExecutionMode`），并在 `PR7` 独立度量含 `TableLifecycleController` + `LifecycleCheckpoint` 的完整常驻堆开销；
> 2. **持久化 JSON 体积上限**：`IDLE` `≤ 512 B`、普通活跃 `≤ 1.5 KB`、6 项维护全到期 `≤ 2 KB`、历史屏障激活 `≤ 2 KB`（绝不在 JSON 内嵌无界 PID 列表）；
> 3. **瞬时分配预算**：单次空转/仲裁/序列化分配量纳入 `PR7` 基准观测。

### 2.3 `ActionLaneEntry`（严格对齐既有 7 字段持久化结构，`ActionLaneEntry.java:40–58`）

保留既有 7 字段不可变结构：`(processId, actionClass, actionName, urgency, executionEngine, scopeKey, createdAt)`，并在 `ActionLaneStore` 持久层边界补齐硬不变式：
- **单表唯一所有权硬约束（C-06 / FR-002）**：`ActionLaneStore.registerLane(tableId, entry, expectedShardEpoch)`（含单参重载）若发现已存在不同 `processId` 的活跃条目，直接抛 `RuntimeStateConflictException` 拒绝（同 `processId` 允许幂等更新，绝不依赖内存仲裁单点防守）；
- **规划 ID 替换原子迁移**：规划发布由临时 PID 切换为最终 PID 时，在同一 `FencedTableTransaction` 内原子迁移 `ActionLaneEntry`、`VersionPin`、`LifecycleCheckpoint` 与 `table_process`；
- **执行通道标记**：`executionEngine` 在 `OPTIMIZER_TASKS` 下为 `"AMORO"`，在 `LOCAL_AMS_MAINTENANCE` 下为 `"LOCAL_AMS"`，在 `EXTERNAL_ASYNC_ENGINE` 下为具体外部引擎名（如 `"sl-spark-http"`），确保无 checkpoint 恢复时（`TableTransitions.java:317–323`）可 100% 精确识别三通道（C-15）。

### 2.4 `table_process` 过程记录受约束持久化字段规范（F10 / F13 / F16 / F17 / F26）

| 字段 | 类型 / 约束 | 语义与不变式 |
| :--- | :--- | :--- |
| `table_process.external_process_identifier` | `@Nullable VARCHAR`（Derby `DEFAULT NULL`） | 经 `ExternalProcessIds.normalize(...)` 归一化（空串/空白转为 `null`）；重试清空时写 `NULL` 而非空串 `""` |
| `table_process.status` | `PENDING / SUBMITTED / RUNNING / CANCELING / UNKNOWN / SUCCESS / FAILED / KILLED / CLOSED / CANCELED` | 非终态恢复扫描覆盖全部 5 态：`PENDING` / `SUBMITTED` / `RUNNING` / `CANCELING` / `UNKNOWN` |
| `table_process.process_stage` | `VARCHAR NOT NULL`（严格保持三库既有 `NOT NULL` 约束，取值含 `prepared`、`running`、`canceling`、`finished`、`failed_terminal` 等，禁止写 `NULL`） | `failed_terminal` 表示永久失败终结（即使 `retry_number < maxRetryCount` 亦视为终态，内存 `isTerminal()`、启动恢复与 GC 口径 100% 一致） |
| `table_process.retry_number` | `INT >= 0`（初始 `0`） | 区分创建下一次尝试 `canCreateNextAttempt (retryNumber < maxRetryCount)` 与派发当前 `PREPARED` 尝试 `canDispatchPreparedAttempt (retryNumber <= maxRetryCount)`，保障 `maxRetryCount == 0` 首发成功与最后一次重试可派发 |
| `table_process.state_version` | `BIGINT >= 0`（单调 CAS 版本） | 每次过程状态迁移、重试轮换、取消意图写入与终态结算均在围栏事务内校验 `state_version` 防止并发覆盖 |
| `table_process.process_parameters` | 不可变 JSON `Map<String, String>` | **010 唯一权威冻结载荷**：首次 `PREPARED` 围栏事务固化业务参数（如已转义 `hql`、`older_than`、`clean-orphans-trigger-time`）及完成水位回写指令（`cleanupTimestampField`、`cleanupTimestampOverrideMillis`），跨重试、跨重启及禁用插件纯追踪代理均直接从此字段读取，严禁按当前配置重算；仅对 `009` 存量历史记录按只读兼容规则回退读取 `summary["clean-orphans-trigger-time"]`（F17） |
| `table_process.summary` | JSON `Map<String, String>` | 仅当当前尝试 `external_process_identifier` 非空时追加归档至 `summary["qids"]`；保留过程执行摘要 |
| `table_process.action_class` / `table_process.process_type` / `table_process.execution_engine` | 便携分类与通道标识 | Java `ProcessChannelResolver` 与三库 SQL 严格同口径；未知历史类型在解析器输出对象表达为 `UNRESOLVED`（不扩张业务枚举 `TableActionClass`） |

---

## 3. 单表严格串行统一状态机与 `OptimizingProjectionPolicy`

### 3.1 统一阶段流转与零污染投影矩阵（C-17 修正版）

> **核心原则**：任何转换的投影行为完全由 **源动作分类 `transitionActionClass.isOptimizingLane()`** 决定（与执行通道无关——即使非优化维护动作运行在 `OPTIMIZER_TASKS` 上，亦严禁污染优化七态与配额！）。

| 阶段 (`ControlPhase`) | 通道 | 是否占槽 (`ActionLane`) | `transitionActionClass.isOptimizingLane() == true` 投影 | `transitionActionClass.isOptimizingLane() == false` 投影（全维护类） | 取消语义 (`cancelRequested = true`) |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `IDLE`（空/等资源/退避） | 无 | **否（让位）** | 按优化 `pendingUrgency` 投影 `IDLE (700)` / `PENDING (600)` | **严禁变更**对外优化状态与 Pending | 若存在未持久化规划需求则撤回 |
| `EVALUATING` | 无 | **否** | 保持原投影 | **严禁变更** | 取消当前评估 |
| `PLANNING` | 三通道规划 | **是（唯一占槽）** | `PLANNING (500)` | **严禁变更** | 释放本过程 Lane/Pin，直切 `IDLE` |
| `EXECUTING` | `OPTIMIZER_TASKS` | **是** | `MINOR / MAJOR / FULL_OPTIMIZING` | **严禁变更**（内部 `QuotaLedger` 记账，不写优化配额报表） | 围栏取消未完成子任务，按 `allowPartialCommit` 转提交或排空 |
| `EXECUTING` | `LOCAL_AMS_MAINTENANCE` | **是** | N/A | **严禁变更** | 中断本地线程并等待 `finally` 真实退出，收敛后放槽 |
| `EXECUTING` | `EXTERNAL_ASYNC_ENGINE` | **是** | N/A | **严禁变更** | 若 `PREPARED`（未发）直转 `CANCELED`；若 `DISPATCHING` 转 `UNKNOWN_SUBMIT_HOLD`；若 `TRACKING` 调 `tryCancelTableProcess` → `CANCELING` 持续轮询至远端终态 |
| `COMMITTING` / `RECONCILING_COMMIT` | `OPTIMIZER_TASKS` | **是** | `COMMITTING (400)` | **严禁变更** | 沿用 `FencedCommitCoordinator` 探针与栅栏收敛 |
| `DRAINING` | 排空 / 安全窗口等待 | **是** | 沿用既有优化排空投影 | **严禁变更** | 严格按 §4.1 安全释放公式 `verifiedWorkerExit ∨ verifiedProcessDeath ∨ (ownerLiveness == EXPIRED ∧ safetyWindowElapsed ∧ boundedStorageIOProven)` 满足后方落终态并放槽（未满足安全停止证据前持续持槽告警，F08） |

### 3.2 单表公平仲裁与两阶段资源预留流（C-05 / C-06 / C-07 / C-08 / R-12 闭合版）

```text
Step 0 [遗留屏障与在途检查]:
  - 若 legacyRecoveryBarrierActive == true -> 禁止新动作准入，维持并行遗留外部过程追踪
  - 若 !activeLanes.isEmpty() -> admitNewAction 直接返回 ACTIVE_CONFLICT（推进当前 owner）

Step 1 [退避预过滤 + 全启用动作评估（带稳定 actionKey 与 ExecutionRequirement）]:
  - 先对所有周期动作计算 eligibleAtMs = Math.max(nextDueAtMs, backoffUntilMs)（跳过 <= 0 哨兵），
    若 now < backoffUntilMs 则跳过本次慢评估（B-04：保护存储型评估不被已退避动作反复触发，保留原 firstDueAtMs 不变）
  - 存储型维护评估在独立维护评估容量运行，绝不挤占 evalPlanExecutor()（C-23）
  - 若评估返回 notNecessary: 凭请求携带的 actionKey 清除 firstDueAtMs 并更新 nextDueAtMs（C-08）
  - 若评估返回 necessary（带不可变 ExecutionRequirement）:
      若周期动作的 scheduledDueAtMs <= now:
        actionSchedule.firstDueAtMs = (existing > 0) ? min(existing, scheduledDueAtMs) : scheduledDueAtMs
  - 表级下次唤醒时刻: tableWakeupAtMs = min(eligibleAtMs across all enabled actions)

Step 2 [非阻塞资格与资源过滤（不满足者跳过，不写 ActionLane，不占槽）]:
  a. VersionPin 保护检查（仅 EXPIRE_VERSIONS / RECLAIM_STORAGE）:
       若 activePins 非空 && requirement.pinCapability != FINE_GRAINED_LOCAL_MAINTAINER -> 保守延期跳过
  b. 通道资源前提检查:
       - OPTIMIZER_TASKS:
           若 group == null || onlineCores == 0 || !hasCapability || hasOptimizeBlocker:
             记录优化需求（pendingUrgency > 0）并跳过，让位维护
           若无 planning grant:
             向 OptimizingGroupCoordinator 登记可撤回表级需求（不占槽、不写 PID checkpoint）并跳过；
             grant 就绪时唤醒邮箱重新进入 Step 1/2 统一仲裁（C-07）
       - LOCAL_AMS_MAINTENANCE:
           检查本地维护池容量预留与动作并发许可（R-12）
       - EXTERNAL_ASYNC_ENGINE:
           检查 ExecuteEngineManager 中目标 engineName 可用且异步提交/轮询槽可预留

Step 3 [防饥饿公平择一（ActionArbiter.admitNewAction）]:
  - starved = (!actionClass.isOptimizingLane() && firstDueAtMs > 0 && now - firstDueAtMs >= starvationThreshold)
  - 排序: starved (true 优先) -> [若同 starved: firstDueAtMs 升序] -> urgency.weight() 降序
          -> priorityOrder 升序 -> createdAtMillis 升序 -> actionKey 字典序
  - 若维护胜出且此前存在未消费优化 grant -> 立即撤回归还 grant（C-07）

Step 4 [规划与发布（ActionArbiter.publishOwnedPlan）]:
  - 写入单条 ActionLane(planningPid) 进入 PLANNING
  - plan() 校验返回模式与已准入 ExecutionRequirement 一致；若漂移则返回 REPLAN_REQUIRED 释放 Lane 重仲裁（C-05）
  - 发布围栏事务内调用 publishOwnedPlan 验证唯一 Lane 归属本 planningPid（C-06），原子迁移 PID/Lane/Pin 并固化业务参数
```

---

## 4. 三通道故障恢复、两阶段迁移与边界状态矩阵

### 4.1 `LOCAL_AMS_MAINTENANCE` 两阶段迁移与接管决策矩阵（C-01 / C-02 修订版）

| 场景 / 判定条件 | 必要证据 | 控制面动作 | 存储并发重叠风险 |
| :--- | :--- | :--- | :---: |
| **主动迁移 / 优雅停机（含超时后迟到退出凭据，B-01）** | 迁移前停止准入并等工作线程 `finally` 真实退出于原 epoch 写 `localGracefulReleased = true`；若超过 `drain-timeout` 已切 epoch 后线程才退出，旧主递交 `(tableId, processId, oldEpoch, ownerIncarnationId)` 不可变退出凭据给新主验真 | 正常路径原 epoch 收敛后由 Leader 推进 `transferBucket()`；超时迟到凭据由新主在当前 epoch 围栏事务内收敛并释放槽位 | `0` |
| **同节点进程重启** | 独占节点身份重启产生新 `incarnationId` 且原进程已确认终止（`verifiedProcessDeath`） | 围栏标 `FAILED`（`process_stage = 'failed_terminal'`），释放槽位 | `0` |
| **异节点确认租约过期 + 安全窗口 + 有界 I/O（B-02）** | `ownerLiveness == EXPIRED` **AND** `safetyWindowElapsed` **AND** `boundedStorageIOProven` 三条件同时成立 | 围栏标 `FAILED`（`process_stage = 'failed_terminal'`），释放槽位 | `0` |
| **异常失权 / 其余全部未证明状态** | 既非 `verifiedWorkerExit` / `verifiedProcessDeath`，又未同时满足 `EXPIRED ∧ safetyWindow ∧ boundedStorageIOProven` | 保持 `DRAINING` 占槽不放，递增 `ams_lifecycle_local_handoff_wait_tables` 告警，邮箱定时重检；旧主一切迟到写库被 `FencedTableTransaction`（`lockRuntimeRow + selectShardEpoch`）100% 拒绝 | `0` |

> **统一安全释放公式（B-02）**：`canReleaseLocalSlot ⇔ verifiedWorkerExit ∨ verifiedProcessDeath ∨ (ownerLiveness == EXPIRED ∧ safetyWindowElapsed ∧ boundedStorageIOProven)`。

### 4.2 `EXTERNAL_ASYNC_ENGINE` 完整尝试与 `CANCELING` 状态矩阵（C-09 / C-10 / C-11 / R-12 修订版）

| `remoteSubmitState` / DB `status` | 规范化 `externalId` | 引擎能力 / 探针 / 远端事件 | 控制面动作 | 槽位策略 |
| :--- | :---: | :--- | :--- | :---: |
| `PREPARED` / `PENDING`（**尚未发送**） | `null` | 池预留拒绝 / 收到取消 / 前置校验失败 | 未发往远端：取消直转 `CANCELED`；预留拒绝释放并退避；参数错误转 `FAILED(failed_terminal)` | 终结或退避释放 |
| `PREPARED` / `PENDING`（**派发准入**） | `null` | `canDispatchPreparedAttempt == true`（`!cancelRequested && actionEnabled && !tableDropping && retryNumber <= maxRetryCount`） | 围栏校验通过（保障 `maxRetryCount == 0` 首次提交及最后一次已创建重试均可派发），推进至 `DISPATCHING` 发起远端提交（F10） | **继续持槽** |
| `DISPATCHING` / `PENDING`（**发送窗口**） | `null` | `RemoteSubmitRejectedBeforeDispatchException` | 确定未发送：在围栏事务内校验 `canCreateNextAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber < maxRetryCount`（无需归档 `qid`）；若 `cancelRequested` 则直转 `CANCELED`；允许重试则 `retryNumber+1` 转 `PREPARED`；否则标 `FAILED(failed_terminal)` | 终结/耗尽后释放 |
| `DISPATCHING` / `PENDING` | `null` | 网络超时/崩溃 + `probeSubmitIntent` 返回 `FOUND(extId)` | 围栏写 `externalId`、`SUBMITTED`；若 `cancelRequested` 则持久化标识并继续取消追踪，否则转 `TRACKING` | 继续持槽 |
| `DISPATCHING` / `PENDING` | `null` | 网络超时/崩溃 + `DEFINITELY_NOT_SUBMITTED` | 确认未提交：校验 `canCreateNextAttempt`；若 `cancelRequested` 直转 `CANCELED`；否则原子重试或标 `FAILED(failed_terminal)` | 终结后释放 |
| `DISPATCHING` / `PENDING` | `null` | `IDEMPOTENT_SUBMIT` 且 `canDispatchPreparedAttempt`（严禁 `cancelRequested` 时重提！） | 使用**原尝试 `submitIntentKey`** 安全幂等重提 | 继续持槽 |
| `DISPATCHING` / `PENDING` | `null` | `NONE`（如 `HttpRemoteSparkStandAloneSubmit`）或探针返回 `UNKNOWN` | 进入 **`UNKNOWN_SUBMIT_HOLD`**，递增 `ams_lifecycle_remote_unknown_processes` 告警，严禁盲目重提 | **保守持槽** |
| `TRACKING` / `SUBMITTED` / `RUNNING` | 非空 | 远端 `SUCCESS` | 单一围栏事务原子写 `SUCCESS` + 冻结水位回写 `TableCleanupState` + 释 Lane | 释放槽位 |
| `TRACKING` / `SUBMITTED` / `RUNNING` | 非空 | 远端 `FAILED` | 单一围栏事务内重读校验 `canCreateNextAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber < maxRetryCount`：**若 `cancelRequested` 登记真实终态并严禁新建尝试**；否则仅当 `externalId` 非空时归档 `qid` 至 `summary["qids"]`、`retryNumber+1`、轮换 `submitIntentKey`、清 `externalId = NULL` 转 `PREPARED`（不满足重试条件则标 `FAILED(failed_terminal)` 释槽，B-05 / F10） | 终结/耗尽后释放 |
| `TRACKING` / `SUBMITTED` / `RUNNING` | 非空 | 收到取消 -> `tryCancelTableProcess` 返回 `CANCELING` | 围栏置 `status = CANCELING`、`remoteSubmitState = CANCELING`，**持续轮询 `getStatusInfo`** 直至远端返回 `KILLED`/`CANCELED`/`SUCCESS`/`FAILED` | **终态后释放** |
| `TRACKING` / `CANCELING` | 非空 | 连续 `UNKNOWN` 超宽限期 | 转保守持槽保护 + 告警（缺远端终态证据绝不强行 `FAILED` 放槽） | **保守持槽** |

---

## 5. 通用恢复屏障、历史动作分类与独立 010 三库 DDL（C-12 / C-13 / C-22 / R-11 / R-13）

### 5.1 统一恢复合并规则与 `ProcessChannelResolver` 规范口径

每次启动挂载或分片接管，**无条件**按 `(table_id, process_id)` 游标与显式批量上限分页拉取 `selectNonTerminalProcesses(tableIds, afterTableId, afterProcessId, limit)`（覆盖全部 5 个非终态：`PENDING`/`SUBMITTED`/`RUNNING`/`CANCELING`/`UNKNOWN`），并与 `table_lifecycle`、`ActionLane`、`VersionPin`、`CommitReceipt` 合并（`ProcessChannelResolver` 接收独立的不可变 `ProcessRecoveryEvidence` 输入，先判定匹配当前 PID/当前尝试的新版发送阶段证据 `PREPARED`/`DISPATCHING`，再回退至无证据旧版保守保护规则）：
1. **外部标识归一化**：`ExternalProcessIds.normalize(raw)` 统一把 `null`/空串/空白转为 `null`。
2. **统一动作分类（Java 与三库 SQL 同口径，兼容 Derby 10.14 无 `REPLACE()`，B-08）**：
   - `REWRITE_DATA`：`action_class = 'REWRITE_DATA'` 或 `action_class IS NULL && UPPER(process_type) IN ('MINOR','MAJOR','FULL','REWRITE','REWRITE_DATA','REWRITE-DATA')`
   - `BUILD_INDEX`：`action_class = 'BUILD_INDEX'` 或 `action_class IS NULL && UPPER(process_type) IN ('BUILD_INDEX','BUILD-INDEX')`
   - `EXPIRE_VERSIONS`：`action_class = 'EXPIRE_VERSIONS'` 或 `action_class IS NULL && UPPER(process_type) IN ('EXPIRE_SNAPSHOTS','EXPIRE-SNAPSHOTS','EXPIRE_DATA','EXPIRE-DATA','AUTO_CREATE_TAGS','AUTO-CREATE-TAGS','PRUNE_VERSIONS','PRUNE-VERSIONS')`
   - `RECLAIM_STORAGE`：`action_class = 'RECLAIM_STORAGE'` 或 `action_class IS NULL && UPPER(process_type) IN ('CLEAN_ORPHAN_FILES','CLEAN-ORPHAN-FILES','CLEAN_ORPHANS','CLEAN-ORPHANS','CLEAN_DANGLING_DELETE_FILES','CLEAN-DANGLING-DELETE-FILES','RECLAIM_STORAGE','RECLAIM-STORAGE')`
   - `SYNC_METADATA`：`action_class = 'SYNC_METADATA'` 或 `action_class IS NULL && UPPER(process_type) IN ('SYNC_HIVE_METADATA','SYNC-HIVE-METADATA','SYNC_HIVE_TABLES','SYNC-HIVE-TABLES','SYNC_TABLE_META','SYNC-TABLE-META')`
   - 其余无法识别类型 -> 在解析器返回结果对象上标记显式 **`UNRESOLVED`**（不扩张业务枚举 `TableActionClass`，保守持槽并告警，严禁静默映射 `SYNC_METADATA`！）。
3. **旧版与新版执行通道独立判定表（`ProcessChannelResolver`，B-06 / F10 / F13）**：

   | 持久化证据 (`execution_engine` / `externalId` / 匹配当前 PID 的发送阶段证据) | 解析通道与恢复策略 |
   | :--- | :--- |
   | `execution_engine = 'AMORO'` | `OPTIMIZER_TASKS`：交分布式优化或对应分布式动作恢复 |
   | `execution_engine IN ('local', 'LOCAL_AMS')` | `LOCAL_AMS_MAINTENANCE`：旧版 `LocalExecutionEngine`（`"local"`）UUID 仅关联旧 JVM 内存，按 §4.1 可验证退出/重启/安全窗口证据收敛终结，绝不送入远程追踪或 `OptimizingType.valueOf` |
   | 已知外部引擎（如 `'sl-spark-http'`）且规范化 `externalId != null` | `EXTERNAL_ASYNC_ENGINE`：直接接管异步轮询追踪（或继续 `CANCELING` 追踪） |
   | 已知外部引擎、缺失 `externalId` 且存在匹配当前 PID/尝试的新版 `remoteSubmitState = PREPARED` 证据 | `EXTERNAL_ASYNC_ENGINE` -> 按 `canDispatchPreparedAttempt` 决定取消终结或进入提交 |
   | 已知外部引擎、缺失 `externalId` 且存在匹配当前 PID/尝试的新版 `remoteSubmitState = DISPATCHING` 证据 | `EXTERNAL_ASYNC_ENGINE` -> 按 §4.2 `DISPATCHING` 矩阵执行 `probeSubmitIntent` / 幂等恢复（禁止在 `cancelRequested` 时重提），无法证明则进 `UNKNOWN_SUBMIT_HOLD` |
   | 已知外部引擎、缺失 `externalId` 且**无匹配当前 PID 的新版发送阶段证据**（含历史无 `submitIntentKey` 记录） | `EXTERNAL_ASYNC_ENGINE` -> **`UNKNOWN_SUBMIT_HOLD`** 保守持槽并告警，严禁仅凭旧版空串 `""` 误判为未发送或进入新建提交路径 |
   | `execution_engine` 为空/缺失 | 仅在历史动作与表格式能唯一确定通道时推导，否则返回显式 **`UNRESOLVED`** 保守保护并告警 |

4. **并行遗留恢复屏障（C-13）**：若表上同时存在多条历史非终态外部过程（即使 `table_lifecycle` 为 `IDLE` 或缺失），置 `legacyRecoveryBarrierActive = true` 阻塞全部新动作提交，同时按 PID 并行轮询所有具备有效 `externalId` 的过程（支持独立每 PID 取消），直至全部历史过程终结后自动解除屏障；未决分布式 `CommitReceipt` 保持最高恢复优先级。

### 5.2 独立 010 增量 DDL 升级脚本（消除 C-22 重放冲突）

严禁修改既有 `upgrade-control-plane-1.0.x.sql`（保留给 009 升级使用）；新增独立脚本 **`upgrade-unified-lifecycle-010.sql`**（同步更新 `ams-{derby,mysql,postgres}-init.sql`）：

| 数据库起点 | 升级路径 |
| :--- | :--- |
| 全新部署 | 直接执行最新 `ams-{derby,mysql,postgres}-init.sql` |
| 009 之前存量库 | 先执行 `upgrade-control-plane-1.0.x.sql`，再执行 `upgrade-unified-lifecycle-010.sql` |
| 已完成 009 升级库 | **仅执行 `upgrade-unified-lifecycle-010.sql`**（零重复列/索引冲突） |

`upgrade-unified-lifecycle-010.sql` 精确内容：
1. **Derby**：
   ```sql
   ALTER TABLE table_process ALTER COLUMN external_process_identifier NULL;
   CREATE INDEX idx_table_process_id_desc ON table_process (table_id, process_id);
   CREATE INDEX idx_table_action_class_process ON table_process (table_id, action_class, process_id);
   ```
2. **MySQL 5.7+**：
   ```sql
   -- Compatible with MySQL 5.7 (no IF NOT EXISTS). Evaluate EXPLAIN for both indexes in PR2/PR7.
   CREATE INDEX idx_table_process_id ON table_process (table_id, process_id);
   CREATE INDEX idx_table_action_class_process ON table_process (table_id, action_class, process_id);
   ```
3. **PostgreSQL**（**必须在事务块之外执行**）：
   ```sql
   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_table_process_id_desc
       ON table_process (table_id, process_id DESC);
   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_table_optimizing_history
       ON table_process (table_id, process_id DESC)
       WHERE action_class IN ('REWRITE_DATA', 'BUILD_INDEX')
          OR (action_class IS NULL AND UPPER(process_type) IN ('MINOR', 'MAJOR', 'FULL', 'REWRITE', 'REWRITE_DATA', 'REWRITE-DATA', 'BUILD_INDEX', 'BUILD-INDEX'));
   ```
   > **索引选型证据承诺（R-13）**：`S010-PR2`/`PR7` 将在 MySQL 5.7、PostgreSQL、Derby 实测首页、深分页、COUNT 与不同维护占比下的 `EXPLAIN` 计划，决定最终保留的最简高效索引集，不预设 `(table_id, action_class, process_id)` 单一索引必然消除排序。
