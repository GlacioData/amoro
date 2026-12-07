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

# Phase 1 Data Model: 统一 Optimizing 控制面实体、内存布局与状态转移模型

**Feature**: `009-optimizing-control-plane-unification`
**Date**: 2026-12-06 (Post-Review Revision)
**TLA+ Proof Backing**: [OptimizingTaskLifecycleAndQuota.tla](./tla/OptimizingTaskLifecycleAndQuota.tla) (`5,931,110` generated / `1,678,229` distinct states, 0 errors), [PlanningAdmissionAndPayloadBudget.tla](./tla/PlanningAdmissionAndPayloadBudget.tla) (`87,118` generated / `16,143` distinct states, 0 errors)

---

## 1. 权威实体关系全景

```mermaid
erDiagram
    TABLE_CONTROL_ENVELOPE ||--o| MANAGED_OPTIMIZING_PROCESS : "owns active (0..1)"
    TABLE_CONTROL_ENVELOPE }o--|| CONFIG_PROFILE_POOL : "flyweight ref"
    TABLE_CONTROL_ENVELOPE ||--o{ VERSION_PIN : "pins lower bound"
    TABLE_CONTROL_ENVELOPE ||--o| COMMIT_RECEIPT : "fences lake commit"
    MANAGED_OPTIMIZING_PROCESS ||--|{ TASK_RUNTIME : "contains M tasks"
    MANAGED_OPTIMIZING_PROCESS ||--|| QUOTA_LEDGER_ENTRY : "exact in-flight count"
    READY_PROCESS_RING ||--o{ MANAGED_OPTIMIZING_PROCESS : "tiered (eligible/overflow) by (group, capability)"
    PLANNING_ADMISSION ||--|| MEMORY_BUDGET : "node-global analysis + payload bytes"
    TASK_RECOVERY_REGISTRY ||--|{ RECOVERY_CODEC_DESCRIPTOR : "SPI per format + deser allowlist"
```

---

## 2. 核心实体与字段规范

### 2.1 `TableControlEnvelope`（直接复用并增量扩展 008 既有类，单表目标 $\le 384\text{ B}$，10 万表 $\le 38.4\text{ MB} \ll 64\text{ MB}$）

| 字段 | 类型 | 来源 / 语义与不变式 |
| :--- | :--- | :--- |
| `tableId` | `long` | 既有字段：`table_identifier.table_id` 主键 |
| `formatCode` | `byte` | 既有字段：`FormatCodeRegistry` 紧凑编码（零枚举分支） |
| `groupName` | `String` (interned) | 既有字段：资源组享元字符串引用 |
| `shardEpoch` | `long` | 既有字段：当前节点对齐的分片世代号（落库必先锁行校验） |
| `stateVersion` | `long` | 既有字段：`table_runtime.state_version` 乐观并发版本号 |
| `specGeneration` | `long` | **复用既有字段**（不新增冗余 `tableEpoch`）：配置/改组/脱离单调世代，围栏异步规划发布（`Inv_ZeroStalePlanPublish`） |
| `phase` | `ControlPhase` | 既有字段：**唯一权威阶段**（`IDLE / EVALUATING / PLANNING / EXECUTING / COMMITTING / RECONCILING_COMMIT / DRAINING`） |
| `optimizingType` | `byte` (`OptimizingType`) | **009 新增**：`NONE / MINOR / MAJOR / FULL`（仅在规划完成进入 `EXECUTING` 及后续阶段非 `NONE`） |
| `pendingUrgency` | `int` | **009 新增**：`> 0` 表示空闲/评估态存在待优化需求（驱动 `PENDING` 投影） |
| `projectedStatus` | `byte` (`OptimizingStatus`) | **009 新增只读单向投影**：恒由 `OptimizingStatusProjector.project(phase, optimizingType, pendingUrgency)` 算出，禁止独立写 |
| `activeProcessId` | `long` | **009 新增**：权威归属 `process_id`（`0` 表示无活跃过程，受 `afterCommit` 维护，彻底消灭 live DB `SELECT`） |
| `configProfileId` | `int` | 既有字段：`ConfigProfilePool` 不可变享元引用（零重复解析 `TableConfiguration`） |
| `observedVersionId` / `lastOptimizedVersionId` | `long / long` | 既有字段：最新观测版本与最近成功优化水位（支撑 `BalancedSorter` 零 JSON 解析排序） |
| `pendingFileCount` / `pendingBytes` / `lastPlanTimeMs` | `int / long / long` | **009 新增**：轻量标量摘要与最小规划间隔门控（替代高频 JSON 解析 `pending_input`） |
| `nextDesiredNanos` | `long` | 既有字段：单飞邮箱下一次退避调和纳秒时刻 |

> **持久化取消意图**：`table_runtime_state["table_lifecycle"]` JSON 载荷新增布尔字段 `cancelRequested`（默认 `false`），与 `ControlPhase` 同事务持久化，确保 HA 故障切换后在 `PLANNING`/`EXECUTING`/`COMMITTING`/`DRAINING` 的人工取消意图不丢失。

### 2.2 `ControlPhase` -> `OptimizingStatus` 单向只读投影表（3 参数完备映射，零双真相）

由 `OptimizingStatusProjector.project(ControlPhase phase, OptimizingType optimizingType, int pendingUrgency)` 唯一计算：

| `ControlPhase` | `OptimizingType` | `pendingUrgency` | 投影 `OptimizingStatus`（UI / Metrics / `table_runtime.status_code`） | 是否允许派发 | 是否钉住 `VersionPin` |
| :--- | :---: | :---: | :--- | :---: | :---: |
| `IDLE` | `NONE` | `== 0` | `IDLE (700)` | 否 | 否 |
| `IDLE` | `NONE` | `> 0` | `PENDING (600)` | 否 | 否 |
| `EVALUATING` | `NONE` | `== 0` / `> 0` | `IDLE (700)` / `PENDING (600)` | 否 | 否 |
| `PLANNING` | `NONE` | 任意 | `PLANNING (500)` | 否 | **是（规划起即钉住）** |
| `EXECUTING` | `MINOR` / `MAJOR` / `FULL` | `0` | `MINOR_OPTIMIZING (300)` / `MAJOR_OPTIMIZING (200)` / `FULL_OPTIMIZING (100)` | **是** | **是** |
| `COMMITTING` | `MINOR` / `MAJOR` / `FULL` | `0` | `COMMITTING (400)` | 否 | **是** |
| `RECONCILING_COMMIT` | `MINOR` / `MAJOR` / `FULL` | `0` | `COMMITTING (400)` | 否 | **是（直至探测收敛）** |
| `DRAINING` | `MINOR` / `MAJOR` / `FULL` | `0` | 对应 `*_OPTIMIZING`；排空事务提交后切回 `IDLE (700)` | 否 | **是（直至排空释放）** |
| `DRAINING` | `NONE`（防御兜底，不应对 `PLANNING` 使用 `DRAINING`） | 任意 | `IDLE (700)`（规范要求 `PLANNING` 中止直接切 `IDLE`，不经 `DRAINING`） | 否 | 否 |

> 形式化约束（`Inv_OptimizingStatusExactProjection`）：TLA+ 直接维护持久化列 `dbStatusCode` 并在每次转换校验 `dbStatusCode == ProjectStatus(dbPhase, optType, pendingUrgency)`。

### 2.3 `ManagedOptimizingProcess`、双层 `ReadyProcessRing` 与 `QuotaLedger`

| 组件 / 结构 | 作用域与数据结构 | 语义与不变式 |
| :--- | :--- | :--- |
| **`ManagedOptimizingProcess`** | 单表活跃过程；持有 `processId`、`tableId`、`shardEpoch`、`actionClass`、`optimizingType`、`capabilityTag`、`allowPartialCommit`、`replanOnRecovery`、`taskMap`、`readyTaskQueue` | 任务先经统一锁序持久化 `SCHEDULED` 成功再出队（根治 TLA-04）；子任务终结后立即清空 `input` 载荷引用并归还 `PlanningMemoryBudget`。 |
| **部分提交过程终态契约** | `table_process.status` 与 `CommitReceipt` 配合语义 | 当湖提交实际发布（`CommitReceipt = COMMITTED`）时：全部任务 `SUCCESS` -> `ProcessStatus.SUCCESS`；部分提交且由用户取消触发 -> `ProcessStatus.CLOSED`；部分提交且由某任务达重试上限失败触发 -> `ProcessStatus.FAILED`。**统一以 `CommitReceipt = COMMITTED` 作为湖已发布的权威判据**（与 008 `NextGenReconcileKernel` 对齐：`lakePublished => pidReceipt == COMMITTED || IN_FLIGHT`）。 |
| **`QuotaLedger`** | 按资源组维护 `ConcurrentHashMap<Long, AtomicInteger>` | **严格不变量 `Inv_ExactQuotaAccounting`**：对任意归属表，`inFlightQuota(tableId) == |{t : status(t) \in {SCHEDULED, ACKED}}|`；仅在 `afterCommit` 变更（派发 `+1`、完成 `-1`、超时重置/超限失败 `-1`、批量取消归 `0`、脱离归 `0`、接管恢复从 DB 权威重算）。 |
| **双层 `ReadyProcessRing`** | 按 `(groupName, capabilityTag)` 分区，每区含 `eligible`（`inFlight < quotaLimit`）与 `overflow`（`inFlight >= quotaLimit`）两层 + 全局 $O(1)$ `ProcessIndex` | 内置 `BalancedSorter` / `QuotaOccupySorter` 基于标量 `TableControlEnvelope` 维持 $O(\log K_{\text{ready}})$ 增量堆；第三方 `SorterFactory` 维护按变更世代失效的缓存有序视图；pass-1 取 `eligible`，仅当 `breakQuotaLimit && activePlansInGroup == 0` 时 pass-2 取 `overflow`。 |

### 2.4 `TaskRuntime` 六态状态机与统一锁序持久层围栏

> **便携跨库防脑裂锁序协议（Derby / MySQL / PostgreSQL 通用）**：每条子任务状态写事务首步执行 `UPDATE table_runtime SET shard_epoch = shard_epoch WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch}`（断言 `affectedRows == 1`），锁定 `table_runtime` 行并强验证分片世代，然后再执行下表所示 `task_runtime` 原子更新——彻底杜绝 PostgreSQL/MySQL `READ COMMITTED` 下 `WHERE EXISTS` 非锁快照读穿透，以及 MySQL `REPEATABLE READ` 下反向加锁 ABBA 死锁。

| 当前态 | 目标态 | 触发指令 | `task_runtime` 原子条件更新（紧跟 `table_runtime` 锁行后） | `QuotaLedger` 增量 |
| :--- | :--- | :--- | :--- | :---: |
| `PLANNED` | `SCHEDULED` | `pollTask` | `WHERE process_id = :pid AND task_id = :tid AND status = 'PLANNED' AND attempt_id = :nextAid - 1`；同步写 `optimizer_token`、`thread_id`、`attempt_id`、`properties`、`start_time` | `+1` (`afterCommit`) |
| `SCHEDULED` | `ACKED` | `ackTask` | `WHERE process_id = :pid AND task_id = :tid AND status = 'SCHEDULED' AND optimizer_token = :tok AND thread_id = :thId AND attempt_id = :aid` | `0` |
| `ACKED` | `SUCCESS` | `completeTask(ok)` | `WHERE process_id = :pid AND task_id = :tid AND status = 'ACKED' AND optimizer_token = :tok AND thread_id = :thId AND attempt_id = :aid`；同步写 `rewrite_output`、`metrics_summary`、`retry_num`、`cost_time`、`end_time`、清 `optimizer_token`/`thread_id` | `-1` (`afterCommit`) |
| `ACKED` | `FAILED` | `completeTask(err)` | 同上（写 `fail_reason`、`metrics_summary`、`retry_num`）；未达 `maxExecuteRetry` 且未取消则复位 `PLANNED`，否则判部分提交或 `DRAINING` | `-1` (`afterCommit`) |
| `SCHEDULED \| ACKED` | `PLANNED` | `timeout / evict / staleReset`（`timeout_retry_count < maxTimeoutRetry`） | `WHERE process_id = :pid AND task_id = :tid AND status IN ('SCHEDULED','ACKED') AND attempt_id = :aid`；清 `optimizer_token`/`thread_id`/`start_time`/`end_time`，超时路径 `timeout_retry_count = timeout_retry_count + 1` | `-1` (`afterCommit`) |
| `SCHEDULED \| ACKED` | `FAILED` | `timeout` 达 `maxTimeoutRetry`（防毒丸活锁） | **`failTimedOutTaskFenced`**：同上 WHERE，置 `status = 'FAILED'`、`timeout_retry_count = timeout_retry_count + 1`、`end_time`、`fail_reason`、清 `optimizer_token`/`thread_id`；转部分提交或 `DRAINING` | `-1` (`afterCommit`) |
| `PLANNED \| SCHEDULED \| ACKED` | `CANCELED` | 过程取消 / 部分提交裁剪 / 排空 | **单条批量 SQL `cancelUnfinishedTasksFenced`**：`WHERE table_id = :tableId AND process_id = :pid AND status IN ('PLANNED','SCHEDULED','ACKED')`，置 `status = 'CANCELED'`、`end_time`、`fail_reason`、清 `optimizer_token`/`thread_id` | 归 `0` (`afterCommit`) |

### 2.5 节点全局规划准入与有界内存预算（`PlanningAdmissionCoordinator`）

| 资源项 | 作用域 | 准入与锁纪律 | 释放触发点与不变量 |
| :--- | :---: | :--- | :--- |
| `planningTables` | **AMS 节点全局** | `ConcurrentHashMap<Long, Long>`（`tableId -> specGeneration`），同表跨组绝对单飞 | `finally` 必须执行条件移除 `planningTables.remove(tableId, capturedGen)`（防旧规划误删重挂新世代占锁） |
| `planningSlots` | **按资源组** | `Semaphore(maxPlanningParallelism)` | `finally` 无条件 `release()`（`Inv_SlotConservation`） |
| `PlanningMemoryBudget` | **AMS 节点全局** | `analysisBytes`（刷新暂存）超预算时降级为 0 字节轻量摘要；`payloadBytes`（发布入队）超预算时拒绝发布并退避 | 规划消费/中止、任务终结释放 `input`、过程终结/脱离释放残余字节（`Inv_MemoryBudgetConservation` + `Inv_IdleZeroRetention`） |
| `dispatchGen` + `waitLock`/`waitCond` | **按资源组** | 轮询线程无锁读 `seenGen`，**持 `waitLock` 二次校验 `dispatchGen == seenGen && !hasReady && activePlans > 0`** 后才 `awaitNanos`；生产者在同 `waitLock` 内 `dispatchGen++` + `signalAll()` | 经两阶段模型穷举证明零漏唤醒（`Prop_WaiterAlwaysWakes`） |

---

## 3. 持久层增量 DDL 演进（MySQL / PostgreSQL / Derby 三库对齐）

同步更新**初始化脚本**（`ams-{mysql,postgres,derby}-init.sql`）与**增量升级脚本**（`upgrade-control-plane-1.0.x.sql`），仅需 **2 项纯增量 DDL**（零停机、向前兼容）：

1. **`table_blocker` 过期时间索引**：
   - MySQL 5.7 / Derby：`CREATE INDEX idx_blocker_expiration ON table_blocker (expiration_time);`（严禁使用 MySQL 8 专属 `CREATE INDEX IF NOT EXISTS` 或 `ALGORITHM=INSTANT` 语法，确保 Docker MySQL 5.7 实机直接执行通过）
   - PostgreSQL：初始化脚本用 `CREATE INDEX idx_blocker_expiration ON table_blocker (expiration_time);`；增量升级脚本遵循 008 规范使用 `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_blocker_expiration ON table_blocker (expiration_time);`。
2. **`task_runtime` 64 位尝试世代与超时重试计数列**：
   - `attempt_id BIGINT NOT NULL DEFAULT 0`（对齐 `TaskRuntime` 既有 `long` 尝试号；升级接管前由 `OptimizingRecoveryCoordinator` 对全部非终态任务执行幂等回填 `attempt_id = MAX(attempt_id, parseLong(properties["task-attempt-id"]))`）
   - `timeout_retry_count INT NOT NULL DEFAULT 0`（持久化有界超时重试计数，跨越重启不丢失，根除毒丸任务跨重启活锁）
