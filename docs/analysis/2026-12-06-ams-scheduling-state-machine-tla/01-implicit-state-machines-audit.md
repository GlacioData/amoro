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

# Apache Amoro (`amoro-ams`) 显式与隐式状态机全量解构图谱

> [!IMPORTANT]
> 本报告基于 `dev` 分支（基准提交 `b2871f13d`）源码逐行核验生成，完整解构 `amoro-ams` 中并存的 **3 条独立调度轨**、**4 套显式枚举状态机**、**12 套隐藏隐式状态机**、以及 **8 把核心锁与全指令跳转矩阵**，作为 TLA+ 数学形式化建模与 Route A 声明式控制面重构的精确基线。

---

## 一、宏观全景：三轨并存且共享底层状态的调度架构

在 [AmoroServiceContainer.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/AmoroServiceContainer.java)（`L288-L315`）中，三条缺乏统一调和原语的调度轨通过同一个 [RuntimeHandlerChain.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/RuntimeHandlerChain.java)（`L55-L133`）串联，并同时读写同一组数据库表（`table_runtime`、`table_runtime_state`、`table_process`）与底层 Iceberg/Paimon 存储：

```mermaid
flowchart TB
    subgraph Triggers["外部与周期指令源"]
        THRIFT["Thrift RPC (poll/ack/complete/touch/auth)"]
        REST["Dashboard REST API (cancel/scaleOut/release)"]
        TIMER["后台守护线程 (Keepers / ConfigWatcher / Refresh / Commit / ActionSchedulers)"]
        HA["HA 选主与分片同步 (ZK / DB Lease / AmsAssignService)"]
    end

    subgraph Track2["Track 2: Self-Optimizing 自优化轨"]
        OQ["OptimizingQueue (planningTables + tableQueue)"]
        TOP["TableOptimizingProcess (RUNNING/CLOSED/SUCCESS/FAILED)"]
        TR_TASK["TaskRuntime (PLANNED/SCHEDULED/ACKED/SUCCESS/FAILED/CANCELED)"]
    end

    subgraph Track1["Track 1: TableProcess 通用维护轨"]
        ACS["ActionCoordinatorScheduler"]
        PS["ProcessService + TableProcessExecutor"]
        TPS["DefaultTableProcessStore + ExecuteEngine (Local/Spark)"]
    end

    subgraph Track3["Track 3: Inline 周期调度轨"]
        REFRESH["TableRuntimeRefreshExecutor (AIMD)"]
        COMMIT_EXEC["OptimizingCommitExecutor (60s)"]
        BLOCKER_EXP["BlockerExpiringExecutor (1h)"]
        DATA_EXP["ProcessDataExpiringExecutor"]
    end

    subgraph SharedState["共享内存与无统一乐观锁存储层"]
        DTR["DefaultTableRuntime + DefaultTableRuntimeStore"]
        DB_TP["DB: table_process (Track 1 与 Track 2 混写)"]
        DB_TR["DB: table_runtime + table_runtime_state"]
        LAKE["Lakehouse Storage (Iceberg / Paimon / Mixed)"]
    end

    THRIFT --> OQ
    REST --> OQ
    REST --> PS
    HA --> DTR
    TIMER --> Track1
    TIMER --> Track2
    TIMER --> Track3
    OQ --> TOP --> TR_TASK
    ACS --> PS --> TPS
    Track2 --> DTR
    Track1 --> DTR
    Track3 --> DTR
    TOP --> DB_TP
    TPS --> DB_TP
    DTR --> DB_TR
    TOP --> LAKE
    TPS --> LAKE
```

---

## 二、四套显式状态机（Explicit State Machines）及全指令转移表

### 2.1 表级自优化状态机：`OptimizingStatus`
定义于 [OptimizingStatus.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/optimizing/OptimizingStatus.java)（`L23-L30`），持久化于 `table_runtime.status_code`，核心驱动在 [DefaultTableRuntime.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableRuntime.java) 与 [OptimizingQueue.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/optimizing/OptimizingQueue.java)。

> [!WARNING]
> `OptimizingStatus.PLANNING` 的 `isProcessing` 属性被硬编码为 `false`（`OptimizingStatus.java:28`），导致下游维护任务（如快照过期）误认为处于 `PLANNING` 的表“未在处理中”。同时 `beginPlanning()`（`DefaultTableRuntime.java:928-930`）不校验前置状态直接盲写 DB。

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> PENDING : Refresh 评估有优化需求 / setPendingInput
    PENDING --> PENDING : 可刷新格式更新 pendingInput
    PENDING --> IDLE : 可刷新格式需求消失 / 无可用 Group / INELIGIBLE
    PENDING --> PLANNING : planInternal -> beginPlanning() [无前置状态断言]
    PLANNING --> PENDING : planFailed() / recycleStaleOwner(>15min)
    PLANNING --> IDLE : completeEmptyProcess() [无需优化或空任务]
    PLANNING --> MINOR_OPTIMIZING : beginProcess() [CAS process_id 0->pid]
    PLANNING --> MAJOR_OPTIMIZING : beginProcess() [CAS process_id 0->pid]
    PLANNING --> FULL_OPTIMIZING : beginProcess() [CAS process_id 0->pid]
    MINOR_OPTIMIZING --> COMMITTING : beginCommitting() [全成功 / PartialCommit]
    MAJOR_OPTIMIZING --> COMMITTING : beginCommitting() [全成功 / PartialCommit]
    FULL_OPTIMIZING --> COMMITTING : beginCommitting() [全成功 / PartialCommit]
    MINOR_OPTIMIZING --> IDLE : completeProcess(false) [失败超限 / 取消]
    MAJOR_OPTIMIZING --> IDLE : completeProcess(false) [失败超限 / 取消]
    FULL_OPTIMIZING --> IDLE : completeProcess(false) / completeSkippedFull()
    COMMITTING --> IDLE : commit() 完成 / STALE_FULL 跳过 / 恢复重置
```

### 2.2 任务级状态机：`TaskRuntime.Status`
定义于 [TaskRuntime.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/optimizing/TaskRuntime.java)（`L397-L438`）。注意 `finished()` 将 `FAILED` 判为 `true`（`L223-L227`），但 `FAILED` 可经 `reset()` 逆向跳回 `PLANNED`，真正的吸收终态仅有 `SUCCESS` 与 `CANCELED`。

| 源状态 | 指令 / 事件 | 目标状态 | 关键守卫与副作用（源码位置） |
|---|---|---|---|
| `PLANNED` | Thrift `pollTask` -> `schedule(thread)` | `SCHEDULED` | **先从 `taskQueue` 出队并自增 `optimizingTasksMap`**（`OptimizingQueue.java:1731-1738`），再进 DB 事务写 `SCHEDULED` 与 `TASK_ATTEMPT_ID`（`TaskRuntime.java:176-186`） |
| `SCHEDULED` | Thrift `ackTask` -> `ack(thread)` | `ACKED` | 校验 `!isStaleResponse(thread) && status == SCHEDULED`（`TaskRuntime.java:188-207`） |
| `ACKED` | Thrift `completeTask` -> `complete(thread, res)` | `SUCCESS` / `FAILED` | 迟到或异代响应静默 `return`（`TaskRuntime.java:95-107`）；**在外层 `NestedSqlSession` 未提交前同步调 `future.complete()`**（`TaskRuntime.java:150-154`） |
| `SCHEDULED` / `ACKED` / `FAILED` | `OptimizerKeeper` 超时 / 重试 -> `reset()` | `PLANNED` | 清空 `token/threadId/startTime`，不重置 `costTime` 与 `runTimes`；随后 `taskQueue.add`（`OptimizingQueue.java:2255-2272`） |
| `PLANNED` / `SCHEDULED` / `ACKED` | `cancelTasks()` -> `tryCanceling()` | `CANCELED` | 写入 `CANCELED` 并在事务内调 `future.complete()`（`TaskRuntime.java:209-221`） |

### 2.3 自优化进程状态机：`TableOptimizingProcess` (`ProcessStatus` 子集)
[ProcessStatus.java](../../../amoro-common/src/main/java/org/apache/amoro/process/ProcessStatus.java)（`L22-L33`）定义了 10 个枚举，但 `TableOptimizingProcess` 仅使用 4 个：`RUNNING` -> `{SUCCESS, FAILED, CLOSED}`（`OptimizingQueue.java:1712`）。

### 2.4 通用维护流程状态机：`DefaultTableProcessStore` (`ProcessStatus × ProcessEvent`)
定义于 [DefaultTableProcessStore.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/process/DefaultTableProcessStore.java)（`L250-L400`）与 [ProcessEvent.java](../../../amoro-common/src/main/java/org/apache/amoro/process/ProcessEvent.java)（`L25-L39`）：
- **致命构造错位**：[ProcessService.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/process/ProcessService.java) 的 `persistTableProcess`（`L550-L555`）与 `recoverProcess`（`L288-L294`）把 `processMeta.getRetryNumber()`（初始 `0`）误传给 5 参构造器的 `maxRetryTime`（`DefaultTableProcessStore.java:81-92`），导致 `isTerminal(FAILED)`（`0 >= 0`）恒真，**全系统维护任务重试 100% 失效**。
- **死胡同与毒化状态**：`CANCELING` 在 `validTransition` 中无任何出边；`TableProcessExecutor` 收到外部 `CLOSED` 时发送 `(CLOSED, KILL_REQUESTED)` 必被 `validTransition`（强要求 `newStatus == KILLED`）拒绝（`TableProcessExecutor.java:173-180`）；且 `tryTransitState` 在校验合法性**之前**就将 `terminalRequested = true` 不可逆置位（`DefaultTableProcessStore.java:326-330`）。

---

## 三、十二套隐藏的“隐式状态机”（Implicit State Machines）

系统中真正决定生死跳转的，是散落在集合成员关系、布尔门闩、正负整数编码与 ThreadLocal 嵌套计数中的 **12 个隐式状态机**：

| 编号 | 隐式状态机名称 | 状态载体与源码位置 | 隐式跳转规律与失控边界 |
|---|---|---|---|
| **ISM-1** | **五重队列笛卡尔在队状态机** | `DefaultTableService.tableRuntimeMap` × `SchedulingPolicy.tableRuntimeMap` × `planningTables` × `tableQueue` × `taskQueue`（`OptimizingQueue.java:121-138`） | 进入 `COMMITTING` 不会移出 `tableQueue`；Partial Commit 期间 `poll()` 仍会继续向 Optimizer 派发剩余 `PLANNED` 任务；而 `ownershipGuard == UNKNOWN` 会把表移出 `scheduler` 且清空 `PendingRecovery`，造成 `PLANNING` 永久脱队黑洞。 |
| **ISM-2** | **四段异步规划栅栏与粘滞恢复机** | `CANDIDATE_START` / `AFTER_TABLE_REFRESH` / `BEFORE_PROCESS_PERSIST` / `BEFORE_LOCAL_QUEUE_OFFER` + `PendingRecovery.fullSkip`（`OptimizingQueue.java:1301-1408`） | `evaluateOptimizingFence` **不校验 `groupName`**，规划途中表切换 Group 仍会在旧队列产出新进程；`PendingRecovery.fullSkip` 一旦置真即不可逆粘滞（`1633` 行）。 |
| **ISM-3** | **五层进程所有权与三态 `OptimizingCommitGuard`** | `detached` × `runtime.optimizingProcess` × `DB process_id` × `optimizing_commit_guard ∈ {-pid, 0, +pid}`（[OptimizingCommitGuard.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/OptimizingCommitGuard.java) `L56-L94`） | `persistAndSetCompleted` 不设 `detached = true`，且非 `replanOnRecovery` 的 `commit()` 不校验 `status == RUNNING` 导致幽灵提交；守卫模式下 Tx1 写入 `+pid` 后若 Tx2 异常回滚，**全库无任何代码能清除 `+pid`**，`seal()` 要求 `<= 0` 永久死锁。 |
| **ISM-4** | **`NestedSqlSession` 嵌套计数 × 内存可见性状态机** | [NestedSqlSession.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/persistence/NestedSqlSession.java) `L71-L85` × [DefaultTableRuntimeStore.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableRuntimeStore.java) `L398-L415` | `nestCount > 0` 时内层 `session.commit()` 是空操作，但 `makeVisible()` 立即改写全局内存并触发 `OptimizingCommitExecutor`；外层事务回滚时内存永不回滚，造成内存与 DB 状态撕裂。 |
| **ISM-5** | **`@StateField` 局部反射快照状态机** | [StatedPersistentBase.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/persistence/StatedPersistentBase.java) `L35-L103` × `TaskRuntime` 非注解字段（`future`、`taskDescriptor`、`TASK_ATTEMPT_ID`） | DB 异常回滚时仅恢复 8 个 `@StateField`，`SimpleFuture.completedFuture`（`final` 不可重置，`SimpleFuture.java:32-75`）、`taskQueue` 出队与 `optimizingTasksMap` 配额计数全部泄露。 |
| **ISM-6** | **两阶段延迟关闭与 `hasCommitted` 门闩机** | `completingTask` + `closeAfterTaskCompletion`（`OptimizingQueue.java:1704-1705`）+ `hasCommitted`（`2374` 行） | `hasCommitted = true` 在 `buildCommit().commit()` **之前**置位；若 `loadTable` 抛 `PersistenceException`，下轮重试把仍为 `RUNNING` 的进程打上 `finish_time` 并退回 `IDLE`，吞掉提交。 |
| **ISM-7** | **`(optimizingStatus × pendingInput × analysisSlot × deadlines)` 正交评估机** | `DefaultTableRuntime.java:425-759` + [RuntimeHealthState.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/RuntimeHealthState.java) `L44-L222` | Iceberg/Mixed 关闭优化不会将 `PENDING` 退回 `IDLE`，也不会清空 DB `pending_input`；所有 `StateKey` 均未启用 `.withOptimisticConcurrency()`，跨线程盲写互相覆盖。 |
| **ISM-8** | **`TableBlocker` 链式唯一键与单点准入状态机** | [TableBlocker.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/blocker/TableBlocker.java) `L58-L77` + [DefaultTableManager.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableManager.java) `L145-L197` | `buildTableBlocker` **漏写 `setPrevBlockerId(prevBlockerId)`**（恒为 `0`），导致同表任何第二个不冲突 Blocker 必撞 `uq_prev` 失败；且 `Optimizing` 仅在入规划前检查一次 Blocker，`block()` 从不检查 `status_code`，双向 TOCTOU 穿透。 |
| **ISM-9** | **`PeriodicTableScheduler` 身份等价与 AIMD 调频机** | `scheduledTables: Set<ServerTableIdentifier>`（[PeriodicTableScheduler.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/scheduler/PeriodicTableScheduler.java) `L50-L147`） | `isExecutable` 只查 `tableService.contains(id)` 不查 `isCurrentRuntime(r)`；分片迁出再迁回后，旧 `TableRuntime` 定时器若未退出会永久霸占 `scheduledTables`，饿死新 `TableRuntime`。 |
| **ISM-10** | **外部作业句柄与 `UNKNOWN` 折叠状态机** | [TableProcessExecutor.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/process/executor/TableProcessExecutor.java) `L95-L209` + [HttpRemoteSparkStandAloneSubmit.java](../../../amoro-common/src/main/java/org/apache/amoro/process/HttpRemoteSparkStandAloneSubmit.java) `L182-L217` | 重启恢复 `local` 任务复用旧 UUID 必得 `UNKNOWN`，Spark 瞬态 HTTP 错误也折叠为 `UNKNOWN` -> 立即退出轮询、不更新 DB 并从内存 `untrack`，造成 DB 僵尸 `RUNNING` + 下周期并发双发 Spark 作业。 |
| **ISM-11** | **HA 选主单向自杀门闩与空分片早退状态机** | [DataBaseHighAvailabilityContainer.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/ha/DataBaseHighAvailabilityContainer.java) `L69-L255` + [DefaultTableService.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableService.java) `L490-L495` | DB 续租失败一次即置 `leadershipRevoked = true` 永不恢复，并在 Master-Slave 下跳过节点心跳上报但继续对外服务；当节点被迁空所有分片（`assignedBucketIds.isEmpty()`）时 `syncBucketTables` 直接 `return` 跳过卸载，永久双主调度。 |
| **ISM-12** | **Optimizer 双阶段脱节与 Follower 心跳冻结机** | [AbstractOptimizerContainer.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/manager/AbstractOptimizerContainer.java) `L179-L181` × [DefaultOptimizingService.java](../../../amoro-ams/src/main/java/org/apache/amoro/server/DefaultOptimizingService.java) `L748-L808` | 扩容不计未认证 `resource` 引发 Pod 超发风暴，未认证卡死 Pod 因 `releaseOptimizer` 强断言非空无法释放；Follower 同步 DB 时不刷新已有实例内存 `touchTime`，一旦晋升 Leader 立即将全集群健康 Optimizer 全部误杀注销。 |

---

## 四、跨组件锁顺序图与 ABBA 死锁实证

系统中存在 8 把核心锁：
- **`L1` (`process.lock`)**：`TableOptimizingProcess.lock`（`OptimizingQueue.java:1693`）
- **`L2` (`tableLock`)**：`DefaultTableRuntimeStore.tableLock`（`DefaultTableRuntimeStore.java:67`）
- **`L3` (`runtimeMonitor`)**：`synchronized (DefaultTableRuntime)`（`DefaultTableRuntime.java:171`）
- **`L4` (`schedulerLock`)**：`SchedulingPolicy.tableLock`（`SchedulingPolicy.java:55`）
- **`L5` (`scheduleLock`)**：`OptimizingQueue.scheduleLock`（`OptimizingQueue.java:127`）
- **`L6` (`healthLock`)**：`DefaultTableRuntime.healthEvaluationLock`（`DefaultTableRuntime.java:112`）
- **`L7` (`dbCommitGuardRowLock`)**：`table_runtime_state["optimizing_commit_guard"]` 行锁（`OptimizingCommitGuard.java:96-113`）
- **`L8` (`transitionLock` -> `tableProcessLock`)**：`DefaultTableProcessStore.java:324-652`

```mermaid
flowchart LR
    L4["L4: schedulerLock"] --> L1["L1: process.lock"]
    L1 -->|"completeTask / commit / close"| L2["L2: store.tableLock"]
    L2 --> L3["L3: synchronized(TableRuntime)"]
    L1 -->|"beginAndPersistProcess"| L3
    L1 -->|"commitWithGuard"| L7["L7: DB CommitGuard RowLock"]
    L6["L6: healthEvaluationLock"] --> L2
    L2 -.->|"死锁反向边: DefaultTableRuntime.dispose() L1109-1113"| L1
```

> [!CAUTION]
> **实证 ABBA 死锁环（`L1 -> L2` vs `L2 -> L1`）**：`DefaultTableRuntimeStore.java:62-67` 注释明确禁止 `tableLock -> process.lock`，但 `DefaultTableRuntime.dispose()`（`L1109-L1113`）在 `store().synchronizedInvoke(...)`（持有 `L2`）内部直接调用 `process.close(false)`（获取 `L1`），与并发 `completeTask` / `commit`（持 `L1` 申请 `L2`）形成经典互锁死锁。
