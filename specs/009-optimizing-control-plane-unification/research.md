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

# Phase 0 Architecture Research: Optimizing 全链路合流统一控制面与百倍性能演进

**Feature**: `009-optimizing-control-plane-unification`
**Date**: 2026-12-06 (Post-Review Revision)
**Baseline**: `feat/ams-scheduling-control-plane` (`50443105a`) — Java 11 test/acceptance runtime (`11.0.28`), preserving root `pom.xml` Java 8 stdlib compatibility where compiled with `<maven.compiler.source>8</maven.compiler.source>`

---

## R-01: 生产主链路切流策略——彻底合流 008 控制面并退役 `OptimizingQueue`

- **Decision**: 将 `AmoroServiceContainer`、`DefaultTableService`、`DefaultOptimizingService`、`ProcessService` 与 `InlineTableExecutors` 正式切流至 008 控制面内核（`SingleFlightMailBoxScheduler`、`TableControlEnvelope`、`TableLifecycleController`、`ReadyProcessRing`、`FencedCommitCoordinator`、`AsyncExternalActionTracker`、`FormatLifecyclePlugin`），并将原 `OptimizingQueue`（2,988 行）按单一职责拆分为 6 个控制面原生组件后彻底删除 `OptimizingQueue`。
- **Rationale**:
  - 源码审计证实 `feat/ams-scheduling-control-plane` 上 26 个 `server/controlplane/*` 类中，仅 **3 个**接入生产主动调用（`EpochShardCoordinator`、`TaskTimeoutReaper`、`TableRemovalCause`）、**3 个**仅被 `DefaultTableRuntimeStore` 引用 `STATE_KEY` 常量（`VersionPinStore`、`CommitReceiptStore`、`ActionLaneStore`），其余 **20 个核心内核类**均为 0 生产调用；生产流量仍在旧 `OptimizingQueue` 上承受 7 处并发缺陷、空载 DB 风暴与 10–30 KB/表内存开销。
- **Alternatives Considered**:
  - *仅原地拆分 `OptimizingQueue`、保留旧调度循环*：否决——无法获得 `TableControlEnvelope`、`SingleFlightMailBoxScheduler`（0 空载 DB 写）、`ReadyProcessRing` 与多格式冲突矩阵的根治收益。
  - *长期保留双轨特性开关*：否决——维持两套真相源并翻倍维护复杂度。

---

## R-02: `OptimizingQueue` 12 项职责的 6 组件正交拆解与双层 `ReadyProcessRing`

- **Decision**: 废弃 `OptimizingQueue` 及其 1,267 行内部类 `TableOptimizingProcess`，拆解为 6 个职责单一、无循环依赖的组件（每类目标 $\le 500$ 行）：
  1. **`OptimizingGroupCoordinator`**：资源组配置、`OptimizerGroupMetrics`、组热更新与 Thrift 入口路由，不直接碰 SQL Mapper 或编解码。
  2. **`PlanningAdmissionCoordinator` + `PlanningMemoryBudget`**：
     - **`planningTables`（按 `tableId -> specGeneration`）与 `PlanningMemoryBudget` 为 AMS 节点全局共享**（彻底杜绝跨组切换时同表并发双规划与全局内存失控）；`planningSlots` 信号量按资源组隔离。
     - 异步规划捕获 `specGeneration`，发布前校验世代与资格，退出 `finally` 使用世代条件移除（`remove(tableId, capturedGen)`），即使表脱离并重挂新世代也绝不误删新规划占锁或误释放新世代内存。
  3. **双层 `ReadyProcessRing`（增强 008 既有 `ReadyProcessRing`）**：
     - 按 `(groupName, capabilityTag)` 分区，每个分区维护**两层索引**：
       - **`eligible` 层**（`inFlightQuota < quotaLimit`）：对内置 `BalancedSorter` 与 `QuotaOccupySorter` 使用基于 `TableControlEnvelope` 标量字段的增量优先堆（$O(\log K_{\text{ready}})$ 选取，零 JSON 解析、零重排）；对第三方自定义 `SorterFactory` 维护按调度/配额变更世代失效的缓存有序列表（仅在状态变化时重建，常规 `pollTask` 仍为 $O(1)$ 顺序取头）；
       - **`overflow` 层**（`inFlightQuota >= quotaLimit`）：常规 pass-1 跳过，仅在 pass-2 满足 `breakQuotaLimit && globalPlanningTablesEmptyForGroup` 时 $O(\log K_{\text{overflow}})$ 选取。
     - 维护 $O(1)$ `ProcessIndex`（`ConcurrentHashMap<Long, ManagedOptimizingProcess>`）支撑 `ackTask`/`completeTask` 定位（彻底消灭 `findProcess` 的 $O(P)$ 线性扫描）。
     - 维护严格锁纪律的 64 位单调 `dispatchGen` 等待机制：轮询线程先无锁读 `seenGen = dispatchGen.get()`，加轻量 `waitLock` 后**在锁内二次校验 `dispatchGen.get() == seenGen && !hasReady() && activePlanningCount > 0`** 才调用 `waitCond.awaitNanos(...)`；任何规划发布/中止/表脱离在更新状态后均获取同一 `waitLock` 执行 `dispatchGen.incrementAndGet(); waitCond.signalAll();`（经 `PlanningAdmissionAndPayloadBudget.tla` 双阶段模型穷举证明零漏唤醒）。
  4. **`ManagedOptimizingProcess` + `QuotaLedger`**：承载 6 态 `TaskRuntime`、独立 `maxExecuteRetryCount` 与 `maxTimeoutRetryCount`、`allowPartialCommit`、`replanOnRecovery` 统一走封禁、以及 `afterCommit` 强一致的 `QuotaLedger`（`inFlightQuota == |{SCHEDULED, ACKED}|`）。
  5. **`FencedCommitCoordinator`（生产接入 008 既有内核）**：替换 `OptimizingCommitGuard` + `hasCommitted` + `FullCompactionCompletion`，三步无 DB 锁提交协议；补齐 Iceberg/Mixed Snapshot Summary 写入 `amoro.commit-token` 与 `amoro.process-id`，启用生产级 `CommitPublicationProbe`。
  6. **`OptimizingRecoveryCoordinator` + `OwnerReconciler`**：对接 `SingleFlightMailBoxScheduler`，负责升级接管、回填历史 `task_runtime.attempt_id`、`RecoveryGate` 去重、30s–300s 退避、无载荷损坏关闭与 15 分钟僵尸回收。
- **Rationale**: 明确了双层 `ReadyProcessRing` 的 $O(\log K_{\text{ready}})$ 语义与自定义 `SorterFactory` 兼容路径、节点全局 `planningTables`/`PlanningMemoryBudget` 作用域以及两阶段 `dispatchGen` 锁纪律，消除所有未指定并发盲区。

---

## R-03: 唯一状态真相与 `OptimizingStatus` 单向只读投影

- **Decision**:
  - 以控制面三元组 `(ControlPhase, OptimizingType, pendingUrgency)` 作为唯一真相，持久化于 `table_runtime_state["table_lifecycle"]`（同时持久化 `cancelRequested` 意图，确保故障切换后不丢失取消终态语义）；并在同一次 `table_runtime` 双元 CAS 更新中经 `OptimizingStatusProjector.project(phase, optimizingType, pendingUrgency)` 同步写入兼容列 `table_runtime.status_code` 与内存 `TableControlEnvelope.projectedStatus`。
  - 将 `TableTransitions.STATE_KEY`（当前位于 `TableTransitions.java:94`，package-private）提升为 `public static final String STATE_KEY = "table_lifecycle"`，并在 `DefaultTableRuntimeStore.restoreStates()` 中将其加入受保护状态键白名单。
- **Rationale**: 兼顾 146 处 `OptimizingStatus` 消费方的 100% 兼容性与单一真相源数学不变式（`Inv_OptimizingStatusExactProjection` 检验持久化 `dbStatusCode`）。

---

## R-04: 彻底根除 7 项并发缺陷与跨库 MVCC 强锁序围栏

- **Decision**:
  1. **便携跨库 `shard_epoch` 强围栏（修复 MVCC 非锁读与 MySQL RR 死锁风险）**：
     - 摒弃 `UPDATE task_runtime ... WHERE EXISTS (SELECT 1 FROM table_runtime ...)`（在 PostgreSQL/MySQL `READ COMMITTED` 下为非锁快照读，在 MySQL `REPEATABLE READ` 下形成 `task_runtime -> table_runtime` 反向加锁死锁）。
     - 在 Derby / MySQL / PostgreSQL 全库统一采用**单一锁序协议（先锁 `table_runtime`，再更新 `task_runtime`）**：每条子任务状态事务（`schedule`/`ack`/`complete`/`reset`/`failTimedOut`/`batchCancel`）首步执行：
       `UPDATE table_runtime SET shard_epoch = shard_epoch WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch}`（复用 `TableBlockerMapper.java:122-124` 已验证的便携锁行模式），断言 `affectedRows == 1` 后再执行 `task_runtime` 原子条件更新。
  2. **64 位 `attempt_id` 与存量平滑升级回填**：`task_runtime.attempt_id` 采用 `BIGINT NOT NULL DEFAULT 0`（对齐 `TaskRuntime.java:367` 的 `long`）；`OptimizingRecoveryCoordinator` 接管任意未终结任务前，执行一次性幂等回填 `attempt_id = MAX(attempt_id, parseLong(properties["task-attempt-id"]))`，确保升级瞬间存量在途执行器的 `ack`/`complete` 零误拒且尝试号严格单调递增。
  3. **独立有界超时重试**：新增 `task_runtime.timeout_retry_count INT NOT NULL DEFAULT 0` 与配置 `self-optimizing.max-timeout-retry-count`（默认 `3`），与 `retry_num`（执行失败重试）完全解耦；超时达上限时调用 `failTimedOutTaskFenced` 将任务转 `FAILED` 并收敛至部分提交或 `DRAINING`。
  4. **移除公平 `dispatchLock` 与 `OptimizingCommitGuard` 持锁远端提交**，全路径内存/配额/指标变更严格绑定 `NestedSqlSession.registerAfterCommit(...)`。

---

## R-05: 100x IO / 性能 / 堆内存消减与反序列化安全（CWE-409 / CWE-502）

- **Decision**:
  1. **空闲表 0 DB 写与级联读消除（IO 降 $\ge 100\times$）**：
     - 切流 `SingleFlightMailBoxScheduler` 后冷表版本与配置未变时 0 DB 写、0 `handleConfigChanged` 级联。
     - `DefaultTableRuntimeStore.updateTableConfig()` 增加深相等短路；`getProcessId()` 改为读取受 `afterCommit` 维护的内存权威值（消除每次刷新 2 次 live DB `SELECT`）。
     - `DataSourceFactory` 将 `testOnBorrow=true` 改为 `testWhileIdle=true` + `timeBetweenEvictionRunsMillis=30000` + `minEvictableIdleTimeMillis=60000`（继续复用 DBCP2 既有的 JDBC `Connection.isValid(2)` via `setValidationQueryTimeout(2)`，无自定义 `validationQuery`）。
     - `table_blocker` 新增过期时间索引（PostgreSQL 增量脚本使用 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`），配合 1–2s 短 TTL 内存活跃阻塞表缓存（`FencedCommitCoordinator` 持久层校验兜底跨节点一致性），消除每次拉取空转全表扫描。
  2. **热路径零重复解析与 `TableControlEnvelope` 复用**：
     - 复用既有 `TableControlEnvelope` 字段（`byte formatCode`、享元 intern `String groupName`、`ControlPhase phase`、`specGeneration`、`nextDesiredNanos`），仅增量补充 `optimizingType`、`projectedStatus`、`activeProcessId`、`pendingUrgency`/`pendingFileCount`/`pendingBytes`、`lastPlanTimeMs`，单表常驻严格控制在 **`≤ 384 B/表`**（10 万表 `≤ 38.4 MB`，远低于 `64 MB` 红线）。
     - `DefaultTableRuntimeStore` 缓存已解析不可变 `TableConfiguration`（经 `ConfigProfilePool` 去重）与 `OptimizingState`，彻底消除排序器 `6K logK` 次 JSON 解析。
  3. **流式安全解码（防 3× 峰值放大、CWE-409 Zip Bomb 与 CWE-502 RCE）**：
     - `OptimizingPayloadCodec` 恢复解码与任务回报解码统一改为 **`BoundedCountingInputStream(maxUncompressedBytes)` -> `GZIPInputStream` -> `AllowlistObjectInputStream`**（通过 Java 8/11 均兼容的 `ObjectInputStream.resolveClass` 覆写实现严格类型白名单，白名单由 `TaskRecoveryCodecProvider` 注册类型 + 安全 JDK 基础/集合类动态聚合；默认最大解压上限 `self-optimizing.max-payload-uncompressed-bytes = 128 MB` 可配）。

---

## R-06: P1 “默认拒绝”湖格式零耦合解耦、公共类去重与 P2 冻结白名单

- **Decision**:
  1. **清理与复用公共类（优先复用既有抽象，不制造重复模型）**：
     - **复用既有 `amoro-common` `TaskMetricsSummary`**：将 AMS 中的 `OptimizingProcess`、`OptimizingTaskMeta`、`OptimizingUtil`、`AmsOptimizingHistory`、`OptimizingTaskSummaryConverter` 迁移至 `TaskMetricsSummary`，避免在 `amoro-common` 中再造一套与 `TaskMetricsSummary` 竞争的 `MetricsSummary`。
     - **向已有 `amoro-common` 类补充常量（非跨模块搬移）**：在已在 `amoro-common` 的 `FormatPendingInput`、`TaskProperties`、`Action` 中补充 `FormatPendingInput.EMPTY`（及摘要拆解访问器）、`TaskProperties.PARTITION_DISPLAY`、`Action.SYSTEM`，清除 `DefaultTableRuntime` / `TableSummaryMetrics` 对 `AbstractOptimizingEvaluator.PendingInput`、`AmsOptimizingHistory` 对 `PaimonPrimaryKeyCompactionTask.PARTITION_DISPLAY`、`PeriodicTableScheduler` 对 `IcebergActions.SYSTEM` 的耦合。
     - **上提无实质格式依赖类至 `amoro-common`**：上提 `TableProperties`（解耦内部全部 **12 处** `org.apache.iceberg.TableProperties.*` 引用为字符串常量）、`MetaTableProperties`、`HiveTableProperties`、`RenewableBlocker`、`CompatiblePropertyUtil`（基于 `amoro-common` `PropertyUtil`），消除 `DefaultOptimizerManager`、`TableMetadata`、`TableBlocker`、`SelfOptimizingTableMetrics`、`ServerTableProperties`、`TableOptimizingInfo`、`TableConfigurations`（将其中的 `isValidDataExpirationField` Iceberg Schema 校验迁至 `amoro-format-iceberg`）的格式耦合。
  2. **补齐 3 项核心 SPI（统一命名，全文档一致）**：
     - `TaskRecoveryCodecProvider`（含安全反序列化白名单声明）取代 `TaskDescriptorRecoveryTypes` / `LegacyExecutorFactoryDefaults` / `TaskDescriptorTypeConverter` / `PaimonFullReconciliationOutputConverter` / `TaskFilesPersistence.loadTaskOutput` 硬编码；
     - `TableMaintainerProvider` + `TableMaintainerContext.getPinnedVersionIds()` 取代 `TableMaintainerFactory` / `TableMaintainers` / `DefaultTableMaintainerContext` 的 Iceberg 强转与 `HiveLocationUtil` 调用，并正式接线生产 `VersionPinStore`；
     - `FormatLifecyclePlugin` 默认能力方法（`supportsRecoveryCommitReplay()`、`supportsReplanOnRecovery(OptimizingType)`、`supportsReadOnlyFullReconciliation()`、`initializeServerRuntime(Configurations)`）+ `TableFormatSupports` 清除 `OptimizingQueue`、`DefaultTableManager`、`DefaultTableService`、`RuntimeHandlerChain`、`OverviewManager`、`AmoroServiceContainer` 的全部硬编码格式分支。
  3. **P1 格式实现归位**：
     - `amoro-format-iceberg`：`KeyedTableCommit`、`UnKeyedTableCommit`（核心）、`IcebergTableUtil`、`IcebergProcessFactory` + 5 个维护过程、Iceberg 数据过期字段校验、Snapshot Summary 写入 `amoro.commit-token`/`amoro.process-id`；
     - `amoro-format-mixed/amoro-mixed-hive`：`HiveCommitSyncProcess`、`HiveLocationUtil`、Mixed-Hive 提交/规划钩子；
     - `amoro-format-paimon`：`PaimonMaintainProcessFactory` + 3 个维护过程（并清理 2 个失效 `META-INF/services` 文件）。
  4. **“默认拒绝 + 来源 JAR `CodeSource`”架构守门测试**：
     - `ControlPlaneFormatDecouplingArchitectureTest` 扫描 **`amoro-ams` 全部 `org.apache.amoro.server..` 类减去冻结的 P2 白名单**，按加载类的 **`CodeSource`/所属模块**（禁止任何来自 `amoro-format-*`/`iceberg-*`/`paimon-*`/`hudi-*`/`hive-*` 的类型引用，彻底堵死同包名 split-package 绕过漏洞）以及禁止 `TableFormat.{ICEBERG,MIXED_ICEBERG,MIXED_HIVE,PAIMON}` 硬编码引用。

---

## R-07: Lance 一等公民独立模块骨架与 Java 11 验收基线

- **Decision**:
  - 清理仓库根目录遗留的未纳管空目录 `amoro-format-lance/target/`，正式创建独立轻量 Maven 模块 `amoro-format-lance` 纳入根 `pom.xml`，实现并注册 `LanceFormatLifecyclePlugin` + `LanceTaskRecoveryCodecProvider` 与全套行为契约测试（冲突矩阵、`GPU_VECTOR` 亲和、`VersionPin`、`CommitPublicationProbe`），零重量级原生 JNI 引擎依赖。
  - **Java 11 验收基线与 Java 8 字节码兼容纪律**：所有单元、混沌、架构守门、100k 基准与 5 套 TLC 验证均在 **JDK 11** 下运行验收；由于根 `pom.xml` 当前声明 `<maven.compiler.source>8</maven.compiler.source>` / `<maven.compiler.target>8</maven.compiler.target>`，新增 Java 源码须保持 JDK 8 标准库 API 兼容（例如用 `ObjectInputStream.resolveClass` 替代 JDK 9 `ObjectInputFilter`，不调用 `Map.of`/`Optional.isEmpty`），直至社区统一升级构建目标。
