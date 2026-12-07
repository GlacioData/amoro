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

# Phase 1 Contracts: SPI、安全编解码、围栏 SQL、架构守门与外部兼容契约

**Feature**: `009-optimizing-control-plane-unification`
**Date**: 2026-12-06 (Post-Review Revision)

---

## 1. 新增 / 补全的多格式解耦 SPI（`amoro-common`）

### 1.1 `TaskRecoveryCodecProvider`（取代 `TaskDescriptorRecoveryTypes` / `LegacyExecutorFactoryDefaults` / `PaimonFullReconciliationOutputConverter` 硬编码 + 驱动反序列化安全白名单）

- **包路径**: `org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider`
- **发现机制**: `ServiceLoader<TaskRecoveryCodecProvider>`（注册于各 `amoro-format-*/src/main/resources/META-INF/services/`）
- **契约方法**:
  - `Set<TableFormat> supportedFormats()`
  - `Map<String, TaskRecoveryCodec> codecsByExecutorFactory()`：返回 `executorFactoryImpl -> TaskRecoveryCodec{descriptorClass, inputClass, outputClass, summaryClass, tolerantReadOnlyOutput, allowedDeserializationClasses}`
  - `Optional<String> legacyDefaultExecutorFactory(TableFormat format)`：仅用于历史未记录 `executorFactoryImpl` 的老数据兜底
  - `boolean allowsLegacyMissingFactory(TableFormat format)`：声明是否允许历史任务行缺失工厂字段
- **反序列化安全硬约束（CWE-409 Zip Bomb + CWE-502 Untrusted Deserialization）**:
  - `OptimizingPayloadCodec` 流式解压入口 MUST 使用 `BoundedCountingInputStream` 强制执行最大解压字节上限（配置项 `self-optimizing.max-payload-uncompressed-bytes`，默认 `128 MB`），超限立即抛出 `IllegalArgumentException` 中止流读取；
  - `OptimizingPayloadCodec` MUST 使用覆写 `ObjectInputStream.resolveClass(ObjectStreamClass)` 的安全白名单反序列化流（JDK 8 与 JDK 11 双兼容，不依赖 JDK 9 `ObjectInputFilter`），仅放行由 `TaskRecoveryRegistry` 聚合的格式已注册类、其声明的 `allowedDeserializationClasses`（如各格式 `DataFile`/`DeleteFile` 值对象）以及基础安全 JDK 值/集合类型，任何未登记类直接抛 `InvalidClassException` 拒绝。

### 1.2 `TableMaintainerProvider` 与 `TableMaintainerContext` 扩展

- **包路径**: `org.apache.amoro.maintainer.TableMaintainerProvider`
- **契约方法**:
  - `Set<TableFormat> supportedFormats()`
  - `TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context)`
- **`TableMaintainerContext` 统一方法签名（`amoro-common`）**:
  - `Set<Long> getPinnedVersionIds()`：直接返回来自生产 `VersionPinStore` 的活跃钉住版本集合（解决 008 生产调用方全传 `null` 的缺口，并消除 `DefaultTableMaintainerContext` 强转 `org.apache.iceberg.Table.snapshot(id)` 与调用 `HiveLocationUtil` 的格式耦合）。

### 1.3 `FormatLifecyclePlugin` 能力声明扩展（统一命名）

在既有 `org.apache.amoro.controlplane.spi.FormatLifecyclePlugin` 增加带安全默认值的默认方法（二进制向后兼容）：
- `default boolean supportsRecoveryCommitReplay()` -> `false`（Paimon 重写返回 `true`）
- `default boolean supportsReplanOnRecovery(OptimizingType type)` -> `false`（Paimon `FULL` 重写返回 `true`）
- `default boolean supportsReadOnlyFullReconciliation()` -> `false`（Paimon 重写返回 `true`）
- `default void initializeServerRuntime(Configurations serverConfigs)` -> no-op（Iceberg 插件在此初始化 `IcebergThreadPools` 与系统属性，取代 `AmoroServiceContainer.setIcebergSystemProperties()`）

### 1.4 `amoro-format-lance` 一等公民契约模块规范

- **独立 Maven 模块**: `amoro-format-lance`（清理仓库根目录遗留的未纳管 `amoro-format-lance/target/` 后正式纳入根 `pom.xml` `<modules>`，仅依赖 `amoro-common`，零重量级原生 C++/JNI 依赖）
- **SPI 注册**:
  - `META-INF/services/org.apache.amoro.controlplane.spi.FormatLifecyclePlugin` -> `LanceFormatLifecyclePlugin`
  - `META-INF/services/org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider` -> `LanceTaskRecoveryCodecProvider`
- **契约保证**:
  - 支持动作：`REWRITE_DATA`、`BUILD_INDEX`、`EXPIRE_VERSIONS`（映射 Lance `PRUNE_VERSIONS`）；
  - 冲突策略：`ActionConflictPolicy` 声明 `REWRITE_DATA <-> BUILD_INDEX` 严格互斥；
  - 能力路由：`BUILD_INDEX` 任务携带 `CapabilityTag.GPU_VECTOR`，由 `ReadyProcessRing` 隔离派发；
  - 版本保护与探针：`VersionPin` 锁住 Lance Dataset Manifest Version；`CommitPublicationProbe` 基于 Lance Transaction UUID 确定性裁决 `IN_FLIGHT` 提交存证。

---

## 2. 统一锁序围栏持久化 SQL 契约（MySQL / PostgreSQL / Derby 三库对齐）

### 2.1 便携跨库 `shard_epoch` 锁行原语（杜绝 MVCC 快照穿透与 MySQL RR ABBA 死锁）

在 `TableRuntimeMapper` 新增便携分片世代锁行语句（复用 `TableBlockerMapper.java:122-124` 已验证模式）：
```sql
UPDATE table_runtime
SET shard_epoch = shard_epoch
WHERE table_id = #{tableId}
  AND shard_epoch = #{expectedShardEpoch}
```
**强制锁序规则**：以下全部 6 条子任务状态更新 SQL MUST 在同一事务内、先执行 `lockTableRuntimeAtEpoch(tableId, expectedShardEpoch)` 并断言 `affectedRows == 1` 后再执行；若 `affectedRows == 0`，立即抛出 `ShardEpochMismatchException` 回滚事务，绝不触发 `afterCommit` 内存更新。

### 2.2 `OptimizingProcessMapper` 6 条围栏条件更新语句（严格对齐三库真实列名）

1. **`scheduleTaskFenced(processId, taskId, token, threadId, nextAttemptId, startTime, properties)`**:
   - `UPDATE task_runtime SET status = 'SCHEDULED', attempt_id = #{nextAttemptId}, optimizer_token = #{token}, thread_id = #{threadId}, start_time = #{startTime}, properties = #{properties, typeHandler=Map2StringConverter} WHERE process_id = #{processId} AND task_id = #{taskId} AND status = 'PLANNED' AND attempt_id = #{nextAttemptId} - 1`
2. **`ackTaskFenced(processId, taskId, token, threadId, expectedAttemptId)`**:
   - `UPDATE task_runtime SET status = 'ACKED' WHERE process_id = #{processId} AND task_id = #{taskId} AND status = 'SCHEDULED' AND optimizer_token = #{token} AND thread_id = #{threadId} AND attempt_id = #{expectedAttemptId}`
3. **`completeTaskFenced(processId, taskId, token, threadId, expectedAttemptId, targetStatus, endTime, costTime, retryNum, rewriteOutput, metricsSummary, failReason)`**:
   - `UPDATE task_runtime SET status = #{targetStatus}, optimizer_token = NULL, thread_id = -1, end_time = #{endTime}, cost_time = #{costTime}, retry_num = #{retryNum}, rewrite_output = #{rewriteOutput}, metrics_summary = #{metricsSummary, typeHandler=OptimizingTaskSummaryConverter}, fail_reason = #{failReason} WHERE process_id = #{processId} AND task_id = #{taskId} AND status = 'ACKED' AND optimizer_token = #{token} AND thread_id = #{threadId} AND attempt_id = #{expectedAttemptId}`
4. **`resetTaskFenced(processId, taskId, expectedAttemptId, incrementTimeoutRetry)`**:
   - `UPDATE task_runtime SET status = 'PLANNED', optimizer_token = NULL, thread_id = -1, start_time = 0, end_time = 0, fail_reason = NULL, timeout_retry_count = timeout_retry_count + #{timeoutDelta} WHERE process_id = #{processId} AND task_id = #{taskId} AND status IN ('SCHEDULED', 'ACKED') AND attempt_id = #{expectedAttemptId}`（`timeoutDelta` 为 `1` 或 `0`）
5. **`failTimedOutTaskFenced(processId, taskId, expectedAttemptId, endTime, failReason)`**（防毒丸任务超时活锁专属围栏语句）：
   - `UPDATE task_runtime SET status = 'FAILED', optimizer_token = NULL, thread_id = -1, end_time = #{endTime}, timeout_retry_count = timeout_retry_count + 1, fail_reason = #{failReason} WHERE process_id = #{processId} AND task_id = #{taskId} AND status IN ('SCHEDULED', 'ACKED') AND attempt_id = #{expectedAttemptId}`
6. **`cancelUnfinishedTasksFenced(tableId, processId, finishTime, failReason)`**（单条批量取消，替代 `O(M)` 循环）：
   - `UPDATE task_runtime SET status = 'CANCELED', optimizer_token = NULL, thread_id = -1, end_time = #{finishTime}, fail_reason = #{failReason} WHERE table_id = #{tableId} AND process_id = #{processId} AND status IN ('PLANNED', 'SCHEDULED', 'ACKED')`

### 2.3 存量升级 `attempt_id` 回填与 `table_runtime_state` 保护键契约

- **升级回填**：`OptimizingRecoveryCoordinator` 在接管任一历史未终结过程时，于 `lockTableRuntimeAtEpoch` 事务内对所有非终态任务执行 `backfillTaskAttemptId(processId, taskId, Math.max(dbAttemptId, parsedPropertiesAttemptId))`，确保 `BIGINT attempt_id` 与旧版 `properties["task-attempt-id"]` 100% 对齐后再挂入 `ReadyProcessRing` / `ProcessIndex`。
- **保护状态键**：将 `TableTransitions.STATE_KEY`（`TableTransitions.java:94`）由 package-private 提升为 **`public static final String STATE_KEY = "table_lifecycle"`**，并在 `DefaultTableRuntimeStore.PROTECTED_STATE_KEYS` 显式保护以下 4 键：`"table_lifecycle"`、`"version_pins"`、`"commit_receipt"`、`"action_lanes"`。

---

## 3. 外部协议与 API 零破坏兼容契约

| 外部接口面 | 兼容性保证 | 内部变更说明 |
| :--- | :--- | :--- |
| **Thrift `OptimizingService`** (`pollTask` / `ackTask` / `completeTask` / `touch` / `authenticate` / `reportOptimizeResult`) | **100% 线协议与语义兼容**（0 IDL 修改） | 路由至 `OptimizingGroupCoordinator` -> 双层 `ReadyProcessRing` + `ManagedOptimizingProcess`；取消组级公平 `dispatchLock`；继续用 `properties`/`summary` map 透传 `task-attempt-id` 与 `amoro.task.capability`。 |
| **REST `/api/ams/v1/tables/.../optimizing-processes`** & `cancel` | **100% JSON 契约兼容** | `cancelProcess` 持久化 `cancelRequested` 并经单飞邮箱与 `FencedCommitCoordinator` 收敛；`OptimizingStatus` 由 `OptimizingStatusProjector` 3 参数单向投影。 |
| **Prometheus / `OptimizerGroupMetrics` / `SelfOptimizingTableMetrics`** | **100% 指标名与标签兼容** | 底层切换为增量原子计数与 `TableControlEnvelope` 轻量读取；改组指标重注册移入 `afterCommit` 并使用新组名（BUG-07）。 |
| **第三方 `ProcessFactory` 插件** | **100% 二进制与源码兼容** | 经 `LegacyProcessFactoryBridge` 适配为 `FormatLifecyclePlugin` 接入统一控制面。 |

---

## 4. P1 “默认拒绝”自动化架构守门与冻结 P2 白名单契约

新增 Java 11 单元测试 `ControlPlaneFormatDecouplingArchitectureTest`（在 `amoro-ams` 单测阶段强制执行）：

- **扫描范围（默认拒绝，无遗漏盲区）**：扫描 `amoro-ams/src/main/java` 下 **全部 `org.apache.amoro.server..` 主类减去下方冻结的 P2 豁免白名单**——这意味着 `DefaultTableRuntime`、`TableSummaryMetrics`、`OverviewManager`、`AmsOptimizingHistory`、`DefaultTableManager`、`DefaultTableService`、`RuntimeHandlerChain`、`TableConfigurations`、`TableMetadata`、`SelfOptimizingTableMetrics`、`TableBlocker`、`DefaultOptimizerManager`、`ServerTableProperties`、`TableOptimizingInfo`、`OptimizingUtil`、`TaskFilesPersistence`、`PeriodicTableScheduler`、`AmoroServiceContainer` 等 **全部纳入 P1 零耦合硬断言，一类不漏**！
- **拦截机制（按来源 JAR/模块 `CodeSource` + 格式常量，堵死 split-package 绕过）**：
  1. 禁止任何被扫描类引用来自以下模块/JAR `CodeSource` 的类型：`amoro-format-*`、`iceberg-*`、`paimon-*`、`hudi-*`、`hive-*`（无论该类位于 `org.apache.amoro`、`org.apache.amoro.optimizing.plan` 还是其他 split package，一律零容忍拦截）；
  2. 禁止任何被扫描类直接引用具体格式常量 `TableFormat.ICEBERG`、`TableFormat.MIXED_ICEBERG`、`TableFormat.MIXED_HIVE`、`TableFormat.PAIMON`。
- **P2 冻结豁免白名单（精确到类，仅允许删减，禁止新增任何条目）**：
  - **REST Catalog & InternalTable（13 个顶层类）**：`RestCatalogService`、`catalog.InternalCatalog`、`catalog.InternalCatalogImpl`、`table.internal.IcebergInternalTableOperations`、`table.internal.InternalIcebergCreator`、`table.internal.InternalIcebergHandler`、`table.internal.InternalMixedIcebergCreator`、`table.internal.InternalMixedIcebergHandler`、`table.internal.MixedIcebergInternalTableStoreOperations`、`table.internal.InternalTableConstants`、`utils.InternalTableUtil`、`TableManagementService`、`catalog.CatalogBuilder`
  - **Dashboard Descriptor & Catalog/Hive Controller（7 个顶层类）**：`dashboard.MixedAndIcebergTableDescriptor`、`dashboard.component.reverser.IcebergTableMetaExtract`、`dashboard.component.reverser.IcebergTypeToSparkType`、`dashboard.utils.TableStatCollector`、`dashboard.controller.TableController`、`dashboard.controller.CatalogController`、`dashboard.ServerTableDescriptor`
  - **由上述 20 个 P2 源码类编译产出的 2 个伴生嵌套字节码类（同样严格冻结，禁止通配符 `$` 放行，仅允许删减，0 新增顶层或嵌套豁免）**：`org.apache.amoro.server.RestCatalogService$IcebergRestErrorCode`、`org.apache.amoro.server.dashboard.component.reverser.IcebergTypeToSparkType$1`
  - **防篡改约束**：`ControlPlaneFormatDecouplingArchitectureTest` 内置上述 20 个顶层类与 2 个嵌套类标准冻结基准的独立 `SHA-256` 摘要校验，当前活跃豁免集仅允许做严格子集缩减，任何新增或替换均立即失败。
- **终态演进红线**：待 P2 白名单清零后，从 `amoro-ams/pom.xml` 移除全部 `amoro-format-*`、`iceberg-*`、`hive-exec` 编译依赖（转由 `dist/pom.xml` 装配运行时），并在 `amoro-ams/pom.xml` 启用 Maven Enforcer `bannedDependencies` 永久锁死。
