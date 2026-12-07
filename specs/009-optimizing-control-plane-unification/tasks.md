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

# Tasks: Optimizing 全链路合流统一控制面、多格式零耦合解耦与百倍性能演进

**Input**: Design documents from `specs/009-optimizing-control-plane-unification/`
**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [contracts/optimizing-control-plane-contracts.md](./contracts/optimizing-control-plane-contracts.md), [optimizing-state-machine-audit-and-tla.md](./optimizing-state-machine-audit-and-tla.md), [quickstart.md](./quickstart.md)
**Branch**: `feat/ams-optimizing-control-plane`（基于 `feat/ams-scheduling-control-plane`）
**Verification Runtime**: **Java 11**（全部单测、混沌回归、架构守门、100k 基准与 5 套 TLC 验证均在 JDK 11 下运行；源码遵守根 `pom.xml` Java 8 标准库 API 兼容、ASF Header、Spotless 与 Checkstyle 0 违例）

**Format**: `- [ ] [TaskID] [P?] [Story?] Description with exact file path`
- **[P]**: 可并行执行（涉及不同文件且无未完成前置依赖）
- **[US1]–[US6]**: 对应 [spec.md](./spec.md) 的 6 个 P1 用户故事；阶段标题同步标注 [plan.md](./plan.md) 的 `PR-08` ~ `PR-14` 交付切片

---

## Phase 1: Setup（环境基线与工作区准备）

**Purpose**: 锁定 Java 11 验收环境、确认 5 套 TLA+ 形式化基线、清理遗留未纳管空目录。

- [x] T001 Verify Java 11 runtime (`java -version` = 11.x) and Maven offline/compile health on branch `feat/ams-optimizing-control-plane` via `pom.xml`
- [x] T002 [P] Remove untracked leftover build directory `amoro-format-lance/target/` at repo root before creating the managed `amoro-format-lance` module
- [x] T003 [P] Run baseline 5-model TLC exhaustive verification (`6,093,283` states, 0 errors) via `specs/009-optimizing-control-plane-unification/tla/verify-optimizing-tla.sh`

---

## Phase 2: Foundational（公共模型上提、核心 SPI 与统一锁序持久层底座 — `PR-08` + `PR-10` 底座）

**Purpose**: 所有用户故事的硬性前置底座。完成 `amoro-common` 通用模型与 SPI 扩展、三库增量 DDL、统一锁序围栏 SQL 与 `DefaultTableRuntimeStore` 状态保护与不可变缓存。

**⚠️ CRITICAL**: 本阶段必须全部通过 Java 11 编译与基础单测后，方可推进 Phase 3–8。

### 2.1 `amoro-common` 公共常量补充、无格式依赖类上提与核心 SPI（`PR-08`）

- [x] T004 [P] Add `FormatPendingInput.EMPTY` singleton and breakdown accessors in `amoro-common/src/main/java/org/apache/amoro/table/FormatPendingInput.java`
- [x] T005 [P] Add `TaskProperties.PARTITION_DISPLAY` constant in `amoro-common/src/main/java/org/apache/amoro/optimizing/TaskProperties.java` and `Action.SYSTEM` constant in `amoro-common/src/main/java/org/apache/amoro/Action.java`
- [x] T006 [P] Promote `RenewableBlocker`, `MetaTableProperties`, and `HiveTableProperties` (zero Iceberg deps) from `amoro-format-iceberg` into `amoro-common/src/main/java/org/apache/amoro/table/blocker/RenewableBlocker.java` and `amoro-common/src/main/java/org/apache/amoro/properties/`
- [x] T007 [P] Promote `CompatiblePropertyUtil` (re-based on `amoro-common` `PropertyUtil`) and `TableProperties` (decoupling all 12 `org.apache.iceberg.TableProperties.*` references to format-neutral string constants) from `amoro-format-iceberg` into `amoro-common/src/main/java/org/apache/amoro/utils/CompatiblePropertyUtil.java` and `amoro-common/src/main/java/org/apache/amoro/table/TableProperties.java`
- [x] T008 [P] Define `TaskRecoveryCodec` and `TaskRecoveryCodecProvider` SPI (including `allowedDeserializationClasses` for CWE-502 allowlist per `contracts/optimizing-control-plane-contracts.md` §1.1) in `amoro-common/src/main/java/org/apache/amoro/controlplane/spi/TaskRecoveryCodecProvider.java`
- [x] T009 [P] Define `TableMaintainerProvider` SPI in `amoro-common/src/main/java/org/apache/amoro/maintainer/TableMaintainerProvider.java` and add `getPinnedVersionIds()` to `amoro-common/src/main/java/org/apache/amoro/maintainer/TableMaintainerContext.java`
- [x] T010 Extend `FormatLifecyclePlugin` with backward-compatible default capability methods (`supportsRecoveryCommitReplay()`, `supportsReplanOnRecovery(OptimizingType)`, `supportsReadOnlyFullReconciliation()`, `initializeServerRuntime(Configurations)`) in `amoro-common/src/main/java/org/apache/amoro/controlplane/spi/FormatLifecyclePlugin.java`
- [x] T011 Add `self-optimizing.max-timeout-retry-count` (default `3`), `self-optimizing.max-payload-uncompressed-bytes` (default `128 MB`), and `self-optimizing.memory-budget-ratio` config options in `amoro-ams/src/main/java/org/apache/amoro/server/AmoroManagementConf.java`

### 2.2 三库增量 DDL、统一锁序围栏 SQL 与运行态缓存保护（`PR-10` 持久化底座）

- [x] T012 [P] Add `idx_blocker_expiration` on `table_blocker.expiration_time` (`data-model.md` §3 `table_blocker.expiration_time`) and `task_runtime.attempt_id` (`BIGINT NOT NULL DEFAULT 0`, `data-model.md` §3 `task_runtime.attempt_id`) + `task_runtime.timeout_retry_count` (`INT NOT NULL DEFAULT 0`, `data-model.md` §3 `task_runtime.timeout_retry_count`) to Derby DDL in `amoro-ams/src/main/resources/derby/ams-derby-init.sql` and `amoro-ams/src/main/resources/derby/upgrade-control-plane-1.0.x.sql`
- [x] T013 [P] Add identical `idx_blocker_expiration` (`table_blocker.expiration_time`) and `task_runtime.attempt_id` / `task_runtime.timeout_retry_count` (`data-model.md` §3) to MySQL DDL in `amoro-ams/src/main/resources/mysql/ams-mysql-init.sql` and `amoro-ams/src/main/resources/mysql/upgrade-control-plane-1.0.x.sql`
- [x] T014 [P] Add `idx_blocker_expiration` (using `CREATE INDEX CONCURRENTLY IF NOT EXISTS` in upgrade script per `data-model.md` §3) and `task_runtime.attempt_id` / `task_runtime.timeout_retry_count` to PostgreSQL DDL in `amoro-ams/src/main/resources/postgres/ams-postgres-init.sql` and `amoro-ams/src/main/resources/postgres/upgrade-control-plane-1.0.x.sql`
- [x] T015 Add portable shard-epoch row-lock statement `lockTableRuntimeAtEpoch(tableId, expectedShardEpoch)` (`data-model.md` §2.4 `TableControlEnvelope.shardEpoch`, `contracts/optimizing-control-plane-contracts.md` §2.1) in `amoro-ams/src/main/java/org/apache/amoro/server/persistence/mapper/TableRuntimeMapper.java`
- [x] T016 Implement all 6 fenced `task_runtime` SQL statements (`scheduleTaskFenced`, `ackTaskFenced`, `completeTaskFenced`, `resetTaskFenced`, `failTimedOutTaskFenced`, `cancelUnfinishedTasksFenced`) plus `backfillTaskAttemptId` aligned to exact DB columns (`TaskRuntime.status`, `task_runtime.attempt_id`, `task_runtime.timeout_retry_count`, `TaskRuntime.optimizer_token`, `TaskRuntime.thread_id`, `TaskRuntime.properties`, `TaskRuntime.rewrite_output`, `TaskRuntime.metrics_summary`, `TaskRuntime.retry_num`, `TaskRuntime.fail_reason` per `data-model.md` §2.4 & `contracts/optimizing-control-plane-contracts.md` §2.2) in `amoro-ams/src/main/java/org/apache/amoro/server/persistence/mapper/OptimizingProcessMapper.java`
- [x] T017 Promote `TableTransitions.STATE_KEY` to `public static final String STATE_KEY = "table_lifecycle"` in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/reconcile/TableTransitions.java`, add it to `PROTECTED_STATE_KEYS`, add deep-equality short-circuit to `updateTableConfig()`, and cache immutable parsed `TableConfiguration` / `OptimizingState` snapshots in `amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableRuntimeStore.java`
- [x] T018 Write Java 11 unit tests verifying 3-DB DDL init/upgrade on Derby, `lockTableRuntimeAtEpoch` + 6 fenced task SQL statements, `table_lifecycle` key preservation, and config equality short-circuit in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/persistence/TestFencedTaskPersistenceAndStoreCache.java`

**Checkpoint**: `amoro-common` 公共模型/SPI、三库增量 DDL、6 条围栏 SQL 与运行态缓存保护全部就绪，进入用户故事交付阶段。

---

## Phase 3: User Story 3 — P1 湖格式默认拒绝零耦合解耦、架构自动守门与 Lance 独立骨架 (`PR-09`)

**Goal**: 将 Iceberg / Mixed-Hive / Paimon 的 P1 优化、维护与恢复编解码实现全部迁出 `amoro-ams` 归位至各自格式模块，清理 `amoro-ams` 全部非 P2 耦合类，正式创建 `amoro-format-lance` 独立骨架模块与契约套件，并用“默认拒绝 + 来源 JAR `CodeSource`”架构守门测试锁死红线。

**Independent Test**: Java 11 下运行 `ControlPlaneFormatDecouplingArchitectureTest` 验证除冻结 20 类 P2 白名单外 0 格式模块依赖与 0 硬编码格式分支；运行 `*Lance*` 契约套件与 Iceberg/Mixed/Paimon 格式回归全绿。

### 3.1 湖格式模块实现归位与 SPI 注册（Iceberg / Mixed-Hive / Paimon）

- [x] T019 [P] [US3] Move `KeyedTableCommit`, `UnKeyedTableCommit` (core), `IcebergTableUtil`, `IcebergProcessFactory`, 5 Iceberg maintenance processes (`SnapshotsExpiringProcess`, `OrphanFilesCleaningProcess`, `DanglingDeleteFilesCleaningProcess`, `DataExpiringProcess`, `TagsAutoCreatingProcess`), and `TableConfigurations.isValidDataExpirationField` from `amoro-ams` into `amoro-format-iceberg/src/main/java/org/apache/amoro/formats/iceberg/` and stamp `amoro.commit-token` + `amoro.process-id` into Iceberg/Mixed snapshot summaries so `IcebergCommitPublicationProbe` enables managed recovery by default
- [x] T020 [P] [US3] Register `IcebergTaskRecoveryCodecProvider`, `IcebergTableMaintainerProvider`, and `IcebergFormatLifecyclePlugin.initializeServerRuntime` (absorbing `IcebergThreadPools` init) in `amoro-format-iceberg/src/main/java/org/apache/amoro/formats/iceberg/controlplane/` and `amoro-format-iceberg/src/main/resources/META-INF/services/`
- [x] T021 [P] [US3] Move `HiveCommitSyncProcess`, `HiveLocationUtil`, and Mixed-Hive commit/planner hooks from `amoro-ams` into `amoro-format-mixed/amoro-mixed-hive/src/main/java/org/apache/amoro/hive/` and register `MixedHiveTaskRecoveryCodecProvider` in `amoro-format-mixed/amoro-mixed-hive/src/main/resources/META-INF/services/`
- [x] T022 [P] [US3] Move `PaimonMaintainProcessFactory`, `PaimonExpireSnapshotProcess`, `PaimonTableMetaSyncProcess`, and `PaimonCleanOrphansProcess` from `amoro-ams` into `amoro-format-paimon/src/main/java/org/apache/amoro/formats/paimon/process/`, register `PaimonTaskRecoveryCodecProvider` + `PaimonFormatLifecyclePlugin` capability overrides (`supportsRecoveryCommitReplay`, `supportsReplanOnRecovery`, `supportsReadOnlyFullReconciliation`) with Paimon maintenance routed through `PaimonMaintainProcessFactory`, and delete the 2 stale `META-INF/services` files (`TableMaintainerProvider` / `TableFormatPlugin`) in `amoro-format-paimon/src/main/resources/META-INF/services/`

### 3.2 `amoro-ams` 清除全部 P1 格式耦合与硬编码分支

- [x] T023 [US3] Implement `TaskRecoveryRegistry` (aggregating `ServiceLoader<TaskRecoveryCodecProvider>` + CWE-502 allowlist classes) in `amoro-ams/src/main/java/org/apache/amoro/server/persistence/converter/TaskRecoveryRegistry.java` and replace hardcoded format classes in `TaskDescriptorTypeConverter.java`, `OptimizingTaskSummaryConverter.java`, `TaskFilesPersistence.java` (widening `loadTaskOutput`), deleting `TaskDescriptorRecoveryTypes.java`, `LegacyExecutorFactoryDefaults.java`, and `PaimonFullReconciliationOutputConverter.java`
- [x] T024 [US3] Implement `TableMaintainerRegistry` (aggregating `ServiceLoader<TableMaintainerProvider>`) in `amoro-ams/src/main/java/org/apache/amoro/server/optimizing/maintainer/TableMaintainerRegistry.java`, remove `org.apache.iceberg.Table`/`HiveLocationUtil` from `DefaultTableMaintainerContext.java` (exposing `getPinnedVersionIds()` from `VersionPinStore`), and remove hardcoded format switches in `TableMaintainerFactory.java` / `TableMaintainers.java`
- [x] T025 [US3] Migrate AMS summary callers (`OptimizingProcess.java`, `OptimizingTaskMeta.java`, `dashboard/utils/OptimizingUtil.java`, `dashboard/AmsOptimizingHistory.java`) to `amoro-common` `TaskMetricsSummary` & `TaskProperties.PARTITION_DISPLAY`, and eliminate remaining P1 format imports/switches in `DefaultTableRuntime.java`, `TableSummaryMetrics.java`, `OverviewManager.java`, `DefaultTableManager.java`, `DefaultTableService.java`, `RuntimeHandlerChain.java`, `TableConfigurations.java`, `TableMetadata.java`, `SelfOptimizingTableMetrics.java`, `TableBlocker.java`, `DefaultOptimizerManager.java`, `ServerTableProperties.java`, `TableOptimizingInfo.java`, `PeriodicTableScheduler.java`, and `AmoroServiceContainer.java`

### 3.3 `amoro-format-lance` 独立骨架模块与默认拒绝架构守门

- [x] T026 [P] [US3] Create independent lightweight module `amoro-format-lance/pom.xml` (registered in root `pom.xml`, depending only on `amoro-common`) with `LanceFormatLifecyclePlugin` (`REWRITE_DATA` / `BUILD_INDEX` / `EXPIRE_VERSIONS`, `REWRITE_DATA <-> BUILD_INDEX` conflict policy, `CapabilityTag.GPU_VECTOR`, `VersionPin`, `CommitPublicationProbe`), `LanceTaskRecoveryCodecProvider`, `META-INF/services/` registrations, and full contract test suite in `amoro-format-lance/src/test/java/org/apache/amoro/formats/lance/TestLanceFormatLifecycleContract.java`
- [x] T027 [US3] Implement deny-by-default JAR `CodeSource` architecture guard test (scanning all `org.apache.amoro.server..` minus the exact 20-class frozen P2 whitelist per `contracts/optimizing-control-plane-contracts.md` §4, forbidding any `amoro-format-*`/`iceberg-*`/`paimon-*`/`hudi-*`/`hive-*` references and hardcoded `TableFormat.{ICEBERG,MIXED_*,PAIMON}` constants) in `amoro-ams/src/test/java/org/apache/amoro/server/ControlPlaneFormatDecouplingArchitectureTest.java`

**Checkpoint**: P1 范围 100% 零湖格式依赖且经架构守门测试在 Java 11 下锁定；`amoro-format-lance` 独立契约套件通过。

---

## Phase 4: User Story 2 — 任务全生命周期确定性状态机、精确配额账本与防脑裂围栏 (`PR-11` Core)

**Goal**: 落地权威状态信封扩展、`OptimizingStatusProjector` 3 参数单向只读投影、`QuotaLedger`（`afterCommit` 精确同步）、`ManagedOptimizingProcess`（6 态 `TaskRuntime` + 独立执行/超时重试预算 + 跨阶段持久化取消 + 部分提交 + `replanOnRecovery` 封禁）、以及 `FencedCommitCoordinator` 集成，彻底根除 BUG-01/03/04/05 与毒丸超时活锁。

**Independent Test**: Java 11 下运行 `TestOptimizingUnificationChaosRegression` 验证 `inFlightQuota` 误差 `= 0`、失权 `task_runtime` 写库生效 `= 0`、提交回滚内存-DB 差异 `= 0`、毒丸任务超时达上限确定性收敛、取消不绕过 `replanOnRecovery` 护栏。

- [x] T028 [P] [US2] Extend `TableControlEnvelope` in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/envelope/TableControlEnvelope.java` reusing existing `TableControlEnvelope.tableId`, `TableControlEnvelope.formatCode`, `TableControlEnvelope.groupName`, `TableControlEnvelope.shardEpoch`, `TableControlEnvelope.stateVersion`, `TableControlEnvelope.specGeneration`, `TableControlEnvelope.phase`, `TableControlEnvelope.configProfileId`, `TableControlEnvelope.observedVersionId`, `TableControlEnvelope.lastOptimizedVersionId`, `TableControlEnvelope.nextDesiredNanos` and adding `TableControlEnvelope.optimizingType`, `TableControlEnvelope.pendingUrgency`, `TableControlEnvelope.projectedStatus`, `TableControlEnvelope.activeProcessId`, `TableControlEnvelope.pendingFileCount`, `TableControlEnvelope.pendingBytes`, `TableControlEnvelope.lastPlanTimeMs` (`data-model.md` §2.1, keeping footprint `<= 384 B/table`)
- [x] T029 [P] [US2] Implement 3-argument unidirectional `OptimizingStatusProjector.project(phase, optimizingType, pendingUrgency)` (`data-model.md` §2.2 `TableControlEnvelope.projectedStatus`) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/OptimizingStatusProjector.java` and persist `table_lifecycle.cancelRequested` (`data-model.md` §2.1 `table_lifecycle.cancelRequested`) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/reconcile/LifecycleCheckpoint.java`
- [x] T030 [P] [US2] Implement `afterCommit`-synchronized `QuotaLedger` (`data-model.md` §2.3 `QuotaLedger.inFlightQuota`) with exact recomputation on shard takeover in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/QuotaLedger.java`
- [x] T031 [US2] Implement `ManagedOptimizingProcess` (`data-model.md` §2.3 `ManagedOptimizingProcess.{processId,tableId,shardEpoch,actionClass,optimizingType,capabilityTag,allowPartialCommit,replanOnRecovery,taskMap,readyTaskQueue}`) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/ManagedOptimizingProcess.java` covering fenced `poll`/`ack`/`complete`/`retry`/`timeoutReset`/`failTimedOut`/`batchCancel` via `lockTableRuntimeAtEpoch` + `OptimizingProcessMapper` 6 SQLs, immediate `input` payload release on task terminal state, partial-commit `ProcessStatus` contract (`data-model.md` §2.3), and strict `NestedSqlSession.registerAfterCommit` memory/quota/metrics barriers
- [x] T032 [US2] Update `TaskTimeoutReaper` in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/dispatch/TaskTimeoutReaper.java` to enforce independent `task_runtime.timeout_retry_count` (`data-model.md` §2.4) against `self-optimizing.max-timeout-retry-count`, routing exhausted poison tasks through `failTimedOutTaskFenced` instead of infinite `PLANNED` loops and never acquiring group-level write locks
- [x] T033 [US2] Integrate `ManagedOptimizingProcess` and `LifecycleCheckpoint` (`table_lifecycle.cancelRequested`) with `FencedCommitCoordinator` and `TableTransitions` in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/reconcile/TableTransitions.java` and `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/commit/FencedCommitCoordinator.java` so `replanOnRecovery` cancels/failovers always seal receipts and lake commits run with 0 DB locks/connections held
- [x] T034 [US2] Write Java 11 chaos regression test suite covering BUG-01..07, poison-task timeout convergence, cross-phase async cancel, partial commit batch sibling cancellation, MVCC stale-epoch task rejection, and commit SQL rollback coherence in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/optimizing/TestOptimizingUnificationChaosRegression.java`

**Checkpoint**: 任务全生命周期状态机、`QuotaLedger`、围栏 SQL、部分提交与无锁提交协调器全部通过 Java 11 混沌回归验证。

---

## Phase 5: User Story 4 — 百倍性能、IO 消减、有界内存预算与 CWE-409/502 载荷安全 (`PR-10` IO/Security + `PR-11` Ring/Budget)

**Goal**: 打通百倍级 IO/性能/内存优化与反序列化安全防线：关闭 `testOnBorrow`、上线短 TTL `table_blocker` 缓存、上线限长+白名单流式解码、落地节点全局 `PlanningMemoryBudget` + `PlanningAdmissionCoordinator`、以及双层 `ReadyProcessRing`（`eligible`/`overflow` + 标量堆 + `ProcessIndex` + 严格两阶段锁内复核 `dispatchGen`）。

**Independent Test**: Java 11 下运行 `TestOptimizingPayloadCodecSecurity`（验证 Zip Bomb 与非白名单类 100% 拦截）及 `TestPlanningAdmissionAndTieredReadyRing`（验证预算零泄漏、脱离重挂旧规划零污染、双层配额与 `breakQuotaLimit`、双阶段唤醒零漏唤醒）。

- [x] T035 [P] [US4] Switch `DataSourceFactory` from `testOnBorrow=true` to `testWhileIdle=true` (`timeBetweenEvictionRunsMillis=30000`, `minEvictableIdleTimeMillis=60000`, keeping JDBC `Connection.isValid(2)` via `validationQueryTimeout=2`) in `amoro-ams/src/main/java/org/apache/amoro/server/persistence/DataSourceFactory.java` and add short-TTL (1–2s) active blocker cache backed by `idx_blocker_expiration` in `amoro-ams/src/main/java/org/apache/amoro/server/table/blocker/ActiveBlockerCache.java`
- [x] T036 [P] [US4] Upgrade `OptimizingPayloadCodec` in `amoro-ams/src/main/java/org/apache/amoro/server/persistence/OptimizingPayloadCodec.java` to streaming `BoundedCountingInputStream(maxUncompressedBytes)` -> `GZIPInputStream` -> `AllowlistObjectInputStream` (overriding `ObjectInputStream.resolveClass` using `TaskRecoveryRegistry` allowlist for JDK 8/11 portability, mitigating CWE-409 & CWE-502 and eliminating 3x `unGzip` heap spike)
- [x] T037 [P] [US4] Write Java 11 security & streaming-memory tests for zip-bomb rejection, untrusted gadget class `InvalidClassException`, and peak-heap streaming decode in `amoro-ams/src/test/java/org/apache/amoro/server/persistence/TestOptimizingPayloadCodecSecurity.java`
- [x] T038 [P] [US4] Implement node-global `PlanningMemoryBudget` (`data-model.md` §2.5 `PlanningMemoryBudget.analysisBytes`, `PlanningMemoryBudget.payloadBytes`, degrading to 0-byte summary when saturated) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/PlanningMemoryBudget.java`
- [x] T039 [US4] Implement `PlanningAdmissionCoordinator` (`data-model.md` §2.5 `PlanningAdmissionCoordinator.planningTables` node-global `tableId -> specGeneration` map with conditional `remove(tableId, capturedGen)`, per-group `PlanningAdmissionCoordinator.planningSlots` semaphore, and 4-point eligibility/ownership fences) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/PlanningAdmissionCoordinator.java`
- [x] T040 [US4] Upgrade `ReadyProcessRing` (`data-model.md` §2.3 `ReadyProcessRing.eligible`, `ReadyProcessRing.overflow`, `ReadyProcessRing.ProcessIndex`; `data-model.md` §2.5 `PlanningAdmissionCoordinator.dispatchGen`) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/dispatch/ReadyProcessRing.java` with two-tier quota routing (`eligible` / `overflow` for `breakQuotaLimit`), $O(\log K_{\text{ready}})$ scalar heaps for `BalancedSorter`/`QuotaOccupySorter`, epoch-cached ordered snapshots for custom `SorterFactory`, $O(1)$ `ProcessIndex`, and two-phase lock-verified 64-bit `dispatchGen` wakeup
- [x] T041 [US4] Write Java 11 concurrency unit tests for `PlanningAdmissionCoordinator`, `PlanningMemoryBudget` (including detach + immediate re-attach with overlapping stale/live planners), and two-tier `ReadyProcessRing` wakeup/quota routing in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/optimizing/TestPlanningAdmissionAndTieredReadyRing.java`

**Checkpoint**: 载荷解码安全、零重复解析双层派发环、全局有界内存预算与两阶段无阻塞唤醒在 Java 11 下独立验证通过。

---

## Phase 6: User Story 5 — 存量作业平滑接管、归属规范化与外部契约兼容 (`PR-11` Recovery + `PR-13`)

**Goal**: 在生产切流前完成 `OwnerReconciler` 与 `OptimizingRecoveryCoordinator`（存量作业懒水合、`attempt_id` 幂等回填、`RecoveryGate` 去重、30s–300s 退避、无载荷损坏关闭、15m 僵尸回收、第三方 `ProcessFactory` 桥接），保证切流与退役 `OptimizingQueue` 时零前向依赖、升级平滑无损。

**Independent Test**: 预置升级前运行中（带旧 `properties["task-attempt-id"]`）、待提交（含 Paimon `RECOVERY_REPLAY`）、损坏载荷与 15 分钟僵尸归属的存量 DB 记录，验证 `OptimizingRecoveryCoordinator` 全部接管收敛，且既有 `LegacyProcessFactoryBridge` 与格式回归在 Java 11 下 100% 通过。

- [x] T042 [P] [US5] Implement `OwnerReconciler` (3-attempt CAS owner normalization and 15-minute 0-unfinished-task stale owner recycling) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/OwnerReconciler.java`
- [x] T043 [US5] Implement `OptimizingRecoveryCoordinator` (wired to `SingleFlightMailBoxScheduler`, supporting legacy `status_code`/`process_id` lazy hydration when `table_lifecycle` is absent, idempotent `task_runtime.attempt_id` `MAX` backfill per `contracts/optimizing-control-plane-contracts.md` §2.3, `(tableId, pid)` `RecoveryGate`, 30s–300s exponential backoff, payload-free corrupted process close, Paimon `RECOVERY_REPLAY` via `FormatLifecyclePlugin.supportsRecoveryCommitReplay()`, and `LegacyProcessFactoryBridge` routing) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/OptimizingRecoveryCoordinator.java`
- [x] T044 [US5] Write Java 11 upgrade-recovery integration tests covering pre-upgrade `RUNNING` (with non-zero `properties["task-attempt-id"]` live optimizer ack/complete), `COMMITTING` / `RECOVERY_REPLAY`, corrupted payload close, 15m stale owner recycle, and transient recovery backoff in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/optimizing/TestOptimizingRecoveryCoordinator.java`

**Checkpoint**: 存量恢复与归属规范化协调器在 Java 11 下独立验证通过，6 大正交组件全部齐备，可安全执行生产切流。

---

## Phase 7: User Story 1 — 统一控制面彻底切流、巨石 `OptimizingQueue` 退役与全契约回归 (`PR-11` Facade + `PR-12` + `PR-13`)

**Goal**: 实现轻量门面 `OptimizingGroupCoordinator`，在 `AmoroServiceContainer` / `DefaultTableService` / `DefaultOptimizingService` / `ProcessService` 完成生产主链路 100% 切流，删除 2,988 行 `OptimizingQueue.java`、组级公平 `dispatchLock` 与 `TableProcessExecutor` 阻塞轮询，修复 BUG-02/03/07，并跑通全部外部契约与三格式回归测试。

**Independent Test**: 启动完整 AMS（Derby 内存库），端到端驱动多格式表的评估、规划、派发、执行、提交、取消、改组与删表，验证 `OptimizingQueue` 已彻底删除、控制面 100% 驱动生产流量、`OptimizingStatus` 投影与指标完全一致，且 Thrift/REST/Iceberg/Mixed/Paimon 全回归在 Java 11 下通过。

- [x] T045 [US1] Implement `OptimizingGroupCoordinator` (group config facade, incremental `OptimizerGroupMetrics`, delegating Thrift/event calls to `PlanningAdmissionCoordinator`, `ReadyProcessRing`, `ManagedOptimizingProcess`, and `OptimizingRecoveryCoordinator`) in `amoro-ams/src/main/java/org/apache/amoro/server/controlplane/optimizing/OptimizingGroupCoordinator.java`
- [x] T046 [US1] Wire `TableControlEnvelope`, `ConfigProfilePool`, `SingleFlightMailBoxScheduler`, `TableLifecycleController`, and `TableTransitions` into `amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableService.java` and ensure `DefaultTableRuntime.getProcessId()` reads `afterCommit`-maintained memory state (eliminating live DB SELECTs), `completeProcess` detaches strictly inside `afterCommit` (BUG-03), and `refresh()` re-registers group metrics inside `afterCommit` with `newGroupName` (BUG-07) in `amoro-ams/src/main/java/org/apache/amoro/server/table/DefaultTableRuntime.java`
- [x] T047 [US1] Cut over `DefaultOptimizingService` (`pollTask`, `ackTask`, `completeTask`, `cancelProcess`, group CRUD, table events, `TaskTimeoutReaper`) to `OptimizingGroupCoordinator` and `ReadyProcessRing`, removing group-level fair `dispatchLocks` (BUG-02) and cleaning group lock/metric state on `deleteResourceGroup` in `amoro-ams/src/main/java/org/apache/amoro/server/DefaultOptimizingService.java`
- [x] T048 [US1] Wire `AsyncExternalActionTracker`, `VersionPinStore`, `CommitReceiptStore`, `ActionLaneStore`, `FencedCommitCoordinator`, and `ServiceLoader<FormatLifecyclePlugin>` into `amoro-ams/src/main/java/org/apache/amoro/server/AmoroServiceContainer.java` and `amoro-ams/src/main/java/org/apache/amoro/server/process/ProcessService.java`, retiring blocking `Thread.sleep` loops in `amoro-ams/src/main/java/org/apache/amoro/server/process/TableProcessExecutor.java`
- [x] T049 [US1] Retire and delete legacy 2,988-line monolith `amoro-ams/src/main/java/org/apache/amoro/server/optimizing/OptimizingQueue.java` and remove DB-connection-holding remote commit usage of `OptimizingCommitGuard` across `amoro-ams/src/main/java/org/apache/amoro/server/optimizing/`
- [x] T050 [US1] Add end-to-end production-wired integration tests verifying full `AmoroServiceContainer` control-plane cutover, zero `OptimizingQueue` references, and exact `OptimizingStatus` unidirectional projection across REST/Metrics in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/TestControlPlaneProductionCutover.java`
- [x] T051 [US5] Verify and update existing Thrift RPC, REST/Metrics projection, third-party `ProcessFactory` bridge, and Iceberg/Mixed/Paimon format regression suites under Java 11 across `amoro-ams/src/test/java/org/apache/amoro/server/TestDefaultOptimizingService.java`, `amoro-common/src/test/java/org/apache/amoro/controlplane/TestLegacyProcessFactoryBridge.java`, `amoro-format-iceberg/src/test/java/`, `amoro-format-mixed/amoro-mixed-hive/src/test/java/`, and `amoro-format-paimon/src/test/java/`

**Checkpoint**: 巨石 `OptimizingQueue` 正式退役，生产主链路 100% 运行在统一声明式控制面内核上，外部 Thrift / Dashboard / Metrics 与多格式回归在 Java 11 下全绿。

---

## Phase 8: User Story 6 — 5 套 TLA+ 形式化回归与百倍性能 / IO / 堆内存压测门禁 (`PR-14`)

**Goal**: 在 Java 11 下量化验收 `SC-001`、`SC-004`、`SC-005`、`SC-006`，产出可复现的 100k 表基准与对比实证报告，同步回归 5 套 TLA+ 模型确保代码演进与形式化规约 100% 同步。

**Independent Test**: 运行 `TestOptimizingThroughputAndMemoryBudgetBenchmark`、`TestControlPlaneHundredThousandTableScale` 与 `verify-optimizing-tla.sh`，全部阈值达标且 5 套 TLA+ 模型 0 报错。

- [x] T052 [P] [US6] Implement Java 11 100k-table throughput, idle DB IO, batch cancel SQL count, zero-DB-lock commit, and bounded memory-budget benchmark test (verifying SC-004, SC-005, SC-006 thresholds from `quickstart.md` §5) in `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/TestOptimizingThroughputAndMemoryBudgetBenchmark.java`
- [x] T053 [P] [US6] Update `amoro-ams/src/test/java/org/apache/amoro/server/controlplane/TestControlPlaneHundredThousandTableScale.java` to assert `TableControlEnvelope <= 384 B/table` (`<= 64 MB` for 100k tables) and 0 idle DB writes on the production-wired scheduler stack
- [x] T054 [US6] Re-run full 5-model TLA+ exhaustive verification via `specs/009-optimizing-control-plane-unification/tla/verify-optimizing-tla.sh` and record Java 11 benchmark + chaos + TLA+ evidence in `specs/009-optimizing-control-plane-unification/verification-evidence.md`

**Checkpoint**: 形式化验证与百倍性能/IO/内存硬指标全部在 Java 11 下取得实测通过证据。

---

## Phase 9: Polish, Local Regression & Docker MySQL 5.7 + Apache Paimon Real E2E Verification（回归测试、实机 MySQL 5.7 部署与完整测试汇报）

**Purpose**: 统一格式化、静态检查、JDK 8 API 兼容复核、全模块本地单元测试回归，并在本地 Docker MySQL 5.7 上实机部署运行 Amoro AMS 与 Standalone Optimizer 优化真实 Apache Paimon 表，全程观测状态机流转、核验性能与数据准确性，输出完整测试汇报。

- [x] T055 [P] Run code formatter `dev/reformat` and checkstyle/spotless validation `./mvnw validate -Pskip-dashboard-build` across all modified modules
- [x] T056 [P] Verify zero JDK 9+ stdlib API leaks in new/modified sources (e.g. confirm no `Map.of`, `Optional.isEmpty`, `ObjectInputFilter`) and run full local Java 11 unit-test regression across `amoro-common`, `amoro-format-lance`, `amoro-format-iceberg`, `amoro-format-mixed/amoro-mixed-hive`, `amoro-format-paimon`, `amoro-ams`, and `amoro-optimizer` (`./mvnw test -pl amoro-common,amoro-format-lance,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-ams,amoro-optimizer/amoro-optimizer-common,amoro-optimizer/amoro-optimizer-standalone -Pskip-dashboard-build`)
- [x] T057 Execute Quickstart Gates 1–4 in `specs/009-optimizing-control-plane-unification/quickstart.md` §1–§5 and confirm 5-model TLC, P1 architecture guard, chaos/security regression, and 100k benchmarks all pass on Java 11
- [x] T058 Deploy local Docker `mysql:5.7` container (`amoro-009-mysql57`) and validate both fresh `amoro-ams/src/main/resources/mysql/ams-mysql-init.sql` and incremental `amoro-ams/src/main/resources/mysql/upgrade-control-plane-1.0.x.sql` DDL compatibility against MySQL 5.7
- [x] T059 Start local Amoro AMS (`AmoroServiceContainer`) backed by Docker MySQL 5.7 (`conf/config.yaml`) and local `StandaloneOptimizer` (`-a thrift://127.0.0.1:1261 -p 2 -g local`), verifying optimizer registration, coalesced heartbeat persistence, and 0 idle DB writes on MySQL 5.7
- [x] T060 Create and populate real Apache Paimon tables (multi-file batches) under a local Paimon catalog registered in AMS, trigger full optimizing compaction end-to-end, observe every state-machine transition (`IDLE -> EVALUATING -> IDLE(PENDING) -> PLANNING -> EXECUTING -> COMMITTING -> IDLE`, `table_runtime.status_code` unidirectional projection, `table_runtime_state["table_lifecycle"/"version_pins"/"commit_receipt"]`, `table_process`, `task_runtime.attempt_id`), and verify file compaction convergence, latency/QPS performance, and 100% pre/post data row & checksum accuracy
- [x] T061 Compile complete test, benchmark, MySQL 5.7 DDL, Apache Paimon accuracy, and state-machine observation report into `specs/009-optimizing-control-plane-unification/e2e-mysql57-paimon-test-report.md` and cleanly tear down temporary Docker MySQL 5.7 container after capturing all evidence

---

## Dependencies & Execution Order

### Story & Phase Dependency Graph

```mermaid
flowchart TD
    P1["Phase 1: Setup<br/>(T001-T003)"] --> P2["Phase 2: Foundational<br/>PR-08 + PR-10 Base (T004-T018)"]
    P2 --> US3["Phase 3: US3 Format Decoupling + Lance + Arch Guard<br/>PR-09 (T019-T027)"]
    P2 --> US2["Phase 4: US2 Task FSM + QuotaLedger + Fenced Commit<br/>PR-11 Core (T028-T034)"]
    P2 --> US4["Phase 5: US4 100x IO/Ring/MemoryBudget + Security<br/>PR-10 IO + PR-11 Ring (T035-T041)"]
    US2 --> US5["Phase 6: US5 Recovery & Owner Reconciler<br/>PR-11 Recovery (T042-T044)"]
    US3 --> US1["Phase 7: US1 Production Cutover, Retire OptimizingQueue & Full Compat<br/>PR-11 Facade + PR-12 + PR-13 (T045-T051)"]
    US2 --> US1
    US4 --> US1
    US5 --> US1
    US1 --> US6["Phase 8: US6 TLA+ Regression & 100k Benchmarks<br/>PR-14 (T052-T054)"]
    US6 --> P9["Phase 9: Polish, Local Regression & Docker MySQL 5.7 + Paimon E2E<br/>(T055-T061)"]
```

### Parallel Execution Opportunities

- **Phase 2（`PR-08` + `PR-10` 底座）**：
  - `T004`, `T005`, `T006`, `T007`, `T008`, `T009`（`amoro-common` 互不冲突的独立文件）可全并行；
  - `T012`（Derby）、`T013`（MySQL）、`T014`（PostgreSQL）三库 DDL 可全并行。
- **Phase 3 / 4 / 5（三路核心主干可跨故事并行推进）**：
  - **US3 内**：`T019`+`T020`（Iceberg）、`T021`（Mixed-Hive）、`T022`（Paimon）、`T026`（Lance）四格式模块零文件冲突，完全并行；
  - **US2 内**：`T028`（`TableControlEnvelope`）、`T029`（`OptimizingStatusProjector` + `LifecycleCheckpoint`）、`T030`（`QuotaLedger`）完全并行；
  - **US4 内**：`T035`（`DataSourceFactory` + `ActiveBlockerCache`）、`T036`+`T037`（`OptimizingPayloadCodec` 安全流式解码）、`T038`（`PlanningMemoryBudget`）完全并行。
- **Phase 8（`PR-14`）**：`T052`（吞吐/IO/内存预算基准）与 `T053`（100k 信封规模验证）可并行。

### Implementation Strategy（增量 PR 切片交付策略）

1. **MVP 切片（`PR-08` + `PR-09` + `PR-10`）**：先完成公共 SPI、P1 零格式解耦+架构守门、`amoro-format-lance`、三库围栏 SQL 与安全流式解码——此时线上仍平稳运行，但全部架构红线与底座已完成 Java 11 验证并本地提交。
2. **核心切换切片（`PR-11` + `PR-12`）**：落地 6 大正交协调组件与 `OptimizingRecoveryCoordinator`，在单次可控切换中将 `AmoroServiceContainer` / `DefaultOptimizingService` / `DefaultTableService` / `ProcessService` 切流至统一控制面并彻底删除 2,988 行 `OptimizingQueue.java`。
3. **验证闭环切片（`PR-13` + `PR-14`）**：补齐 7 项并发混沌回归、存量升级接管测试、100k 表性能/IO/内存基准门禁与 5 套 TLA+ 回归证据。
