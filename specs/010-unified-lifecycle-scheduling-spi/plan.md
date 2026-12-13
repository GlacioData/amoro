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

# Implementation Plan: 统一生命周期控制面全量切流、三通道调度重构与多湖 SPI 收口

**Branch**: `feat/ams-unified-lifecycle-scheduling`（基于 `feat/ams-optimizing-control-plane`） | **Date**: 2026-12-13 (Post-Codex `/code-review-and-quality` Revision) | **Spec**: [spec.md](./spec.md)

**Input**:
- 需求规范与澄清边界：[spec.md](./spec.md)（5 个 P1 用户故事、`FR-001`–`FR-012`、`SC-001`–`SC-007`、Q1–Q5）
- 交互式架构与接口关系图：[spec-010-architecture.html](./spec-010-architecture.html)（已同步 H-01–H-05）
- Phase 0 架构调研决策：[research.md](./research.md)（`R-01`–`R-08`）
- Phase 1 数据模型与契约：[data-model.md](./data-model.md)、[contracts/unified-lifecycle-contracts.md](./contracts/unified-lifecycle-contracts.md)、[quickstart.md](./quickstart.md)

---

## Summary

承接 `009-optimizing-control-plane-unification` 的控制面底座与默认拒绝架构守门，本计划经 Codex（`gpt-6.3-astra`, `xhigh`）`/code-review-and-quality` 源码对抗审查修订后，以 **7 个严格顺序可编译、零双重调度窗口、生产调用方与直接受影响测试同 PR 迁移的演进单元（`S010-PR1` ~ `S010-PR7`）**，在严格守恒浅层收口边界（保留双版本快照、七态优化集合，**对冻结的 20+2 个 P2 外圈类零文件改动**）的前提下完成重构：

1. **`S010-PR1`（`amoro-common` 三通道与评估期 SPI 升级 + 坏/重复 SPI 提前清零）**：
   - **首步清理**：删除工作区 2 份未跟踪失效 Paimon SPI（`TableMaintainerProvider` / `TableFormatPlugin`）与 `amoro-ams` 重复 `ExecuteEngine` 注册，保障 `ServiceLoader` 零故障；
   - 新增 `ExecutionMode.LOCAL_AMS_MAINTENANCE`、`PinExclusionCapability`（默认保守 `NONE`）与绑定到 `TableActionEvaluation` 的判别式 **`ExecutionRequirement`**（仲裁前即明确通道、引擎名、并发限额与 Pin 能力，杜绝评估期盲区）；
   - 新增纯净载荷 **`LocalMaintenanceSpec`**（`StandardMaintenanceOp` XOR `LocalActionTask`）、`CleanupTimestampField`、`LocalActionExecutionContext`（受限只读上下文 + 绑定 `tableId`/`epoch` 的围栏元数据与单键状态写入）及 `TableActionPlan.localMaintenance(...)`；
   - `TableMaintainerContext` 新增完整不可变 `VersionPin` 视图（`getActiveVersionPins` / `getActiveVersionPins(domain)`，保留未知时间 `0` 下界）；
   - `FormatLifecyclePlugin` 新增默认方法 `isOptimizingEnabled(TableFormat)`、`requiredStates(TableFormat)`、`initialDelay(TableFormat, String)`（`Optional<Duration>` 区分未配置与 `0s`）、`scheduleInterval(...)`；
   - `ExecuteEngine` 新增类型化 `SubmitRecoveryCapability`、`SubmitProbeResult`、`submitTableProcess(process, intentKey)`、`probeSubmitIntent(intentKey)` 与 `RemoteSubmitRejectedBeforeDispatchException`；`HttpRemoteSparkStandAloneSubmit` 在传输前校验与转义全部参数/SQL；
   - `ExternalTableMetadataSyncer`（`org.apache.amoro.maintainer`）新增 `syncFenced(expectedShardEpoch, snapshot)`（默认抛 `UnsupportedOperationException`，绝不静默降级）；收紧 `LocalExecutionEngine` 有界队列并定义拒绝语义；新增 `ExternalProcessIds.normalize(...)`。
2. **`S010-PR2`（`amoro-ams` 独立 010 三库 DDL、无死锁围栏持久层与隔离查询底座——零触碰 P2 冻结类）**：
   - 新增独立增量脚本 **`upgrade-unified-lifecycle-010.sql`**（`derby/`、`mysql/`、`postgres/`，不修改既有 009 `upgrade-control-plane-1.0.x.sql`）并同步更新三库 `init.sql`（Derby `external_process_identifier DEFAULT NULL` + 索引并在三库实测 `EXPLAIN`）；
   - `TableProcessMapper`：新增统一 Java/SQL 同口径的 `listOptimizingProcessMeta*`、`selectNonTerminalProcesses`（4 态 `PENDING`/`SUBMITTED`/`RUNNING`/`CANCELING`），升级 `selectExpiredTerminalIds`/`deleteExpiredTerminalProcesses` 支持持久化终结标记 `process_stage = 'failed_terminal'`；
   - 切换 **`AmsOptimizingHistory`** 使用 `listOptimizingProcessMeta*`（因 `ServerTableDescriptor` 已将 4 格式全路由至此，**零改动 `MixedAndIcebergTableDescriptor`**！）；
   - 确立三类互斥锁序（消除 `tableLock ↔ runtime` 与 Derby `bucket ↔ runtime` 锁环）：修复 `DefaultTableRuntimeStore.updateState` 补齐 `lockTableRuntimeAtEpoch`；控制面 `FencedTableTransaction` 内部一律复用 `DefaultTableRuntime.writeManagedState(...)`（绝不重入 `tableLock` 或反向查询 `bucket_shard_epoch`）；实现 `ExternalTableMetadataSyncerImpl.syncFenced`（校验 `snapshot.tableId == contextTableId`，同 `NestedSqlSession` 锁行写表，缺失 provider 显式失败）；
   - 升级 `ProcessEvent` 与 `DefaultTableProcessStore.validTransition()` / `highestPriority` 支持完整 `CANCELING -> terminal` 状态流转；`ActionLaneStore` 持久层硬拒绝双不同 PID owner；`TableProcessMeta` / `ProcessChannelResolver` 对齐统一动作分类与显式 `UNRESOLVED`。
3. **`S010-PR3`（三通道核心状态机、公平仲裁、两阶段迁出与安全删表——生产准入保持关闭，同 PR 迁移直接受影响测试）**：
   - 在 `AmoroManagementConf` 新增 8 项配置；在 `BoundedAsyncStagePools` 新增独立有界 `localMaintenancePool` 与独立维护评估容量（消除存储型维护评估挤占 `evalPlanExecutor()`）；将邮箱线程中既有的所有权 DB 查询与 `EXECUTING`/`DRAINING` DB 加载卸载至有界异步执行路径（保证邮箱真正零慢 I/O）；
   - `TableControlEnvelope`（仅新增 1 字节 `activeExecutionMode`，复用既有 `activeActionMask` 与 `OptimizingStatus projectedStatus`）与 `LifecycleCheckpoint`（精确 10 项有界字段，含真实计划到期 `ActionScheduleState` 与轻量 `legacyRecoveryBarrierActive` 布尔屏障）；
   - `ActionArbiter` 分离 `admitNewAction`（硬空 Lane）与 `publishOwnedPlan`（校验唯一匹配 owner，原子迁移规划 PID/Lane/Pin），实现基于真实 `nextDueAtMs` 的防饥饿仲裁、可撤回优化规划需求（去环）、保守 `PinExclusionCapability` 矩阵；
   - `OptimizingProjectionPolicy` 统一门控全部 7 处状态/Pending/完成水位/配额写入点（含 `ManagedOptimizingProcess`、`OptimizingGroupCoordinator.publishTaskQuota`、`DefaultTableRuntime`）；
   - `LocalMaintenanceExecutor`（`ServiceLoader<TableMaintainerProvider>` + 共享 `VersionPinStore` 完整 `VersionPin` 视图 + `finally` 真实线程退出跟踪 + 两阶段迁移前排空协议与超时迟到退出凭据通道 + DB/ZK 统一三态 `OwnerLiveness` 与 `verifiedWorkerExit ∨ verifiedProcessDeath ∨ (EXPIRED ∧ safetyWindow ∧ boundedStorageIOProven)` 释放门禁）；
   - 加固 `AsyncExternalActionTracker`（资源预留、`PREPARED -> DISPATCHING`、`SubmitProbeResult`、`UNKNOWN_SUBMIT_HOLD`、`CANCELING` 持续轮询、统一 `retryAllowed` 守卫与按存在性归档 `qids`、冻结业务参数、同事务写成功与水位）；
   - 通用恢复屏障（无条件分页扫 `selectNonTerminalProcesses` 与 checkpoint/Lane/Pin/Receipt 合并 + `ProcessChannelResolver` 独立执行通道判定表、多遗留 PID 并行轮询与每 PID 取消、禁用插件纯追踪代理、修正 Pin-only 越权释放与无 checkpoint `LOCAL_AMS` Lane 恢复）；
   - 全路径两阶段安全删表 `prepareTableDrop`（同时覆盖 `DefaultTableManager.dropTableMetadata(...)` 与 `DefaultTableService.disposeTable(...)` 内外目录探索旁路，在目录/运行态销毁事务外完成排空/远程取消确认后才执行 `ManagedProcessFinalizer.closeDroppedTable`）；
   - `UnifiedProcessCancelService` + `DashboardServer` 将新旧两条 REST 取消路由统一绑定至 `ProcessController`（**零改动 `TableController`**）；
   - **生产维护准入总闸在 PR3 保持关闭**（零双重调度窗口），同 PR 同步更新 `TestAsyncExternalActionTracker` 等行为断言变更测试。
4. **`S010-PR4`（原子生产切流：统一 `FormatLifecyclePluginManager` + 多湖原生去壳 + 直接调用方与测试同 PR 迁移）**：
   - 独立抽取 `ExecuteEngineManager` 与重试常量；实现 7 步事务化 `FormatLifecyclePluginManager`（加载 `lifecycle-plugins.yaml`、覆盖两份 `process-factories.yaml` 废弃检测、失主/异常逆序关闭、移除 `AmoroServiceContainer.java:806–810` 无条件扫描）；
   - 原生重写 `IcebergFormatLifecyclePlugin`（6 项维护精确适用性 + `IcebergTableMaintainer`/`MixedTableMaintainer` 完整 Pin 视图 + `MixedHiveExtensionLoader.require()`）、`PaimonFormatLifecyclePlugin`（单插件合并优化 + 围栏本地 `sync-table-meta` + 远程 Spark `expire-snapshots`/`clean-orphans` 含静态表本地水位任务与冻结参数），升级 `LanceFormatLifecyclePlugin`（解析新配置键，将 `PRUNE_VERSIONS`/`RECLAIM_STORAGE` 切至 `LOCAL_AMS_MAINTENANCE` 接口预留）；
   - `TableRuntimeFactory` 新增 `initializeLifecyclePlugins(List<FormatLifecyclePlugin>)`（避免泛型擦除冲突）并在**本 PR 同步迁移全部直接调用方与测试**（`DefaultTableRuntimeFactory`、`AmsEnvironment`、`TestControlPlaneProductionCutover`、`TestPaimonControlPlaneAdapters` 等）；
   - **单一原子切换**：在 `AmoroServiceContainer` / `DefaultTableService` / `DefaultOptimizingService` 中停用旧 `ProcessService` 业务调度、接入 `FormatLifecyclePluginManager` + `SelfOptimizingTableMetrics`（五条件公式）、挂载无 `group` 受管表、运行通用恢复屏障并开启统一控制面全部动作准入；新增 `dist/src/main/amoro-bin/conf/plugins/lifecycle-plugins.yaml`。
5. **`S010-PR5`（零历史内部包袱彻底清零与纯旧壳测试清理）**：
   - 按 [contracts/unified-lifecycle-contracts.md](./contracts/unified-lifecycle-contracts.md) §5 清单一次性删除全部废弃定义（`SupportsProcessPlugins`、`ProcessFactory`、`ActionCoordinator`、`ProcessTriggerStrategy`、`LegacyProcessFactoryBridge`、`ProcessService`、`ActionCoordinatorScheduler`、`TableProcessFactoryManager`、`ProcessFactoryRouter`、`TableProcessExecutor`、`DefaultActionCoordinator`、`SupportProcessManagement`、`IcebergProcessFactory` + 6 个流程包装、`HiveCommitSyncProcess`、`PaimonProcessFactory`、`PaimonMaintainProcessFactory`、`PaimonTableMetaSyncProcess`）、清理 `TableRuntime`/`TableRuntimeFactory`/`FormatLifecyclePlugin`/`OptimizingRecoveryCoordinator`/`OptimizingControlPlaneRuntime`/`AbstractTableRuntime`/`MixedHiveExtension*` 全部生产引用与 3 处 Javadoc 残留、删除两份已跟踪 `process-factories.yaml`（`dist/` 与 `prev-conf/`）及旧 `ProcessFactory` SPI 注册；
   - 删除/重写纯旧壳测试，确保全仓编译绿灯、旧符号与旧配置引用 `= 0`、20+2 冻结 P2 文件 `git diff == 0`、`ControlPlaneFormatDecouplingArchitectureTest` `= 0` 违例。
6. **`S010-PR6`（三通道混沌恢复、防饥饿、8 维隔离、Lance 真实插件闭环与旧版升级回归套件）**：
   - 在 `amoro-ams/pom.xml` 增加 `amoro-format-lance` 的 `<scope>test</scope>` 依赖，构建完整 Java 11 测试矩阵覆盖 `SC-001`–`SC-005` & `SC-007`（含长优化占槽多维护先后到期、最早动作连败让位、两阶段迁移前排空、活旧主慢 I/O、Q1 未知提交与 `CANCELING`、双轨 009 历史混合恢复、Pin-only 保护、未知 `retentionOrderMillis=0` 维护器验证、Lance 真实插件 YAML 装配与本地维护预留接口验证）。
7. **`S010-PR7`（Java 11 千表混合背压与邮箱零 I/O 基准、三库升级实机与发行包验收）**：
   - 运行 1,000+ 表混合背压基准（带邮箱线程 JDBC/HTTP/存储直接调用计数器断言 `== 0`、Envelope/Controller 常驻 + JSON 体积 + 分配量三层预算、调和 P99 与 `pollTask` P99 `< 10 ms`）；
   - 执行 JDK 8 API 兼容校验、Derby/MySQL 5.7/PostgreSQL 新装与 `009 -> 010` 升级实测与 `EXPLAIN` 验证、`mvnw verify`（覆盖 RAT/Spotless/Checkstyle/全受影响模块回归）及 `dist` 发行包解压核验。

---

## Technical Context

- **Language / Runtime Baseline**: **Java 11** 为权威测试与验收环境；新增生产代码严格通过 Java 8 API 兼容检查（`--release 8` 或等效 API 门禁，严禁调用 JDK 9+ 标准库方法）；全仓遵守 ASF License 2.0、`dev/reformat`、Checkstyle 与 Apache RAT `0` 违例。
- **Storage & Database Matrix**: Derby、MySQL 5.7+、PostgreSQL 独立 `upgrade-unified-lifecycle-010.sql` + `init.sql` 对齐；三类互斥锁序杜绝跨库死锁；PostgreSQL 并发索引在事务块外执行。
- **External Compatibility**: Thrift IDL 0 改动；Dashboard 查询与取消接口 100% 兼容（路由收归非冻结 `DashboardServer` + `ProcessController`）；Prometheus 指标名与标签兼容；内部彻底零旧工厂包袱。
- **Explicit Scope Boundaries**: 浅层收口守恒——不重写控制面双版本快照/七态集合；**零改动**冻结的 20+2 个 P2 白名单类；Lance 本地维护仅预留 `LOCAL_AMS_MAINTENANCE` + `TableMaintainerProvider` 契约接口，不实现真实原生存储维护。

---

## Constitution Check

| 门禁项 | Phase 0 前评估 | Codex 审查修订后复核 |
| :--- | :---: | :--- |
| **单一调度权 + 零双重窗口 + 零旧壳包袱** | PASS | PASS（PR3 关闭生产维护准入、PR4 原子切流、PR5 完整删除全部 5 类旧壳/生产调用方/两份旧配置） |
| **单表严格串行 + 评估期通道契约 + 真实到期防饥饿** | PASS | PASS（`ExecutionRequirement` 进 PR1；`admitNewAction`/`publishOwnedPlan` 分离；规划许可去环；基于真实 `nextDueAtMs` 计算 `firstDueAtMs`） |
| **执行所有权、无死锁锁序与全链路原子持久化** | PASS | PASS（两阶段迁移前排空 + 真实线程退出 + DB/ZK `OwnerLiveness`；三类互斥锁序去环；远程 `PREPARED->DISPATCHING` + `CANCELING` 全路径 + 原子重试/水位事务；安全两阶段删表） |
| **冻结 20+2 P2 白名单零改动 + 8 维零污染隔离** | PASS | PASS（`MixedAndIcebergTableDescriptor` / `ServerTableDescriptor` / `TableController` 零 diff；`OptimizingProjectionPolicy` 覆盖全部 7 处写入与配额发布点） |
| **邮箱真零慢 I/O + 独立 010 DDL + Java 11 可重现验证** | PASS | PASS（卸载邮箱所有同步 DB/存储路径；独立 `upgrade-unified-lifecycle-010.sql`；`quickstart.md` 固化三库升级、发行包、JDK 8 API 与邮箱 I/O 计数门禁） |

---

## Project Structure & Refactoring Map (`S010-PR1` ~ `S010-PR7`)

| 演进单元 | 主要模块与改动 | 闭合的 Codex 发现与需求 |
| :--- | :--- | :--- |
| **`S010-PR1`** | 提前删除 2 份坏 Paimon SPI + AMS 重复 `ExecuteEngine`；`amoro-common`：`ExecutionMode`、`ExecutionRequirement`、`PinExclusionCapability`、`LocalMaintenanceSpec`、`LocalActionExecutionContext`、`TableActionPlan`、`TableMaintainerContext`（完整 Pin 视图）、`FormatLifecyclePlugin`、`ExecuteEngine`（`SubmitRecoveryCapability` / `SubmitProbeResult`）、`HttpRemoteSparkStandAloneSubmit`（发前校验/SQL 转义）、`ExternalTableMetadataSyncer.syncFenced`、`LocalExecutionEngine` 有界队列、`ExternalProcessIds` | `C-05`, `C-10`, `C-16`, `R-02`, `R-03`, `R-06`, `R-09`, `FR-003/004/007/010` |
| **`S010-PR2`** | 三库 `init.sql` + 独立 `upgrade-unified-lifecycle-010.sql`；`TableProcessMapper`（同口径 `listOptimizingProcessMeta*`、`selectNonTerminalProcesses`、`failed_terminal` GC）；`AmsOptimizingHistory`（零改 P2 类）；三类互斥锁序（`DefaultTableRuntimeStore.updateState`、`FencedTableTransaction` 去反向 bucket 读、`ExternalTableMetadataSyncerImpl.syncFenced`）；`DefaultTableProcessStore` `CANCELING` 流转；`ActionLaneStore` 单 owner 硬约束；`ProcessChannelResolver`（含 `UNRESOLVED`） | `C-04`, `C-06`, `C-09`, `C-11`, `C-18`, `C-22`, `R-02`, `R-11`, `R-13`, `FR-008/009/011/012` |
| **`S010-PR3`** | `AmoroManagementConf` 8 配置；`BoundedAsyncStagePools`（本地维护池 + 独立维护评估池）；邮箱同步 DB 卸载；`TableControlEnvelope` & `LifecycleCheckpoint`；`ActionArbiter`（`admitNewAction`/`publishOwnedPlan` + `ActionScheduleState` 防饥饿 + 去环优化需求）；`OptimizingProjectionPolicy`；`LocalMaintenanceExecutor`（两阶段迁移前排空 + 真实线程退出 + DB/ZK `OwnerLiveness`）；`AsyncExternalActionTracker`（预留、`PREPARED->DISPATCHING`、`CANCELING`、原子重试/水位）；通用恢复屏障 + 并行多遗留追踪 + 禁用插件纯追踪 + Pin-only 修复；两阶段安全删表 `prepareTableDrop`；`UnifiedProcessCancelService` + `DashboardServer`/`ProcessController`（零改 `TableController`）；同 PR 迁移 `TestAsyncExternalActionTracker`（生产维护准入关闭） | `C-01`–`C-03`, `C-06`–`C-17`, `C-19`, `C-23`, `R-01`, `R-12`, `R-14`, `FR-001`–`004/008`–`011` |
| **`S010-PR4`** | 抽取 `ExecuteEngineManager`；事务化 7 步 `FormatLifecyclePluginManager` + `lifecycle-plugins.yaml`；原生重写 `IcebergFormatLifecyclePlugin`、`PaimonFormatLifecyclePlugin`、升级 `LanceFormatLifecyclePlugin`；`TableRuntimeFactory.initializeLifecyclePlugins` 及同 PR 迁移全部直接调用方与测试（`DefaultTableRuntimeFactory`、`AmsEnvironment`、`TestControlPlaneProductionCutover`、`TestPaimonControlPlaneAdapters` 等）；原子生产切换停用 `ProcessService` 并开启统一控制面 + 五条件 `SelfOptimizingTableMetrics` | `C-19`, `C-20`, `R-04`, `R-05`, `R-07`, `R-08`, `R-10`, `FR-004`–`006/008` |
| **`S010-PR5`** | 全仓 5 类清单彻底清零（删除全部废弃定义、旧流程包装、生产引用、`prev-conf/` 与 `dist/` 两份旧 YAML、Javadoc 残留、纯旧壳测试）；`AbstractTableRuntime` 移除 `SupportProcessManagement` 并修复 NPE | `C-21`, `FR-005`–`007`, `SC-003` |
| **`S010-PR6`** | `amoro-ams` 新增 Lance `test` 依赖 + 完整 Java 11 混沌/恢复/防饥饿/隔离/多湖等价/Lance 闭环测试套件 | `R-10`, `SC-001`–`005`, `SC-007` |
| **`S010-PR7`** | 千表混合背压 + 邮箱 I/O 直接计数基准、三层内存/JSON/分配预算验证、JDK 8 API 检查、三库 init+升级+`EXPLAIN` 实测、`mvnw verify` 与 `dist` 发行包验收 | `C-23`, `R-13`–`R-15`, `SC-006`, `SC-007` |

---

## Key Risks & Mitigations

| 风险 | 影响 | 缓解策略 |
| :--- | :--- | :--- |
| **主动迁移两阶段排空在旧主失联或超时后迟到退出** | 若 Leader 无限等待会拖慢切换；若超时推进 epoch 后旧主线程 31s 退出且 JVM 持续健康心跳，新主可能永久 `DRAINING` | 排空确认绑定 `drain-timeout`（默认 30s）；超时后 Leader 推进 `transferBucket()`，且旧主线程 `finally` 退出后向新主递交绑定 `(tableId, processId, oldEpoch, ownerIncarnationId)` 的不可变退出凭据，由新主在当前 epoch 围栏事务中安全收敛释槽（绝不写旧业务状态）。 |
| **旧主超长破坏性本地维护 I/O 超过 30s 安全窗口** | 单靠固定 30s 租约窗口无法保证 HDFS/对象存储删除线程必然退出 | 区分可中断/有界 I/O 与不可证明停止的超长操作：结合 `localStartedAtMs`、合作取消与安全窗口门控，无法证明已停止时维持 `DRAINING` 占槽与 `ams_lifecycle_local_handoff_wait_tables` 告警，不牺牲零存储重叠换取盲目提速。 |
| **旧版 009 双轨升级表同时存在 `table_lifecycle=IDLE` 与多条外部维护记录** | 仅在无 checkpoint 时扫库会漏掉正在运行的远程 Spark 作业 | 首次挂载与分片接管无条件批量扫描 `selectNonTerminalProcesses` 与本地状态合并，激活并行遗留追踪屏障直至全部历史外部作业终结。 |
| **`AmsOptimizingHistory` 过滤谓词在三库上的执行计划差异** | 仅建 `(table_id, action_class, process_id)` 在多分支 `IN/OR` 下无法保证全局 `ORDER BY process_id DESC` | `upgrade-unified-lifecycle-010.sql` 结合 `(table_id, process_id)` 及 PostgreSQL 部分索引，并在 `PR2`/`PR7` 实测三库 `EXPLAIN` 与首页/深分页/COUNT 性能。 |
| **PR3/PR4 中间切片出现双调度或编译断裂** | 并发跑两套调度器违背单表串行；改公共接口不改测试导致中间切片红灯 | PR3 保持生产维护准入开关关闭，PR4 单一原子切换停旧启新；所有生产接口变更在同一 PR 内同步迁移直接调用方与测试，PR5 专注纯净清零。 |
