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

# Implementation Plan: Optimizing 全链路合流统一控制面、多格式零耦合解耦与百倍性能演进

**Branch**: `feat/ams-optimizing-control-plane`（基于 `feat/ams-scheduling-control-plane`） | **Date**: 2026-12-06 (Post-Review Revision) | **Spec**: [spec.md](./spec.md)

**Input**:
- 需求规范：[spec.md](./spec.md)（6 个 P1 用户故事、`FR-001`–`FR-014`、`SC-001`–`SC-007`）
- 隐式状态机审计与 TLA+ 证明：[optimizing-state-machine-audit-and-tla.md](./optimizing-state-machine-audit-and-tla.md)（5 套 TLA+ 规约经官方 TLC 在 Java 11 下全可达状态穷举：**`6,093,283`** 生成状态 / **`1,707,661`** 去重状态、**`30`** Safety + **`5`** Liveness、**`0`** 报错）
- Phase 0 调研决策：[research.md](./research.md)（`R-01`–`R-07`）
- Phase 1 数据模型与契约：[data-model.md](./data-model.md)、[contracts/optimizing-control-plane-contracts.md](./contracts/optimizing-control-plane-contracts.md)、[quickstart.md](./quickstart.md)

---

## Summary

承接 `008-ams-scheduling-control-plane` 已交付的 `PR-01` ~ `PR-07` 控制面底座，本计划以 **7 个高内聚、可独立编译与 Java 11 验证的演进单元（`PR-08` ~ `PR-14`）**，正式完成 **Optimizing 全链路生产合流切流、2,988 行巨石 `OptimizingQueue` 拆解退役、P1 湖格式“默认拒绝”零耦合解耦、Lance 独立一等公民骨架模块、7 项实锤并发漏洞与毒丸超时活锁清零、CWE-409/502 载荷解码安全加固、以及 100x 级性能/IO/堆内存跃升**：

1. **`PR-08`（`amoro-common` 公共模型复用/上提与 P1 解耦 SPI 补齐）**：
   - 将 AMS 摘要调用方统一迁移至既有的 `amoro-common` `TaskMetricsSummary`（避免再造重复 `MetricsSummary`）；
   - 向已在 `amoro-common` 的 `FormatPendingInput`、`TaskProperties`、`Action` 补充 `FormatPendingInput.EMPTY`（及摘要拆解访问器）、`TaskProperties.PARTITION_DISPLAY`、`Action.SYSTEM`；
   - 将无实质格式依赖的 `TableProperties`（解耦全部 12 处 `org.apache.iceberg.TableProperties.*` 引用）、`MetaTableProperties`、`HiveTableProperties`、`RenewableBlocker`、`CompatiblePropertyUtil` 上提至 `amoro-common`；
   - 新增 `TaskRecoveryCodecProvider`（含反序列化安全白名单声明）与 `TableMaintainerProvider` SPI；扩展 `TableMaintainerContext.getPinnedVersionIds()` 与 `FormatLifecyclePlugin` 默认能力方法（`supportsRecoveryCommitReplay`、`supportsReplanOnRecovery`、`supportsReadOnlyFullReconciliation`、`initializeServerRuntime`）。
2. **`PR-09`（P1 湖格式实现全量归位 + `amoro-format-lance` 骨架模块 + 默认拒绝架构守门锁死）**：
   - 迁入 `amoro-format-iceberg`：`KeyedTableCommit`、`UnKeyedTableCommit`（核心）、`IcebergTableUtil`、`IcebergProcessFactory` 及 5 个 Iceberg 维护过程、`TableConfigurations.isValidDataExpirationField`，并补齐 Iceberg/Mixed Snapshot Summary 写入 `amoro.commit-token`/`amoro.process-id` 以启用生产级 `CommitPublicationProbe`；
   - 迁入 `amoro-format-mixed/amoro-mixed-hive`：`HiveCommitSyncProcess`、`HiveLocationUtil`、Mixed-Hive 提交/规划钩子；
   - 迁入 `amoro-format-paimon`：`PaimonMaintainProcessFactory` 及 3 个 Paimon 维护过程（清理 2 个失效 `META-INF/services`）；
   - 注册各格式 `TaskRecoveryCodecProvider` 与 `TableMaintainerProvider`，并清理 `DefaultTableRuntime`、`TableSummaryMetrics`、`OverviewManager`、`AmsOptimizingHistory`、`DefaultTableManager`、`DefaultTableService`、`RuntimeHandlerChain`、`TaskFilesPersistence`、`PeriodicTableScheduler`、`AmoroServiceContainer` 全部残余格式耦合；
   - 清理根目录遗留未纳管 `amoro-format-lance/target/` 并正式创建独立轻量模块 `amoro-format-lance` 纳入根 `pom.xml`；
   - 落地“默认拒绝 + 来源 JAR `CodeSource`”架构守门测试 `ControlPlaneFormatDecouplingArchitectureTest`（锁死冻结的 20 类 P2 白名单，严禁扩增）。
3. **`PR-10`（统一锁序围栏持久层、三库增量 DDL、安全流式解码与零开销 IO/缓存底座）**：
   - 同步更新 `ams-{mysql,postgres,derby}-init.sql` 与增量升级脚本 `upgrade-control-plane-1.0.x.sql`：新增 `table_blocker(expiration_time)` 索引（PostgreSQL 升级脚本用 `CONCURRENTLY IF NOT EXISTS`）以及 `task_runtime(attempt_id BIGINT NOT NULL DEFAULT 0, timeout_retry_count INT NOT NULL DEFAULT 0)`；
   - 在 `TableRuntimeMapper` 落地便携锁行 `lockTableRuntimeAtEpoch`，在 `OptimizingProcessMapper` 落地全部 **6 条**对齐真实列名（`optimizer_token`/`retry_num`/`rewrite_output`/`metrics_summary`/`properties`/`fail_reason`）的围栏更新 SQL（含 `failTimedOutTaskFenced` 与单条批量 `cancelUnfinishedTasksFenced`）；
   - 将 `TableTransitions.STATE_KEY` 升为 `public` 并加入 `DefaultTableRuntimeStore.PROTECTED_STATE_KEYS`；为 `updateTableConfig()` 增加深相等短路；缓存已解析不可变 `TableConfiguration`/`OptimizingState`；
   - 将 `DataSourceFactory` 切换为 `testWhileIdle=true`（复用 JDBC `Connection.isValid(2)`），并为 `table_blocker` 加 1–2s 短 TTL 内存缓存；
   - 将 `OptimizingPayloadCodec` 升级为 `BoundedCountingInputStream`（防 CWE-409 Zip Bomb）+ `GZIPInputStream` + `AllowlistObjectInputStream`（`resolveClass` 白名单防 CWE-502 RCE，兼顾 JDK 8/11 兼容），同时消除恢复 3× 解压峰值。
4. **`PR-11`（拆解 `OptimizingQueue` 为 6 个单一职责控制面组件）**：
   - 增量扩展既有 `TableControlEnvelope`（复用 `specGeneration`，单表 `≤ 384 B`）并在 `table_lifecycle` 持久化 `cancelRequested`；
   - 落地 `OptimizingStatusProjector`（3 参数单向只读投影）、节点全局 `PlanningAdmissionCoordinator` + `PlanningMemoryBudget`（`planningTables` 世代条件 CAS 移除）、双层 `ReadyProcessRing`（`eligible`/`overflow` + 内置标量堆 + 自定义 `SorterFactory` 世代缓存 + $O(1)$ `ProcessIndex` + 严格锁内复核的 64 位 `dispatchGen`）、`ManagedOptimizingProcess` + `QuotaLedger`（`afterCommit` 精确配额、独立 `maxTimeoutRetryCount`、部分提交、任务终结释载荷）、`OptimizingRecoveryCoordinator` + `OwnerReconciler`（含存量 `attempt_id` 幂等回填）、以及 `OptimizingGroupCoordinator` 门面。
5. **`PR-12`（生产主链路彻底切流与巨石 `OptimizingQueue` 正式退役）**：
   - 在 `AmoroServiceContainer`、`DefaultTableService`、`DefaultOptimizingService`、`ProcessService` 中正式接线启用 `SingleFlightMailBoxScheduler`、`TableControlEnvelope`、`ConfigProfilePool`、`TableLifecycleController`、双层 `ReadyProcessRing`、`FencedCommitCoordinator`、`VersionPinStore`、`AsyncExternalActionTracker` 与 `ServiceLoader<FormatLifecyclePlugin>`；
   - 移除组级公平 `dispatchLock`（BUG-02）与 `OptimizingCommitGuard` 持 DB 连接跨远端提交；删除 2,988 行 `OptimizingQueue.java` 与 `TableProcessExecutor` 阻塞 `Thread.sleep` 旧路径；修复改组指标错注旧组（BUG-07）与 `completeProcess` 提前置空内存句柄（BUG-03）。
6. **`PR-13`（7 项缺陷混沌回归、反序列化安全、存量三库升级验证与全契约兼容验收）**：
   - 在 Java 11 下构建 `TestOptimizingUnificationChaosRegression`（覆盖 BUG-01~07、毒丸超时收敛、脱离重挂重叠规划与 MVCC 失权写拦截）、`TestOptimizingPayloadCodecSecurity`（Zip Bomb 与非白名单类拦截）、`TestOptimizingRecoveryCoordinator`（含存量 `attempt_id` 回填与三库恢复）、Thrift RPC 零破坏回归、`OptimizingStatus` 投影一致性测试及第三方 `ProcessFactory` 桥接回归测试。
7. **`PR-14`（Java 11 百倍性能 / IO / 堆内存基准、本地全量单元回归、Docker MySQL 5.7 + 真实 Paimon 端到端实测与汇报）**：
   - 执行全受影响模块的本地 Java 11 单元测试回归；
   - 运行 `TestOptimizingThroughputAndMemoryBudgetBenchmark` 与 `TestControlPlaneHundredThousandTableScale`，量化验收 `SC-004` ~ `SC-006`，同步维持 5 套 TLA+ 规约 0 报错；
   - 启动本地 Docker `mysql:5.7` 部署实库（验证 `ams-mysql-init.sql` 与增量升级脚本在 MySQL 5.7 下零语法兼容问题），本地启动真实 AMS 与 `StandaloneOptimizer`，创建并写入真实 Apache Paimon 表触发完整自优化合并，全程观测状态机流转、校验性能与数据准确性，并交付完整测试报告（`e2e-mysql57-paimon-test-report.md`）。

---

## Technical Context

- **Language / Runtime Baseline**: **Java 11**（本地验证实测 `JDK 11.0.28` + Maven `3.9+`）为全部单元测试、集成测试、架构守门、混沌回归、性能基准与 TLA+ (TLC) 验收的权威运行环境；因根 `pom.xml` 当前设置 `<maven.compiler.source>8</maven.compiler.source>` / `<maven.compiler.target>8</maven.compiler.target>`，新增 Java 代码严守 JDK 8 标准库 API 兼容（如采用 `ObjectInputStream.resolveClass` 而非 JDK 9 `ObjectInputFilter`），严格执行 ASF Header、`dev/reformat` 与 `checkstyle:check` 0 违例。
- **Storage & Database Matrix**: Derby（单测内存库）、MySQL、PostgreSQL 全量对齐初始化与升级脚本；任务围栏统一采用“先锁 `table_runtime(table_id, shard_epoch)` 再更新 `task_runtime`”的单锁序便携协议，杜绝跨库 MVCC 穿透与死锁。
- **External Compatibility**: Thrift IDL（`amoro_optimizing_service.thrift`）0 修改；Web Dashboard / REST API / Prometheus 指标 0 破坏；第三方 `ProcessFactory` 经 `LegacyProcessFactoryBridge` 0 改动运行。
- **Formal Verification Gate**: [verify-optimizing-tla.sh](./tla/verify-optimizing-tla.sh)（带 `tla2tools.jar v1.8.0` SHA-256 校验，覆盖 009 加固 2 套 + 008 既有 3 套共 5 套模型，**`6,093,283`** 生成状态 / **`1,707,661`** 去重状态，**`30` Safety + `5` Liveness**，0 报错）。
- **Explicit Scope Boundaries**:
  - **P1 默认拒绝清空**：除冻结的 20 类 P2 白名单外，管理服务全部主代码零湖格式依赖 + 来源 JAR `CodeSource` 架构守门。
  - **P2 明确豁免**：13 个 REST Catalog/InternalTable 类 + 7 个 Dashboard Descriptor/Controller 类登记于冻结白名单，待下一阶段清空后移除 `amoro-ams/pom.xml` 全部 `amoro-format-*` 编译依赖并启用 Maven Enforcer `bannedDependencies`。
  - **Lance 定位**：独立轻量 `amoro-format-lance` 模块骨架 + 一等公民 SPI 与契约套件（不实现真实 Lance 引擎读写）。

---

## Constitution Check

*GATE: Evaluated before Phase 0 research and re-evaluated after Phase 1 design & adversarial review pass.*

| 门禁项 | Phase 0 前评估 | Phase 1 盲审修订后复核 |
| :--- | :---: | :--- |
| **彻底合流并退役巨石 `OptimizingQueue`**（拒绝双轨并存与复杂度搬家） | PASS | PASS（`PR-11`/`PR-12` 拆解为 6 个正交单职责单元并删除旧 `OptimizingQueue`，消除 `OptimizingStatus` 双真相与 15+ 隐式标志） |
| **P1 默认拒绝零格式依赖 + 冻结 P2 白名单 + 终态零编译依赖蓝图** | PASS | PASS（`contracts/` 第四节升级为全量扫描 `org.apache.amoro.server..` 减去 20 类冻结白名单，并按来源 JAR `CodeSource` 拦截 split-package 绕过） |
| **跨库并发正确性与反序列化安全** | PASS | PASS（采用单锁序 `lockTableRuntimeAtEpoch` 消除 MVCC 穿透与 ABBA 死锁；64 位 `attempt_id` 回填保证平滑升级；流式解码增设 CWE-409 字节上限与 CWE-502 `resolveClass` 白名单） |
| **TLA+ 数学验证先于编码，零空真不变式** | PASS | PASS（5 套加固模型经 TLC 穷举 `6,093,283` 状态 / `1,707,661` 去重态 0 报错；全部 30 Safety + 5 Liveness 映射至具体代码与 SQL 原语） |
| **Java 11 验收与单测基线 + 百倍性能/IO/内存可量化验证** | PASS | PASS（`quickstart.md` 固化全部 Java 11 可执行验证命令与量化门槛表） |

---

## Project Structure & Module Dependency Blueprint

### Documentation (this feature)

```text
specs/009-optimizing-control-plane-unification/
├── spec.md                                              # 业务需求与量化验收规范 (FR-001~014, SC-001~007)
├── checklists/
│   └── requirements.md                                  # 规范质量校验清单 (盲审修订 2 轮全部通过)
├── optimizing-state-machine-audit-and-tla.md            # 全量隐式状态机审计、7 项实锤缺陷与 5 套 TLA+ 证明报告
├── tla/
│   ├── OptimizingTaskLifecycleAndQuota.tla / .cfg       # 009 任务生命周期/配额/双重试/围栏/异步取消 (1,678,229 去重态, 0 错)
│   ├── PlanningAdmissionAndPayloadBudget.tla / .cfg     # 009 全局单飞规划/脱离重挂重叠/内存预算/双阶段唤醒 (16,143 去重态, 0 错)
│   └── verify-optimizing-tla.sh                         # Java 11 一键校验 009+008 全部 5 套模型脚本 (含 SHA-256)
├── research.md                                          # Phase 0 架构决策 R-01 ~ R-07
├── data-model.md                                        # Phase 1 核心实体、信封布局、单向投影与三库增量 DDL
├── contracts/
│   └── optimizing-control-plane-contracts.md            # Phase 1 SPI、安全解码、6 条围栏 SQL、外部兼容与默认拒绝架构守门
├── quickstart.md                                        # Phase 1 Java 11 端到端验证与基准验收操作手册
└── plan.md                                              # 本文件: 总体架构规划与 PR-08 ~ PR-14 演进编排
```

### Target Module Dependency Direction (End-State Blueprint)

```text
amoro-format-iceberg  ──┐
amoro-format-mixed    ──┼──► amoro-common (SPI + 无格式核心模型) ◄── amoro-ams (P1 默认拒绝零耦合 -> 终态 pom 零格式编译依赖)
amoro-format-paimon   ──┤                                                 ▲
amoro-format-lance    ──┘   (独立骨架模块 + 一等公民契约套件)              │ (dist/ 仅在运行时打包加载各 format 插件)
```

### Key Code Refactoring Map (`PR-08` ~ `PR-14`)

| 演进单元 | 主要模块与文件变化 | 对应需求与缺陷清零 |
| :--- | :--- | :--- |
| **`PR-08`** | `amoro-common`: 复用 `TaskMetricsSummary`；向 `FormatPendingInput`/`TaskProperties`/`Action` 补齐常量；上提 `TableProperties`（去 12 处 Iceberg 依赖）、`MetaTableProperties`、`HiveTableProperties`、`RenewableBlocker`、`CompatiblePropertyUtil`；新增 `TaskRecoveryCodecProvider`、`TableMaintainerProvider`；扩展 `TableMaintainerContext.getPinnedVersionIds()` 与 `FormatLifecyclePlugin` | `FR-010`, `FR-013` |
| **`PR-09`** | `amoro-format-{iceberg,mixed,paimon}` 迁入 P1 提交/规划/维护/恢复编解码实现并补齐 Iceberg/Mixed 提交戳记；清理遗留目录并创建 `amoro-format-lance` 骨架模块；清理 `amoro-ams` 全部非 P2 耦合类（含 `DefaultTableRuntime`、`TableSummaryMetrics`、`OverviewManager`、`AmsOptimizingHistory` 等）；落地默认拒绝 `CodeSource` 架构守门测试 | `FR-010`, `FR-011`, `SC-003` |
| **`PR-10`** | `amoro-ams`: 三库初始化与升级 DDL (`idx_blocker_expiration`, `attempt_id BIGINT`, `timeout_retry_count INT`)；`TableRuntimeMapper.lockTableRuntimeAtEpoch` + `OptimizingProcessMapper` 6 条围栏 SQL；`TableTransitions.STATE_KEY` 升 `public` 并入保护键；配置相等短路与不可变缓存；`DataSourceFactory` `testWhileIdle`；`OptimizingPayloadCodec` 流式限长 + `resolveClass` 白名单 | `FR-006`, `FR-012`, `BUG-04`, `BUG-07` |
| **`PR-11`** | `amoro-ams/server/controlplane/optimizing/`: 落地 `OptimizingGroupCoordinator`、节点全局 `PlanningAdmissionCoordinator` + `PlanningMemoryBudget`、双层 `ReadyProcessRing`（`eligible`/`overflow` + `ProcessIndex` + 锁内复核 64 位 `dispatchGen`）、`ManagedOptimizingProcess` + `QuotaLedger`、`OptimizingRecoveryCoordinator`（含 `attempt_id` 回填）+ `OwnerReconciler`、`OptimizingStatusProjector` | `FR-002`, `FR-003`, `FR-004`, `FR-005`, `FR-007`, `FR-009`, `BUG-01`, `BUG-05`, `BUG-06` |
| **`PR-12`** | `amoro-ams`: `AmoroServiceContainer`、`DefaultTableService`、`DefaultOptimizingService`、`ProcessService` 正式接入控制面内核、生产 `VersionPinStore` 与 `FormatLifecyclePlugin`；移除公平 `dispatchLock` 与 `OptimizingCommitGuard` 持锁提交；删除 `OptimizingQueue.java` 与 `TableProcessExecutor` 阻塞轮询 | `FR-001`, `FR-008`, `SC-002`, `BUG-02`, `BUG-03`, `BUG-07` |
| **`PR-13`** | `amoro-ams` + `amoro-format-*`: Java 11 混沌回归（BUG-01~07 + 毒丸超时 + MVCC 围栏）、CWE-409/502 解码安全测试、三库存量平滑恢复与 `attempt_id` 回填验证、Thrift/REST/Metrics 兼容验收与第三方 `ProcessFactory` 桥接测试 | `FR-013`, `FR-014`, `SC-002`, `SC-007` |
| **`PR-14`** | `amoro-ams`: Java 11 100k 表性能/IO/内存预算基准门禁测试与 5 套 TLA+ 回归验收报告 | `FR-012`, `FR-014`, `SC-001`, `SC-004`, `SC-005`, `SC-006` |

---

## Key Risks & Mitigations

| 风险 | 影响 | 缓解策略 |
| :--- | :--- | :--- |
| **`PR-12` 生产切流牵涉面广（`AmoroServiceContainer` + `DefaultTableService` + `DefaultOptimizingService`）** | 既有 AMS 集成测试大量直接构造 `DefaultOptimizingService` 或访问 `DefaultTableRuntime` 内部字段 | `PR-11` 先以独立新协调器单测全绿并保持 `DefaultTableRuntime` 对外只读投影签名兼容；`PR-12` 切流后逐模块跑通既有 AMS 全套测试，禁止留死代码或假桥接。 |
| **Iceberg/Mixed 历史快照缺乏 `amoro.commit-token` 戳记** | 升级瞬间恰好在途的旧版 Iceberg `COMMITTING` 作业无法凭新戳记探测 | `IcebergCommitPublicationProbe` 对升级前无戳记的老在途提交回退至既有 `amoro.process-id` / 安全回退策略，仅对新版带戳记提交启用全自动重放收敛。 |
| **存量百万行 `task_runtime` 增量加列及在途 `attempt_id` 兼容** | 升级瞬间老在途任务 `attempt_id=0` 可能导致 `ack`/`complete` 误拒 | `attempt_id BIGINT NOT NULL DEFAULT 0` 与 `timeout_retry_count INT NOT NULL DEFAULT 0` 均支持主流库元数据秒级加列，且 `OptimizingRecoveryCoordinator` 接管非终态任务前强制执行幂等 `MAX` 回填后再接流量。 |
| **自定义 `SorterFactory` 在高并发下成为排序瓶颈** | 第三方任意 `Comparator` 无法直接融入标量增量堆 | `ReadyProcessRing` 为自定义 `SorterFactory` 维护按调度/配额变化世代失效的缓存排序视图，避免每次 `pollTask` 重排。 |
| **有界内存预算配置过小导致高文件数表频繁降级重扫** | 增加规划期对象存储扫描次数 | 预算默认取 JVM 最大堆合理比例（如 `15%` 可配），并暴露预算命中率、降级次数与当前占用的 Prometheus 指标便于运维按集群调优。 |
