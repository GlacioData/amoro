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

# Implementation Plan: 面向十万级多格式湖仓表的声明式统一调度控制面与状态机重塑

**Branch**: `feat/ams-scheduling-control-plane` | **Date**: 2026-12-06 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `specs/008-ams-scheduling-control-plane/spec.md`, backed by [control-plane-model-and-tla.md](./control-plane-model-and-tla.md) and three TLC-verified next-gen TLA+ models (`75,055` states generated, `13,289` distinct reachable states, `0` errors).

---

## Summary

围绕“**100,000+ 湖仓表高吞吐调和**、**零幽灵提交/零脑裂/零死锁的形式化正确性**、以及 **Apache Iceberg / Apache Paimon / Mixed-Format / Apache Hudi / Lance 全格式零泄漏统一抽象**”三大北极星目标，在 `feat/ams-scheduling-control-plane` 分支上以 **7 个高内聚、可独立编译验证与独立审查的本地 PR 单元（`PR-01` ~ `PR-07`）** 完整落地 Route A 声明式控制面重构：

1. **`PR-01`（`amoro-common` 声明式控制面契约与多格式统一 SPI 底座）**：建立 `Controller` / `Transition` / `TransitionResult` / `TerminalState` / `Either` 控制面原语与 `FormatLifecyclePlugin`（覆盖 `REWRITE_DATA`、`BUILD_INDEX`、`EXPIRE_VERSIONS`、`RECLAIM_STORAGE`、`SYNC_METADATA` 五类动作、`ActionUrgency`、`CapabilityTag`、`VersionPin`、`CommitReceipt`、`CommitPublicationProbe`、`ActionConflictPolicy`），并提供 `LegacyProcessFactoryBridge` 保持全部既有格式插件零编译中断。
2. **`PR-02`（`amoro-ams` 持久化双元 CAS 层、三库零停机迁移与 `AfterCommit` 事务屏障）**：补齐 MySQL / PostgreSQL / Derby 增量 DDL（`table_runtime(state_version, shard_epoch, idx_bucket_id)`、`bucket_shard_epoch`、`table_process(state_version, action_class, idx_table_status)`、`resource(resource_status, provision_deadline_ts)`）；为 `NestedSqlSession` 引入 `afterCommit`/`afterRollback` 顶层提交屏障根除内存-DB 撕裂（TLA-02）；落地 `VersionedTableControlStore`、`VersionPinStore`、`CommitReceiptStore`；修复 `TableBlocker.setPrevBlockerId` 与单事务串行防冲突（TLA-05），并根治 `DefaultTableProcessStore` 的 `maxRetryTime=0` 构造错位、无 CAS 覆盖、非 `volatile` 读与 `ProcessDataExpiringExecutor` 误删活跃记录（TLA-12）。
3. **`PR-03`（`amoro-ams` 十万表极简常驻信封与 O(1) 单飞调和邮箱引擎）**：实现定长标量 `TableControlEnvelope`（$\le 512\text{ B/表}$，配套 `ConfigProfilePool` 享元池将十万表常驻压至 `<64MB`）、每表至多 1 槽的 `SingleFlightMailBoxScheduler`（3 态原子邮箱 + `dirtyWakeup` 零漏唤醒 + 斐波那契退避抖动 + 冷表启动打散）、有界异步执行池（`EvalPlanPool`、`CommitProbePool`、`AsyncExternalPoller`，彻底消灭 `TableProcessExecutor` 阻塞 `Thread.sleep(5000)` 饥饿与瞬时 `UNKNOWN` 丢句柄，根除 TLA-06 & TLA-13），并在过渡期修复 `PeriodicTableScheduler` 身份校验防止切桶饥饿。
4. **`PR-04`（`amoro-ams` 统一声明式状态机、`ReadyProcessRing` 与全格式受栅栏提交协议）**：以纯状态机 `TableLifecycleController` + `ToIdle/ToEvaluating/ToPlanning/ToExecuting/ToCommitting/ToReconcilingCommit/ToDraining` 接管表全生命周期，根除 `DefaultTableRuntime.dispose()` `L2 -> L1` ABBA 死锁；落地 `ActionArbiter`（统一执行冲突矩阵、紧迫度仲裁、`VersionPin` 保护与 `TableBlocker` 双向栅栏）；落地按 `(groupName, capabilityTag)` 分区的 $O(\log K_{\text{ready}})$ `ReadyProcessRing` 与先落库 CAS 后出队的原子 `pollTask`（根除 TLA-04 与 `3s` 锁空等，清理 `PartialCommit` 并发竞态）；落地全格式 `FencedCommitCoordinator`（根除幽灵提交 TLA-01、`hasCommitted` 畸形行 TLA-03 与 `+pid` 永久死锁 TLA-07）；统一控制台取消与统计分类隔离。
5. **`PR-05`（`amoro-ams` 可自愈 HA 租约、分片世代强隔离与两阶段执行资源状态机）**：移除 `DataBaseHighAvailabilityContainer.leadershipRevoked` 永久自杀门闩并解耦节点心跳上报（根除 TLA-09 & TLA-11）；以 `EpochShardCoordinator` 替代非原子多节点写并修复 `syncBucketTables` 空分片早退双主漏洞（根除 TLA-08）；区分 `TABLE_DROPPED` 与 `SHARD_MIGRATED` 实现无损脱离/领养（根除 TLA-14）并为每个分片归属节点独立开启任务超时检测；落地 `TwoPhaseResourceManager`（`PROVISIONING -> AUTHENTICATED -> DRAINING -> RELEASED` 杜绝容器风暴、支持一键释放未认证卡死容器、主动释放同步驱逐授权）与切主心跳水合（根除 TLA-10）。
6. **`PR-06`（Iceberg / Mixed / Paimon 薄层契约适配 — 零改动既有 Compaction 内核）**：严格遵循 `DR-001`，**绝不修改** Iceberg、Mixed 与 Paimon 既有的具体 Compaction / Rewrite 规划与执行内核算法（文件重写、分桶恢复、DV 维护、小文件筛选等原样复用）；格式模块侧仅新增极薄的适配桥接类对接 `FormatLifecyclePlugin`（委托既有 `ProcessFactory` / Planner / Committer）、封装只读 `CommitPublicationProbe`（Iceberg 读快照 summary `amoro.process-id`；Paimon 委托既有 `PaimonPrimaryKeyCommitGuard` / `PaimonFixedBucketCommitGuard` 只读探测接口使悬空 `IN_FLIGHT` 存证确定性收敛），并让快照过期维护入口消费持久化 `minPinnedVersion` 下界（根除 TLA-15 NPE 与校验链截断）。
7. **`PR-07`（Lance 格式接入契约套件、十万表压测与 15 项混沌验证门禁）**：在 `amoro-common` / `amoro-ams` 提供面向 `amoro-format-lance` 的完整契约测试套件（验证 Fragment Compaction vs `GPU_VECTOR` 向量索引冲突串行、能力标签路由、Dataset Manifest Version Pinning 与 Transaction UUID `PublicationProbe`），构建十万表常驻内存/派发 P99 基准测试与针对全部 `TLA-01 ~ TLA-15` 的自动化故障注入混沌回归套件。

---

## Technical Context

- **Language / Build Baseline**: Java 8 源码兼容目标；本地编译与测试运行于 JDK 11（`/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home`）+ Maven `3.9.11`（`-o -B -ntp -Pskip-dashboard-build`），严格执行 `spotless:apply`（google-java-format 1.7）与 `checkstyle:check`（0 违例）。
- **Core Runtime Dependencies**: 复用仓库既有 MyBatis 3.5.15、Javalin、Shaded Thrift、Shaded Guava 32、Shaded Jackson 2、Derby（单测内存库）/ MySQL / PostgreSQL、Apache Iceberg 1.6.1、Apache Paimon 1.4.2、JUnit 5 + Mockito（JDK 11 下挂载 `byte-buddy-agent`）；**零新增外部第三方运行依赖**。
- **Wire & Persistence Compatibility**:
  - Thrift IDL (`amoro_optimizing_service.thrift`) **0 破坏性修改**（利用既有 `properties`/`summary` map 透传 `amoro.task.capability`、`amoro.optimizer.capabilities`、`amoro.task.action-class`）；
  - RDBMS DDL 采用纯增量 Expand-Contract 方案（`DEFAULT 0` / `DEFAULT 'AUTHENTICATED'` / `NULL` 懒映射），覆盖 MySQL、PostgreSQL、Derby；
  - `amoro-optimizer` 与 `amoro-web` **0 强制修改**（存量 Optimizer 无感知接入，新 Optimizer 可选声明能力标签）。
- **Formal Verification Gate**: 每次核心状态机或分片/仲裁协议变更，必须同步维持 `specs/008-ams-scheduling-control-plane/tla/verify-nextgen-tla.sh` 通过官方 `tlc2.TLC` 全状态穷举验证（0 Safety / 0 Deadlock / 0 Liveness 违例）。
- **Performance Targets**:
  - `100,000` 空闲受管表控制信封 + 邮箱槽位常驻堆内存 $\le 64\text{ MB}$（单表 $\le 512\text{ B}$）；
  - `100,000` 表负载下 `pollTask` P99 响应 $< 50\text{ ms}$（$O(\log K_{\text{ready}})$），调和线程池 `Thread.sleep` 阻塞线程数 $= 0$；
  - `0` 幽灵提交、`0` 双主脑裂提交、`0` 内存-DB 撕裂、`0` ABBA 死锁。

---

## Constitution Check

*GATE: Evaluated before Phase 0 research and re-evaluated after Phase 1 design (`research.md`, `data-model.md`, `contracts/`).*

仓库未设 `.specify/memory/constitution.md`，以项目根目录 [AGENTS.md](../../AGENTS.md)、`amoro-codex-dispatch` 工程治理铁律及 [spec.md](./spec.md) 硬性边界作为强制门禁：

| 门禁项 | Phase 0 前评估 | Phase 1 设计后复核 |
| :--- | :---: | :---: |
| **零格式泄漏依赖方向**：`amoro-format-* -> amoro-common <- amoro-ams`，`amoro-ams` 严禁引入 Iceberg/Paimon/Lance 私有类 | PASS | PASS（`contracts/` 全部格式扩展通过 `amoro-common` `FormatLifecyclePlugin` SPI 与 `ServiceLoader` 接入，`PR-06` 同时清除 `amoro-ams` 中遗留的格式硬编码） |
| **Thrift 与存量升级零破坏**：不改 Thrift IDL 字段号，DB 演进纯增量带安全默认值，支持旧版 Optimizer 滚动共存 | PASS | PASS（`contracts/` 第三节验证零 IDL 变更；`data-model.md` 第三/七节所有新增列均具安全默认值且三库对齐） |
| **TLA+ 形式化不变量一一落地**：全部 13 条 Safety 不变式与 1 条 Temporal Liveness 定理均有明确代码级强制原语 | PASS | PASS（`data-model.md` 与 `contracts/` 将 `afterCommit`、`shard_epoch`/`state_version` CAS、`CommitReceipt` + `PublicationProbe`、`VersionPin` 与 `bucket_shard_epoch` 完整映射） |
| **100k 表内存与复杂度硬约束**：避免在常驻信封引入重型对象或 $O(N)$ 全表扫描 | PASS | PASS（`TableControlEnvelope <= 512B` + `ConfigProfilePool` 享元 + `idx_bucket_id` 索引 + $O(\log K_{\text{ready}})$ `ReadyProcessRing`） |
| **工作区安全、薄适配红线、逐步本地提交与异构红蓝对抗**：禁止污染主工作区、零改动既有 Iceberg/Paimon Compaction 核心算法（`DR-001`）、每步验证闭环后强制立即本地提交至 `feat/ams-scheduling-control-plane`（`DR-002`）、ASF Header + Spotless + Checkstyle + 跨模型盲审 | PASS | PASS（`plan.md` 与 `contracts/` 已明确锁定 `PR-06` 仅含薄层适配器白名单及 `PR-01 ~ PR-07` 逐步强制本地 `git commit` 门禁） |

---

## Project Structure

### Documentation (this feature)

```text
specs/008-ams-scheduling-control-plane/
├── spec.md                                              # 业务需求与量化验收规范 (16/16 通过)
├── control-plane-model-and-tla.md                       # 十万表调度机代数与三套新 TLA+ 数学模型总览
├── checklists/
│   └── requirements.md                                  # 规范质量门禁清单
├── tla/
│   ├── NextGenReconcileKernel.tla / .cfg                # 单飞邮箱 + 双元 CAS + 提交存证规约 (274 态, 0 错)
│   ├── NextGenMultiFormatCoordinator.tla / .cfg         # Iceberg/Paimon/Lance 冲突矩阵与版本钉住 (5,664 态, 0 错)
│   ├── NextGenShardedScaleScheduler.tla / .cfg          # 世代分片 + 自愈租约 + 两阶段资源 (7,351 态, 0 错)
│   └── verify-nextgen-tla.sh                            # 官方 TLC 一键穷举检验脚本
├── research.md                                          # Phase 0 源码级架构调研与 R-01 ~ R-08 决策
├── data-model.md                                        # Phase 1 权威实体、信封内存布局与状态转移模型
├── contracts/
│   └── control-plane-spi-and-persistence-contracts.md   # Phase 1 SPI、DDL/CAS SQL、Thrift 与 REST 契约
├── plan.md                                              # 本文件: 总体架构规划、目录蓝图与 7-PR 路由编排
├── quickstart.md                                        # Phase 1 端到端验证、压测与混沌验收操作指南
└── tasks.md                                             # Phase 2 细粒度任务清单 (由后续 /speckit-tasks 生成)
```

### Source Code Blueprint (Multi-Module Clean Separation)

```text
amoro-common/src/main/java/org/apache/amoro/
├── controlplane/                                        # [PR-01] 声明式控制面纯契约层 (零重依赖)
│   ├── Controller.java
│   ├── Transition.java
│   ├── TransitionResult.java
│   ├── TerminalState.java
│   ├── ControlFailure.java
│   ├── Either.java
│   └── spi/
│       ├── TableActionClass.java                        # REWRITE_DATA / BUILD_INDEX / EXPIRE_VERSIONS / RECLAIM_STORAGE / SYNC_METADATA
│       ├── ActionUrgency.java                           # EMERGENCY > CRITICAL_BLOCKER > REWRITE > INDEX > NORMAL_MAINTENANCE > LOW_GC
│       ├── CapabilityTag.java                           # cpu-general / high-mem / rocksdb-disk / gpu-vector / simd-native
│       ├── VersionPin.java
│       ├── CommitReceipt.java                           # EMPTY / IN_FLIGHT / COMMITTED / SEALED
│       ├── CommitPublicationProbe.java                  # PUBLISHED / NOT_PUBLISHED / INDETERMINATE
│       ├── ActionConflictPolicy.java
│       ├── ActionDescriptor.java
│       ├── TableActionEvaluation.java
│       ├── TableActionPlan.java
│       ├── FormatLifecyclePlugin.java                   # 统一多格式 SPI (Iceberg / Paimon / Mixed / Hudi / Lance)
│       └── LegacyProcessFactoryBridge.java              # 既有 ProcessFactory 无缝向后兼容桥接器
└── optimizing/
    └── TaskProperties.java                              # [PR-01] 新增 CAPABILITY_TAG / ACTION_CLASS 透传常量

amoro-ams/
├── src/main/resources/{mysql,postgres,derby}/           # [PR-02] 三库增量 DDL (init + upgrade)
│   ├── ams-{mysql,postgres,derby}-init.sql
│   └── upgrade-control-plane-1.0.x.sql
└── src/main/java/org/apache/amoro/server/
    ├── persistence/
    │   ├── NestedSqlSession.java                        # [PR-02] 新增 afterCommit / afterRollback 顶层事务屏障
    │   ├── BucketShardEpochMeta.java                    # [PR-02] 单桶权威世代实体
    │   └── mapper/
    │       ├── TableRuntimeMapper.java                  # [PR-02] updateRuntimeIfVersion(shardEpoch, stateVersion)
    │       ├── TableProcessMapper.java                  # [PR-02] updateProcessIfVersion + action_class 过滤 + 终态清理守卫
    │       ├── OptimizingProcessMapper.java             # [PR-02/04] scheduleTaskIfPlanned 先落库 CAS
    │       ├── BucketShardEpochMapper.java              # [PR-02/05] 单桶原子世代 CAS Mapper
    │       ├── HaLeaseMapper.java                       # [PR-05] DB 服务端时间/版本抗漂移续租
    │       └── ResourceMapper.java                      # [PR-02/05] resource_status + provision_deadline_ts
    ├── controlplane/                                    # [PR-02 ~ PR-05] 新一代控制面核心引擎
    │   ├── store/
    │   │   ├── VersionedTableControlStore.java          # [PR-02] 双元 CAS + AfterCommit 投影包装器
    │   │   ├── VersionPinStore.java                     # [PR-02] 持久化 version_pins 管理
    │   │   └── CommitReceiptStore.java                  # [PR-02] 持久化 commit_receipt 状态机存储
    │   ├── envelope/
    │   │   ├── TableControlEnvelope.java                # [PR-03] <= 512B 标量常驻控制信封
    │   │   ├── ControlPhase.java                        # [PR-03] 7 态生命周期枚举
    │   │   └── ConfigProfilePool.java                   # [PR-03] 十万表配置享元去重池
    │   ├── scheduler/
    │   │   ├── SingleFlightMailBoxScheduler.java        # [PR-03] 每表至多 1 槽 + dirtyWakeup + 斐波那契退避抖动
    │   │   ├── BoundedAsyncStagePools.java              # [PR-03] EvalPlan / CommitProbe / AsyncExternalPoller 池
    │   │   └── AsyncExternalActionTracker.java          # [PR-03] 零 sleep 异步探查 + 瞬时 UNKNOWN 退避保持
    │   ├── reconcile/
    │   │   ├── TableLifecycleController.java            # [PR-04] 无锁单飞 Controller.invoke() 入口
    │   │   ├── TableTransitions.java                    # [PR-04] 7 阶段纯确定性 Transition 工厂
    │   │   └── ActionArbiter.java                       # [PR-04] 冲突矩阵 + 紧迫度序 + Pin + Blocker 双向栅栏
    │   ├── dispatch/
    │   │   ├── ReadyProcessRing.java                    # [PR-04] (Group, CapabilityTag) 分区 O(log K_ready) 虚拟配额最小堆
    │   │   └── TaskTimeoutReaper.java                   # [PR-05] 按本节点分片归属独立超时回收器
    │   ├── commit/
    │   │   └── FencedCommitCoordinator.java             # [PR-04] 全格式 CommitReceipt + PublicationProbe 自愈协调器
    │   └── sharding/
    │       ├── EpochShardCoordinator.java               # [PR-05] 原子分片世代移交与空分片安全卸载
    │       └── TableRemovalCause.java                   # [PR-05] TABLE_DROPPED vs SHARD_MIGRATED
    ├── table/
    │   ├── DefaultTableRuntime.java                     # [PR-04] 解除 dispose() L2->L1 死锁并接入 ControlEnvelope
    │   ├── DefaultTableRuntimeStore.java                # [PR-02] makeVisible() 迁移至 NestedSqlSession.afterCommit
    │   ├── DefaultTableService.java                     # [PR-05] 修复 syncBucketTables 空分片早退 + 分页索引加载
    │   ├── DefaultTableManager.java                     # [PR-02/04] 单事务链式 TableBlocker + action_class 概览隔离
    │   └── blocker/TableBlocker.java                    # [PR-02] 修复 setPrevBlockerId(prevBlockerId)
    ├── ha/DataBaseHighAvailabilityContainer.java        # [PR-05] 移除 leadershipRevoked 自杀门闩 + 独立心跳上报
    ├── resource/TwoPhaseResourceManager.java            # [PR-05] PROVISIONING->AUTHENTICATED 两阶段对账 + 切主水合
    ├── process/
    │   ├── DefaultTableProcessStore.java                # [PR-02] 修复 maxRetryTime / volatile / terminalRequested / CAS
    │   └── ProcessService.java                          # [PR-03/05] 接入 AsyncExternalActionTracker + 迁桶无损脱离
    └── dashboard/controller/OptimizerController.java    # [PR-05] 支持释放 PROVISIONING 资源 + 同步驱逐授权缓存

amoro-format-iceberg/ & amoro-format-mixed/              # [PR-06] Iceberg & Mixed FormatLifecyclePlugin + PublicationProbe + VersionPin
amoro-format-paimon/                                     # [PR-06] Paimon 1.4.2 统一 FormatLifecyclePlugin + CommitGuard 探测收敛 + VersionPin
amoro-common/src/test/.../lance/                         # [PR-07] Lance FormatLifecyclePlugin 契约与 GPU_VECTOR/冲突矩阵测试套件
amoro-ams/src/test/.../controlplane/                     # [PR-07] 10w 表堆/延迟压测 + 15 项 TLA+ 反例混沌故障注入验证套件
```

---

## Dynamic Model Routing & 7-PR Delivery Plan (`amoro-codex-dispatch`)

严格遵循 `amoro-codex-dispatch` 治理铁律与用户强约束 **`DR-001 ~ DR-003`**：
- **既有格式薄适配红线（`DR-001`）**：`PR-01 ~ PR-05` 专注打磨通用控制面框架，`PR-06` 在 Iceberg / Mixed / Paimon 侧仅做极薄的 SPI 适配器封装，**严禁触碰既有 Compaction / Rewrite 规划、文件重写与 DV 执行算法类**；
- **逐步强制本地提交纪律（`DR-002`）**：每完成一个 PR 步骤（`PR-01` → `PR-02` → … → `PR-07`），通过 Spotless + Checkstyle + 模块回归 + 跨模型审查 `APPROVE` 后，**必须立即在 `feat/ams-scheduling-control-plane` 本地执行 `git commit` 固化该步成果**，再基于最新 commit 推进下一步；
- **异构红蓝对抗**：Coordinator Gemini 仅负责 Spec/Plan/Worktree 编排、审核裁决与每步本地提交；Author 与 Reviewer 跨模型家族配对；P0 数据正确性与核心并发路径启用 **Dual-Blind 双盲审查**：

| PR 单元 | 覆盖 User Story / 核心目标 | 指定 Author 引擎 | 指定 Adversarial Reviewer | 路由理由 |
| :--- | :--- | :--- | :--- | :--- |
| **`PR-01`** | US3：`amoro-common` 控制面纯契约与多格式统一 SPI | **Neon (`Model="pro"`)** | **Codex (`gpt-6.2-sol`, `xhigh`, `read-only`)** | 跨 Iceberg/Paimon/Lance 抽象 SPI 与代数类型建模需高架构品味；Codex 显微镜核验序列化与空指针边界。 |
| **`PR-02`** | US1 / US4：`amoro-ams` 三库 DDL、双元 CAS、`AfterCommit`、`TableBlocker` 与 `TableProcessStore` 修复（**P0**） | **Codex (`gpt-6.2-sol`, `xhigh`)** | **Dual-Blind: Neon (`pro`) + Codex (`xhigh`, `read-only`)** | 事务边界、SQL CAS 与并发锁最易隐藏边角缺陷，Codex 擅长多轮 Derby/MyBatis 故障注入测试，双盲防单模型盲区。 |
| **`PR-03`** | US2：`TableControlEnvelope`、`SingleFlightMailBoxScheduler` 与非阻塞异步池 | **Codex (`gpt-6.2-sol`, `xhigh`)** | **Neon (`Model="pro"`)** | 无锁 `AtomicInteger` 单飞邮箱位操作、时间轮退避与内存占用精算由 Codex 攻坚，Neon 审查调用链结构与饥饿边界。 |
| **`PR-04`** | US1 / US2 / US3 / US4：`TableLifecycleController`、`ActionArbiter`、`ReadyProcessRing`、`FencedCommitCoordinator`（**P0**） | **Codex (`gpt-6.2-sol`, `xhigh`)** | **Dual-Blind: Neon (`pro`) + Codex (`xhigh`, `read-only`)** | 控制面核心状态机、先落库后出队与提交存证收敛直接决定数据正确性，强制双盲对照 TLA+ 逐条核验。 |
| **`PR-05`** | US5 / US6：可自愈 DB HA、`EpochShardCoordinator`、无损迁桶与 `TwoPhaseResourceManager`（**P0**） | **Codex (`gpt-6.2-sol`, `xhigh`)** | **Dual-Blind: Neon (`pro`) + Codex (`xhigh`, `read-only`)** | 多节点分片世代切换、心跳解耦与切主水合属高危分布式并发域，强制双盲审查。 |
| **`PR-06`** | US3 / US4：Iceberg / Mixed / Paimon 格式插件适配 `FormatLifecyclePlugin`、`PublicationProbe` 与 `VersionPin` | **Neon (`Model="pro"`)** | **Codex (`gpt-6.2-sol`, `xhigh`, `read-only`)** | 跨 3 个格式模块的综合适配与 SPI 收敛由 Neon 统筹，Codex 逐行核对 Paimon 1.4.2 / Iceberg 1.6.1 提交守卫语义。 |
| **`PR-07`** | US2 / US3 / SC-001~008：Lance 契约套件、10w 表规模基准与 15 项 TLA+ 反例混沌验收 | **Codex (`gpt-6.2-sol`, `xhigh`)** | **Neon (`Model="pro"`)** | 大规模故障注入与压测工具链由 Codex 深度打磨，Neon 交叉审计覆盖率与断言真实性。 |

---

## Complexity Tracking & Risk Mitigation

> `Constitution Check` 全部 5 项门禁均已通过，无违规豁免项。关键实施风险与缓解策略如下：

| 潜在风险 | 缓解措施 |
| :--- | :--- |
| 一次性切换全量 `OptimizingQueue` 导致存量单测大面积失效 | 采用**双层渐进切换**：`PR-01 ~ PR-03` 增量引入独立包 `controlplane.*` 并修复底层缺陷而不破坏旧调用方；`PR-04` 将 `DefaultOptimizingService` 与 `ProcessService` 统一委托至 `TableLifecycleController` 与 `ReadyProcessRing` 并保持全部公开 REST/Thrift 入口等价；`PR-06` 切换格式适配器后下线冗余胶水代码。 |
| 10w 表场景下 MySQL 单库 `table_runtime` 热点更新吞吐 | 单飞邮箱仅在阶段真正变化时才发起 DB CAS（冷表巡检版本未变零 DB 写入），且通过 `idx_bucket_id` 消除分片全表扫、释放提交期数据库行锁。 |
| `amoro-format-lance` 当前位于独立特性分支尚未合入 `dev` | `PR-01` 将 Lance 所需全部原语（`BUILD_INDEX`、`CapabilityTag.GPU_VECTOR`、`ActionConflictPolicy`、`CommitPublicationProbe`）固化于 `amoro-common`；`PR-07` 提供完整可编译的 `LanceLifecyclePlugin` 契约参考实现与测试桩，后续 `amoro-format-lance` 合入时零改动挂载即可上线。 |
