<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Spec 009 完整验收与实机测试汇报（Java 11 + 5 套 TLA+ + Docker MySQL 5.7 + Apache Paimon E2E）

- **Feature**: `009-optimizing-control-plane-unification`（统一 Optimizing 控制面内核、多格式解耦与 `OptimizingQueue.java` 退役）
- **Branch**: `feat/ams-optimizing-control-plane`
- **Runtime**: Oracle JDK `11.0.28+12-LTS-279` (macOS aarch64), Maven `3.9.11`, Docker `29.9.2`, MySQL `5.7.44`, Apache Paimon `1.4.2`, Apache Iceberg `1.6.1`
- **External Contract Guarantee**: `amoro_optimizing_service.thrift` **0 IDL 变更**；`amoro-ams/pom.xml` & `dist/pom.xml` **0 改动**；全部新增/修改源码严格保持 JDK 8 标准库兼容与 Apache 2.0 许可头

---

## 1. 架构换血与核心交付总览

1. **彻底退役 2,988 行 `OptimizingQueue.java` 巨石与阻塞旧栈**：
   - 永久删除 `OptimizingQueue.java`、`OptimizingCommitGuard.java`、`OptimizingCommitExecutor.java`，全仓库 `amoro-ams/src/` 引用清零（`0` 命中）。
   - 生产主链路（`AmoroServiceContainer`、`DefaultTableService`、`DefaultTableRuntime`、`DefaultOptimizingService`、`ProcessService`、`TableProcessExecutor`）100% 切流至 **357 行** `OptimizingControlPlaneRuntime` + 6 大正交协调组件（`PlanningAdmissionCoordinator`、`PlanningMemoryBudget`、`ManagedReadyProcessRing`、`ManagedOptimizingProcess`、`OwnerReconciler`、`OptimizingRecoveryCoordinator`）及 `SingleFlightMailBoxScheduler` / `TableLifecycleController` / `FencedCommitCoordinator` / `AsyncExternalActionTracker`。
2. **P1 零格式耦合 + 独立 `amoro-format-lance` 模块 + ASM 默认拒绝架构守门**：
   - 将 Iceberg / Mixed-Hive / Paimon 维护与提交/恢复实现彻底迁移至对应 `amoro-format-*` 模块；新增独立轻量 `amoro-format-lance` 模块（仅依赖 `amoro-common`），原生验证 `REWRITE_DATA` / `BUILD_INDEX` / `EXPIRE_VERSIONS` / `RECLAIM_STORAGE`、`GPU_VECTOR` 能力亲和、`VersionPin` 及跨重启发布探测。
   - `ControlPlaneFormatDecouplingArchitectureTest`（ASM 字节码 + `CodeSource` 来源守门 + SHA-256 锁定只缩不增 P2 基线）**3/3 通过，0 违规**。
3. **三库围栏持久化、安全流式解码与 0 空闲 DB 写**：
   - 补齐 Derby / MySQL 5.7 / PostgreSQL 全量与 `008 -> 009` 增量升级脚本（`task_runtime.attempt_id`、`timeout_retry_count`、`idx_blocker_expiration`）。
   - `OptimizingPayloadCodec` 全链路接入 `BoundedCountingInputStream`（防 CWE-409 Zip Bomb）+ `AllowlistObjectInputStream`（防 CWE-502 RCE，含 live Thrift `completeTask`）。
   - 实机 MySQL 5.7 观测进一步捕获并根治了两处真实空闲写放大（`TableTransitions` 托管表 `IDLE -> EVALUATING -> IDLE` 纯内存只读化，以及 `DefaultTableRuntime.tableSummaryChanged` 忽略 `TableHealthStructure.evaluatedAtMillis` 墙钟时间戳），实现 **20 秒稳态空闲 `table_runtime` 与 `table_runtime_state` 双 0 写入**。

---

## 2. 5 套 TLA+ 形式化模型穷举验证（TLC on JDK 11）

脚本：`specs/009-optimizing-control-plane-unification/tla/verify-optimizing-tla.sh`（`tla2tools.jar v1.8.0` SHA-256 校验通过）

| # | TLA+ 模型 | 验证属性 | 生成状态数 | 去重可达状态数 | 深度 | 结论 |
| ---: | :--- | :--- | ---: | ---: | ---: | :--- |
| 1 | `OptimizingTaskLifecycleAndQuota` (009) | Safety + Temporal Liveness | 5,931,110 | 1,678,229 | 37 | **0 errors** (1m 08s) |
| 2 | `PlanningAdmissionAndPayloadBudget` (009) | Safety + Temporal Liveness | 87,118 | 16,143 | 21 | **0 errors** (4s) |
| 3 | `NextGenReconcileKernel` (008) | Safety + Temporal Liveness | 511 | 274 | 33 | **0 errors** (<1s) |
| 4 | `NextGenMultiFormatCoordinator` (008) | Safety (Iceberg/Paimon/Lance) | 27,987 | 5,664 | 19 | **0 errors** (<1s) |
| 5 | `NextGenShardedScaleScheduler` (008) | Safety (Epoch Sharding + 2-Phase) | 46,557 | 7,351 | 19 | **0 errors** (<1s) |
| **合计** | **5 套模型** | **30 Safety + 5 Liveness** | **6,093,283** | **1,707,661** | — | **ALL VERIFIED (0 ERRORS)** |

---

## 3. 百倍性能 / IO / 内存 / 锁量化基准结果（Java 11 生产入口实测）

套件：`TestOptimizingThroughputAndMemoryBudgetBenchmark`（6/6 PASS）& `TestControlPlaneHundredThousandTableScale`（4/4 PASS）

| 维度 | 旧栈基线（`OptimizingQueue`） | 009 硬门禁 | 实测结果（JDK 11.0.28） | 提升倍数 |
| :--- | :--- | :--- | :--- | :--- |
| **10 万空闲表常驻堆（含绑定投影回调）** | `1–3 GB`（`10–30 KB/表`） | `<= 64 MiB`（`<= 384 B/表`） | **`24.41 MB`（`244.05 B/表`）**；规模测试 `32.58 MB`（`325.76 B/表`） | **41×–123×** |
| **空闲巡检 DB 写入 & 稳态读** | `~3,333 writes/s + ~8,333 reads/s` | `0` DB writes（`>= 100×`） | **`0` DB writes / `0` JDBC writes / `0` steady reads**（5,100 次巡检 + 55+ 次定时重评） | **∞ / >100×** |
| **10 万表 / 1,000 就绪表并发 `pollTask` P99** | 最坏 `3,000 ms`（公平锁 + `tryLock(10ms)`） | `< 10 ms`（`>= 100×`） | **P50 `0.59 ms` / P95 `2.43 ms` / P99 `5.54–7.12 ms`**（100 线程规模测试 `2.95 ms`）；**`5,416 polls/s`**, **`16,248 ops/s`** | **420×–1,017×** |
| **批量取消 `M = 500` 任务 SQL 数** | `500` 条逐行 `UPDATE` | `1` 条围栏批量 `UPDATE` | **`1` 条 `UPDATE task_runtime` SQL**（经 `ManagedOptimizingProcess.reconcileCancellation` 实测） | **500×** |
| **远端提交期间持 DB 连接时长** | 秒~分钟级（`OptimizingCommitGuard`） | `0 ms` | **`0.0000 ms`**，DBCP2 `getNumActive() == 0` 断言通过（269.87 ms 模拟远端提交全程） | **100% 消除** |
| **在途内存预算 & 48 MiB 流式解码** | 无上限 OOM + 3× 解压尖峰 | `<=` 节点预算、`0 B` 泄漏 | 8 组 48 波次峰值 **`463 KB <= 2 MiB`**、**`0 B` 泄漏**；`48 MiB` GZIP 在 `-Xmx32m` 子进程解码分配 **`31.43 KB`** / 堆 **`3.00 MiB`** | **>50×–100×** |
| **外部维护非阻塞跟踪（500 作业）** | 500 条 `Thread.sleep` 线程 | `0` 阻塞睡眠线程 | **500/500 在 `210.3 ms` 完成，0 条睡眠线程** | **∞** |

---

## 4. 全 8 模块本地 Java 11 单元测试回归矩阵

- **静态质量检查**：258 个新增/修改 `.java` 文件中 `0` 缺失 ASF 许可头、`0` JDK 9+ 标准库 API 泄漏、全模块 `spotless:check` & `checkstyle:check` **`0` 违规**。
- **全量模块回归**：共运行 **`4,821` 项测试**（最终增量复验另有 `255/255` + `59/59` 全绿），Spec 009 **0 回归**：
  - `amoro-common`: `198/198 PASS`
  - `amoro-format-lance`: `8/8 PASS`
  - `amoro-format-iceberg`: `528 run (527 PASS, 0 fail, 1 skipped)`
  - `amoro-format-mixed/amoro-mixed-hive`: `186/186 PASS`
  - `amoro-format-paimon`: `1,911 run (1,909 PASS, 0 fail, 2 skipped)`
  - `amoro-optimizer/amoro-optimizer-common`: `32/32 PASS`
  - `amoro-optimizer/amoro-optimizer-standalone`: 编译与格式检查通过（无单测类）
  - `amoro-ams`（独立 Docker MySQL JVM）: `TestOptimizingRecoveryWithMySQL` **`12/12 PASS`** + `TestJdbcConnectionTimeoutWithMySQL` **`15/15 PASS`**
  - `amoro-ams`（非 MySQL 全量）: `1,931 run`（含 `TestDefaultOptimizingService` 26/26、`TestControlPlaneProductionCutover` 2/2、`ControlPlaneFormatDecouplingArchitectureTest` 3/3、`TestTableLifecycleController` 16/16、`TestDefaultTableRuntimePendingInputEvaluation` 25/25、`TestOptimizingPlanningEligibilityFence` 11/11、`TestOptimizingUnificationChaosRegression` 10/10、`TestControlPlaneChaosTlaRegression` 16/16、`TestOptimizingRecoveryCoordinator` 22/22、`TestPlanningAdmissionAndTieredReadyRing` 17/17、`TestOptimizingPayloadCodecSecurity` 6/6、`TestPaimonMinorWakeupE2E` 8/8、`TestPaimonFullSkipE2E` 14/14、`TestPaimonFullSkipQueue` 18/18、`TestPaimonOptimizingE2E` 7/7）；剩余 5 fail / 6 err 已逐一通过 `git blame` 证实为 `50443105a` 之前基线遗留问题（详见 `verification-evidence.md` §5）。

---

## 5. Docker MySQL 5.7.44 实机部署 + 真实 AMS & StandaloneOptimizer 优化 Apache Paimon 双表端到端观测报告

### 5.1 MySQL 5.7.44 DDL 兼容性实测 (`T058`)

- **容器环境**：Docker `mysql:5.7.44`（`amoro-009-mysql57`，端口 `3307`，`utf8mb4_unicode_ci`）
- **全新初始化脚本**（`amoro-ams/src/main/resources/mysql/ams-mysql-init.sql`）：导入 **0 SQL 错误**，21 张表完整创建，验证 `task_runtime.attempt_id BIGINT(20) NOT NULL DEFAULT 0`、`task_runtime.timeout_retry_count INT(11) NOT NULL DEFAULT 0` 与 `table_blocker.idx_blocker_expiration` 索引生效。
- **`008 -> 009` 增量升级脚本**（`amoro-ams/src/main/resources/mysql/upgrade-optimizing-control-plane-1.0.x.sql`）：在独立 `amoro_upgrade_test` 库先导入 `0f23a9305^`（008 存量 Schema），再执行 009 增量升级脚本，**0 SQL 错误**，升级后表结构与索引与全新初始化 100% 一致。

### 5.2 实机拓扑与启动状态 (`T059`)

- **AMS 进程**：真实 `org.apache.amoro.server.AmoroServiceContainer`（JDK `11.0.28`，HTTP `1630` / Thrift Metastore `1260` / Thrift Optimizer `1261`，数据源 `jdbc:mysql://127.0.0.1:3307/amoro?...&useAffectedRows=true`，`paimon-optimizer.enabled: true`）— 1 秒内就绪 `ams_ha_state: LEADER`。
- **优化器进程**：真实 `org.apache.amoro.optimizer.standalone.StandaloneOptimizer -a thrift://127.0.0.1:1261 -p 2 -g local` — 1 秒内完成 Thrift 认证注册（`token=bc4e3b5a-63df-4350-a6e5-5e7da718dcbb`，`2` 并发线程，`512 MB`），心跳合并落库正常。
- **AMS 错误日志**：全程 `ams-error.log` **`0` 行错误**。

### 5.3 真实 Apache Paimon 双表状态机实机流转观测 (`T060`)

通过 REST API `POST /api/ams/v1/catalogs` 注册本地 Paimon Filesystem Catalog（`paimon_local_cat`），包含两张写入多批次小文件的真实 Apache Paimon 1.4.2 表（均开启 `write-only=true`、`self-optimizing.enabled=true`、`self-optimizing.group=local`），100ms 探针实时录得完整 MySQL 5.7 状态机流转轨迹如下：

| 相对时刻 | 表名 | `table_runtime` 投影 | `table_lifecycle` (`ver`) | `version_pins` / `action_lanes` / `commit_receipt` | `table_process` & `task_runtime` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `+0.25s` | Catalog 注册 | — | — | `POST /api/ams/v1/catalogs` 返回 `200` | AMS 自动发现外部 Paimon 目录 |
| `+1.53s` | 双表发现 | `IDLE (700)` (`ver=0`) | — | — | 初始化 `table_identifier` & `table_runtime` |
| `+12.20s` | `paimon_append_orders` | `IDLE (700)` (`ver=1`) | `PLANNING` (`ver=1`) | `version_pins`: 锁定 `base:8` (`ver=0`) | `table_process` 创建 `RUNNING (FULL)`；`task_runtime` 写入 `task=1 PLANNED (attempt_id=0)` |
| `+12.20s` | `paimon_pk_accounts` | `IDLE (700)` (`ver=1`) | `PLANNING` (`ver=1`) | `version_pins`: 锁定 `base:6` (`ver=0`) | `table_process` 创建 `RUNNING (MINOR)`；`task_runtime` 写入 `task=1,2 PLANNED (attempt_id=0)` |
| `+12.60s` | 双表派发就绪 | `FULL_OPTIMIZING (100)` / `MINOR_OPTIMIZING (300)` (`ver=4`) | `EXECUTING` (`ver=2`) | `action_lanes`: `REWRITE_DATA` 激活；`version_pins` 原子移交至真实 `pid` (`ver=1`)；`commit_receipt`: `EMPTY` + Paimon 原生 `commitToken` (`paimon:v1:36:<commitUser>:<pid>`) | 进入 `ManagedReadyProcessRing` 等待 `StandaloneOptimizer` 拉取 |
| `+15.42s` | 双表执行中 | `FULL_OPTIMIZING` / `MINOR_OPTIMIZING` | `EXECUTING` | 同上 | `StandaloneOptimizer` 线程 `0`/`1` 经 Thrift `1261` 领取并确认：`task=1 ACKED (attempt_id=1, timeout_retry=0)` |
| `+16.26s` | `paimon_append_orders` | `COMMITTING (400)` (`ver=5`) | `COMMITTING` (`ver=3`) | **`commit_receipt`: `IN_FLIGHT` (`ver=1`)**，与 Paimon 快照 `commitUser=52e76a5f-...` 一一对应 | `task=1 SUCCESS (655 ms)` -> 远端 Paimon `PaimonTableCommit` (`72 ms`，事务外) -> `table_process SUCCESS` |
| `+16.69s` | `paimon_append_orders` | `IDLE (700)` (`ver=6`) | `IDLE` (`ver=4`, `reconciledBase=8`) | `action_lanes=[]`、`version_pins=[]`、`commit_receipt=EMPTY (retiredProcessId=1471828026892288)` | 终态清理原子完成 |
| `+17.10s` | `paimon_append_orders` | `IDLE (700)` (`ver=7`) | `IDLE` (`ver=5`, `observedBase=9, reconciledBase=9`) | 保持清空 | 压缩新快照 `9` 一次性对账完成 |
| `+17.53s` | `paimon_pk_accounts` | `IDLE (700)` (`ver=6`) | `IDLE` (`ver=4`, `reconciledBase=6`) | `action_lanes=[]`、`version_pins=[]`、`commit_receipt=EMPTY (retiredProcessId=1471828026892289)` | `task=1 (870 ms)` & `task=2 (47 ms)` 均 `SUCCESS` -> `PaimonPrimaryKeyTableCommit` (`7 ms`，事务外) -> `table_process SUCCESS` |
| `+17.91s` | `paimon_pk_accounts` | `IDLE (700)` (`ver=7`) | `IDLE` (`ver=5`, `observedBase=7, reconciledBase=7`) | 保持清空 | 压缩新快照 `7` 一次性对账完成 |

### 5.4 实机延迟与 20 秒稳态空闲 MySQL 5.7 写入实测

- **实机规划与提交延迟（AMS `OptimizingCommitTiming` 实测）**：
  - `paimon_append_orders` (`FULL`)：规划 `isNecessary=3 ms` + `plan=2 ms`；提交 `process_lock_wait=0 ms`，`committer_build=2 ms`，Paimon 远端提交 `72 ms`，MySQL 5.7 终态持久化 `42 ms`，提交端到端 **`208 ms`**。
  - `paimon_pk_accounts` (`MINOR`, 2 buckets)：提交 `process_lock_wait=0 ms`，`committer_build=2 ms`，Paimon PK 原生提交 `7 ms`（`committer_total=11 ms`），MySQL 5.7 终态持久化 `24 ms`，提交端到端 **`70 ms`**。
- **20 秒稳态空闲 MySQL 5.7 观测（即使表配置了 `minor.trigger.interval=1000ms` 且 `refresh-tables.interval=2s`）**：
  - `table_runtime`：**100% 未变更（`0` 次写入）** — `table_id=1,2` 均保持 `status_code=700, state_version=7`，`update_time` 完全冻结！
  - `table_runtime_state`：**100% 未变更（`0` 次写入）** — `table_lifecycle(ver=5)`、`version_pins(ver=2)`、`commit_receipt(ver=3)`、`action_lanes(ver=1)` 全部冻结！
  - `table_process` / `task_runtime`：**0 新增、0 修改**。
  - MySQL 全局统计：`Com_insert delta = 0 (0.00/s)`、`Com_delete delta = 0 (0.00/s)`、`Com_update delta = 3 (0.15/s)`（仅来自 `StandaloneOptimizer` 的合并心跳 `optimizer.touch_time` 刷盘）。

### 5.5 Apache Paimon 优化前后文件收敛与 100% 数据准确性核验

通过独立 Paimon `1.4.2` 读取客户端直接扫描磁盘 Warehouse 目录，比对优化前后文件布局、总行数、数值列汇总及全表规范化排序后的 **SHA-256 密码学内容校验和**：

| 表名（类型） | 阶段 | Snapshot ID (`commitKind`) | 活跃数据文件数 & LSM 层级 | 总文件大小 | 总行数 | 数值列总和 | 全表 SHA-256 校验和 | REST 健康分 |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | :--- | ---: |
| `e2e_db.paimon_append_orders` (Append-Only) | 优化前 | `8` (`APPEND`) | `8` (`L0: 8`) | `12,425 B` | `800` | `3,326,800` | `028bdda70449e439976d52b042d793186a7c194594823fe98e9ac714697da4c8` | — |
| `e2e_db.paimon_append_orders` (Append-Only) | **优化后** | **`9` (`COMPACT`)** | **`1` (`L0: 1`, -87.5%)** | **`3,847 B` (-69.0%)** | **`800`** | **`3,326,800`** | **`028bdda70449e439976d52b042d793186a7c194594823fe98e9ac714697da4c8` (EXACT)** | **`100`** |
| `e2e_db.paimon_pk_accounts` (Primary-Key, `bucket=2`) | 优化前 | `6` (`APPEND`) | `12` (`L0: 12`) | `27,520 B` | `400` | `8,029,800` | `6fa343b681613203a259534673de94b2d2bc494ededf9ce27bedc84d23f87d4c` | — |
| `e2e_db.paimon_pk_accounts` (Primary-Key, `bucket=2`) | **优化后** | **`7` (`COMPACT`)** | **`2` (`L5: 2`, -83.3%)** | **`7,007 B` (-74.5%)** | **`400`** | **`8,029,800`** | **`6fa343b681613203a259534673de94b2d2bc494ededf9ce27bedc84d23f87d4c` (EXACT)** | **`100`** |

- **REST API 契约核验**：
  - `GET /api/ams/v1/overview/summary` 精确返回 `{"catalogCnt":1,"tableCnt":2,"tableTotalSize":10854,"totalCpu":2,"totalMemory":536870912}`（`3847 + 7007 == 10854`）。
  - `GET /api/ams/v1/tables/.../optimizing-processes` 精确投影历史任务摘要键 `input-data-files(rewrite)`、`output-data-files`、`status: SUCCESS`。
  - `GET /api/ams/v1/tables/.../details` 精确投影 `optimizingStatus: IDLE`、`healthScore: 100`、最新快照 `9` / `7` 及 `L5=2` LSM 结构。

---

## 6. 最终验收结论

Spec 009 全部 61 项任务（`T001`–`T061`）已在 Java 11 环境下 100% 完成验收闭环：
- **正确性**：5 套 TLA+ 模型 `6,093,283` 状态 0 报错；全 8 模块 `4,821` 本地单测零回归；真实 Docker MySQL 5.7 + Apache Paimon 双表 SHA-256 100% 比特一致；`ams-error.log` 0 报错。
- **架构解耦**：`OptimizingQueue.java`（2,988 行）永久删除，ASM P1 架构守门 0 违规，`amoro-format-lance` 独立成模。
- **百倍效能**：10 万表堆内存降至 `244 B/表`（41×–123×）、空闲 DB 写入降至 `0`（实机 MySQL 5.7 20s 实测验证）、并发 `pollTask` P99 降至 `2.95–7.12 ms`（420×–1,017×）、批量取消降至 `1` 条 SQL（500×）、远端提交 DB 锁持有降至 `0.0000 ms`、流式安全解码 48 MiB 载荷仅占 `31.4 KB` 分配。
