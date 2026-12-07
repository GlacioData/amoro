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

# Quickstart Validation Guide: 统一 Optimizing 控制面与多格式解耦验收手册（Java 11）

**Feature**: `009-optimizing-control-plane-unification`
**Verification Runtime**: **JDK 11** (`java -version` 须为 `11.x`) + Maven `3.9+`

---

## 1. 前置检查（Java 11 基线）

```bash
export JAVA_HOME="${JAVA_HOME:-/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home}"
"${JAVA_HOME}/bin/java" -version
./mvnw -version
```

预期：`java version "11.x"`，Maven 运行在 JDK 11 上（同时源码保持根 `pom.xml` 的 Java 8 字节码/标准库 API 兼容）。

---

## 2. 验收门禁一：5 套 TLA+ 形式化模型全状态穷举校验（0 报错）

运行带 SHA-256 校验的一键脚本 [verify-optimizing-tla.sh](./tla/verify-optimizing-tla.sh)，一次性穷举验证 009 加固两套模型及 008 既有三套模型（共 **`6,093,283`** 生成状态 / **`1,707,661`** 去重可达状态、**`30`** 条 Safety 不变式 + **`5`** 条 Temporal Liveness）：

```bash
specs/009-optimizing-control-plane-unification/tla/verify-optimizing-tla.sh
```

> 若本地已缓存 `tla2tools.jar v1.8.0`，可指定 `TLA2TOOLS_JAR=/path/to/tla2tools.jar` 离线运行。

预期末尾输出：
`ALL 009 + 008 OPTIMIZING CONTROL PLANE TLA+ SPECIFICATIONS (5 MODELS) VERIFIED WITH 0 ERRORS.`

---

## 3. 验收门禁二：P1 默认拒绝架构守门 + Lance 契约套件 + 代码规范检查（PR 实现阶段生效）

```bash
# 代码格式与 Checkstyle 0 违例检查
./mvnw validate -Pskip-dashboard-build

# P1 默认拒绝来源 JAR CodeSource 架构守门测试（含冻结 P2 白名单锁死校验）
./mvnw test -pl amoro-ams "-Dtest=ControlPlaneFormatDecouplingArchitectureTest" -DfailIfNoTests=false

# Lance 独立契约套件验证（冲突矩阵 + GPU_VECTOR 亲和 + VersionPin + PublicationProbe）
./mvnw test -pl amoro-format-lance,amoro-common "-Dtest=*Lance*" -DfailIfNoTests=false
```

预期：除冻结 P2 白名单外，管理服务全部主代码对 Iceberg / Paimon / Mixed / Hudi / Hive 来源模块的直接依赖与硬编码格式分支数均为 `0`；Lance 契约套件全绿。

---

## 4. 验收门禁三：7 项实锤缺陷混沌回归 + 反序列化安全 + 存量升级接管测试（Java 11）

```bash
# 7 项并发缺陷回归（BUG-01~07）+ 毒丸超时活锁 + CWE-409/502 载荷安全 + 008 15 项混沌回归
./mvnw test -pl amoro-ams \
  "-Dtest=TestOptimizingUnificationChaosRegression,TestOptimizingPayloadCodecSecurity,TestControlPlaneChaosTlaRegression,TestControlPlaneEndToEndSimulatedMerge" \
  -DfailIfNoTests=false

# 存量 DB 作业恢复（Derby 内存库：RUNNING + 历史 attempt_id 回填 / COMMITTING / RECOVERY_REPLAY / 损坏载荷 / 15m 僵尸归属）
./mvnw test -pl amoro-ams \
  "-Dtest=TestOptimizingRecoveryCoordinator,TestDefaultOptimizingService,TestLegacyProcessFactoryBridge" \
  -DfailIfNoTests=false

# Iceberg / Mixed / Paimon 格式适配与恢复编解码 SPI 回归
./mvnw test -pl amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon \
  "-Dtest=*ControlPlane*,*ProcessFactory*,*TaskRecovery*" \
  -DfailIfNoTests=false
```

预期：全部单测与混沌测试在 JDK 11 下 100% 通过，验证 `inFlightQuota` 误差 `= 0`、失权 `task_runtime` 覆写 `= 0`、回滚内存撕裂 `= 0`、毒丸超时任务在上限内收敛、以及压缩炸弹与非白名单反序列化 100% 拦截。

---

## 5. 验收门禁四：百倍性能 / IO / 堆内存量化基准验证（Java 11）

```bash
./mvnw test -pl amoro-ams \
  "-Dtest=TestControlPlaneHundredThousandTableScale,TestOptimizingThroughputAndMemoryBudgetBenchmark" \
  -DfailIfNoTests=false
```

验收阈值对照（对应 [spec.md](./spec.md) `SC-004` ~ `SC-006`）：

| 维度 | 旧栈基线（`OptimizingQueue`） | 009 验收硬阈值 |
| :--- | :--- | :--- |
| `100,000` 空闲表巡检 DB 写 | ~3,333 writes/s + ~8,333 reads/s | **0 DB writes**，空载总 DB 操作下降 **≥ 100×** |
| `100,000` 表 / `1,000` 就绪表并发 `pollTask` P99 | 最坏 **3,000 ms**（公平锁停顿 + `tryLock(10ms)` 串联） | **< 10 ms**（提升 **≥ 100×**） |
| 取消 `M` 个未完成子任务 DB 语句数 | `M` 条逐行 `UPDATE` | **1 条**批量围栏 `UPDATE`（先锁 `table_runtime`） |
| 远端湖表提交期间持 DB 连接时长 | 秒~分钟级（`OptimizingCommitGuard`） | **0 ms** |
| `100,000` 空闲表常驻堆内存 | `1–3 GB`（`10–30 KB/表`） | **≤ 64 MB**（单表 **≤ 384 B**，降 **30–100×**） |
| 在途分析/载荷内存预算 | 无上限（可 OOM + 3× 解压放大） | 严格 **≤ 节点全局配置预算**，空闲后泄漏 **= 0 B** |

---

## 6. 验收门禁五：本地全量单元回归 + Docker MySQL 5.7 实机部署 + 真实 Apache Paimon 自优化端到端观测

1. **全受影响模块本地 Java 11 单元测试回归**：
   ```bash
   ./mvnw test -pl amoro-common,amoro-format-lance,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-ams,amoro-optimizer/amoro-optimizer-common,amoro-optimizer/amoro-optimizer-standalone \
     -Pskip-dashboard-build
   ```
2. **启动本地 Docker MySQL 5.7 并初始化 009 Schema**：
   ```bash
   docker run -d --name amoro-009-mysql57 \
     -e MYSQL_ROOT_PASSWORD=amoro \
     -e MYSQL_DATABASE=amoro \
     -p 3307:3306 mysql:5.7 \
     --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci

   # 导入最新初始化 DDL，核验 MySQL 5.7 零语法错误
   docker exec -i amoro-009-mysql57 mysql -uroot -pamoro amoro < amoro-ams/src/main/resources/mysql/ams-mysql-init.sql
   ```
3. **本地启动 AMS 与 StandaloneOptimizer 并接入 Apache Paimon 表**：
   - 将本地 `conf/config.yaml` 数据源指向 `jdbc:mysql://127.0.0.1:3307/amoro`（验证 `testWhileIdle=true`、MySQL 5.7 `lockTableRuntimeAtEpoch` 与 `idx_blocker_expiration` 生效）。
   - 启动 `AmoroServiceContainer`（HTTP `1630` / Thrift `1260` & `1261`）与 `StandaloneOptimizer`（`-a thrift://127.0.0.1:1261 -p 2 -g local`）。
   - 在本地 Paimon Warehouse Catalog 下创建并写入多批次小文件的 Apache Paimon 表（覆盖 Append 与 Primary-Key 表场景）。
4. **状态机流转、性能与数据准确性全程观测与汇报**：
   - 实时采集 MySQL 5.7 中 `table_runtime`（`status_code` / `state_version` / `shard_epoch`）、`table_runtime_state`（`table_lifecycle` / `version_pins` / `commit_receipt`）、`table_process`、`task_runtime`（`status` / `attempt_id` / `timeout_retry_count`）及 AMS REST `/api/ams/v1/tables/.../optimizing-processes` 响应；
   - 确认状态机完整经历 `IDLE -> EVALUATING -> IDLE(PENDING) -> PLANNING -> EXECUTING -> COMMITTING -> IDLE` 且与 `OptimizingStatus` 单向投影 100% 吻合；
   - 核对优化前后 Paimon 表文件数收敛、总行数与主键/列值校验和 100% 一致、空闲阶段 MySQL 5.7 写入 QPS 归零、以及 `pollTask` / 规划 / 提交延迟数据；
   - 汇总全部本地单测回归、基准数据、状态机观测轨迹与准确性核验结论至 `specs/009-optimizing-control-plane-unification/e2e-mysql57-paimon-test-report.md` 汇报审阅。
