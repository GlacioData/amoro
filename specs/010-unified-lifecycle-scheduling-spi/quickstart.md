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

# Quickstart Validation Guide: 统一生命周期控制面、三通道调度与多湖 SPI 收口验收手册（Java 11）

**Feature**: `010-unified-lifecycle-scheduling-spi`
**Spec & Design References**: [spec.md](./spec.md) | [plan.md](./plan.md) | [data-model.md](./data-model.md) | [contracts/unified-lifecycle-contracts.md](./contracts/unified-lifecycle-contracts.md)
**Verification Runtime**: **JDK 11**（强制生效）+ Maven `3.9+` + 生产代码 JDK 8 标准库 API 兼容门禁

---

## 1. 前置检查（强制 Java 11 基线、JDK 8 API 兼容与合规校验）

```bash
# 强制指定 JDK 11（不使用 :- 回退，避免宿主机默认 JDK 17/21 混入）
export JAVA_HOME="/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home"
export PATH="${JAVA_HOME}/bin:${PATH}"
export JAVA_TOOL_OPTIONS="-javaagent:${HOME}/.m2/repository/net/bytebuddy/byte-buddy-agent/1.12.19/byte-buddy-agent-1.12.19.jar"

java -version 2>&1 | grep -E 'version "11\.'
./mvnw -version | grep -E 'Java version: 11\.'

# 合规检查：Spotless + Checkstyle + Apache RAT（RAT 绑定在 verify 阶段，先跑无测试 verify 核验全仓文件头与格式）
./mvnw spotless:check checkstyle:check apache-rat:check -Pskip-dashboard-build

# 生产代码 JDK 8 标准库 API 兼容验证（仅编译 src/main，避免将合法的 Java 11 测试如 Map.of/List.of 误按 release 8 编译，F01）
./mvnw clean compile -pl amoro-common,amoro-ams,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-format-lance -am \
  -Dmaven.compiler.release=8 -Pskip-dashboard-build

# Java 11 测试源码独立编译验证
./mvnw test-compile -pl amoro-common,amoro-ams,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-format-lance -am \
  -Pskip-dashboard-build
```

**预期**：Maven 明确运行于 Java 11；Spotless / Checkstyle / RAT 全部 **0 违例**；全部受影响模块生产源码通过 `compile -Dmaven.compiler.release=8` 校验且测试源码在 Java 11 下通过 `test-compile`。

---

## 2. 门禁一：零旧壳残留、两份旧配置清零、冻结 P2 零改动与 ASM 守门（`SC-003` / `SC-004`）

### 2.1 禁用符号、禁用配置与损坏 SPI 清单扫描
```bash
# 1. 确认已删除旧壳源码、两份旧 YAML 与重复/失效 SPI 在仓库与工作区均零残留
git ls-files \
  '**/ProcessFactory.java' '**/ActionCoordinator.java' '**/ProcessTriggerStrategy.java' \
  '**/LegacyProcessFactoryBridge.java' '**/SupportsProcessPlugins.java' \
  '**/ProcessService.java' '**/ActionCoordinatorScheduler.java' \
  '**/TableProcessFactoryManager.java' '**/ProcessFactoryRouter.java' \
  '**/TableProcessExecutor.java' '**/DefaultActionCoordinator.java' '**/SupportProcessManagement.java' \
  '**/IcebergProcessFactory.java' '**/AbstractIcebergMaintenanceProcess.java' \
  '**/HiveCommitSyncProcess.java' '**/PaimonProcessFactory.java' \
  '**/PaimonMaintainProcessFactory.java' '**/PaimonTableMetaSyncProcess.java' \
  '**/process-factories.yaml' \
  'amoro-ams/src/main/resources/META-INF/services/org.apache.amoro.process.ExecuteEngine' \
  '**/META-INF/services/org.apache.amoro.process.ProcessFactory'

# 2. 确认工作区中两份失效 Paimon META-INF 注册已删除，且 4 项合法 SPI 均完整保留（F25-C）
test ! -e amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.maintainer.TableMaintainerProvider
test ! -e amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.table.format.TableFormatPlugin
test -f amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.FormatCatalogFactory
test -f amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.table.descriptor.FormatTableDescriptor
test -f amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.controlplane.spi.FormatLifecyclePlugin
test -f amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider

# 3. 确认 20 个冻结 P2 外圈白名单类相对基准分支零文件改动（FR-012）
git diff --name-only feat/ams-optimizing-control-plane -- \
  'amoro-ams/src/main/java/org/apache/amoro/server/RestCatalogService.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/TableManagementService.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/catalog/CatalogBuilder.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/catalog/InternalCatalog*.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/table/internal/*.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/utils/InternalTableUtil.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/MixedAndIcebergTableDescriptor.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/ServerTableDescriptor.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/component/reverser/*.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/utils/TableStatCollector.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/controller/TableController.java' \
  'amoro-ams/src/main/java/org/apache/amoro/server/dashboard/controller/CatalogController.java'
```

**预期**：命令 1 与命令 3 输出均严格为空；命令 2 全部通过。

### 2.2 ASM 守门 + 统一插件管理器 + ServiceLoader 实例化校验
```bash
# 统一辅助函数：清理旧 Surefire 报告并在测试后逐类核验新鲜 XML 满足 tests - skipped > 0 && failures == 0 && errors == 0（F25-A）
verify_surefire_classes() {
  local module="$1"; shift
  python3 - "$module" "$@" <<'PY'
import glob, sys, xml.etree.ElementTree as ET
module, classes = sys.argv[1], sys.argv[2:]
for cls in classes:
    hits = glob.glob(f"{module}/target/surefire-reports/TEST-*{cls}.xml")
    assert hits, f"Missing fresh Surefire XML for {module}:{cls}"
    root = ET.parse(hits[0]).getroot()
    executed = int(root.attrib["tests"]) - int(root.attrib.get("skipped", "0"))
    assert executed > 0 and int(root.attrib["failures"]) == 0 and int(root.attrib["errors"]) == 0, (cls, root.attrib)
print(f"[OK] Verified fresh Surefire XMLs in {module}: {', '.join(classes)}")
PY
}

rm -rf amoro-ams/target/surefire-reports
./mvnw test -pl amoro-ams -am \
  "-Dtest=ControlPlaneFormatDecouplingArchitectureTest,TestFormatLifecyclePluginManager" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-ams ControlPlaneFormatDecouplingArchitectureTest TestFormatLifecyclePluginManager
```

**预期**（注意使用 `-DfailIfNoTests=true` 与 `-am` 禁止“未执行测试却绿灯”假通过！）：
- `ControlPlaneFormatDecouplingArchitectureTest` 0 违例，20+2 冻结白名单 SHA-256 零漂移；
- `TestFormatLifecyclePluginManager` 覆盖：正常分阶段装配、禁用插件 0 副作用、半途失败逆序回滚关闭、HA 重选主生命周期、未知键/冲突格式/空顶层键启动快败、旧 `process-factories.yaml` 共存 WARN / 仅存旧文件快败、以及 `ServiceLoader<TableMaintainerProvider>` 全量实例化无异常。

---

## 3. 门禁二：单表严格串行、规划去环、真实到期防饥饿与三层解耦（`SC-001` / `SC-002`）

```bash
rm -rf amoro-ams/target/surefire-reports
./mvnw test -pl amoro-ams -am \
  "-Dtest=TestSingleTableSerialArbitrationAndFairness,TestUnifiedThreeChannelExecution,TestUnifiedThreeChannelTransitions" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-ams TestSingleTableSerialArbitrationAndFairness TestUnifiedThreeChannelExecution TestUnifiedThreeChannelTransitions
```

**预期必测场景**（详见 [data-model.md](./data-model.md) §3）：
- 单表活跃执行动作数恒 `≤ 1`（含 `PLANNING` 发布阶段 `publishOwnedPlan` 自校验通过且 `ActionLaneStore` 持久层拒绝双 owner）；
- 长优化占槽 50 分钟期间 `00:05` 与 `00:10` 先后到期的两项维护在 `00:50` 释放槽位后按真实计划截止顺序（`00:05` 优先）确定性胜出；最早到期动作连续失败退避时按 `Math.max(nextDueAtMs, backoffUntilMs)` 在慢评估前过滤让位给次早到期动作（同时保留原 `firstDueAtMs`）；无版本变化表按周期准时唤醒；
- 覆盖无优化组、`onlineCores == 0`、缺 `GPU_VECTOR`、关闭 `self-optimizing.enabled` 四类边界，证明满足业务资格的非分布式维护零阻断。

---

## 4. 门禁三：三通道崩溃恢复、两阶段迁出、远程未知态与双轨升级收敛（`SC-005`）

```bash
rm -rf amoro-ams/target/surefire-reports
./mvnw test -pl amoro-ams -am \
  "-Dtest=TestThreeChannelCrashAndHandoffRecovery,TestLegacyMaintenanceUpgradeNormalization,TestSafeTwoPhaseTableDrop,TestUnifiedLifecyclePersistenceAndLockOrder" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-ams TestThreeChannelCrashAndHandoffRecovery TestLegacyMaintenanceUpgradeNormalization TestSafeTwoPhaseTableDrop TestUnifiedLifecyclePersistenceAndLockOrder
```

**预期必测场景**（详见 [data-model.md](./data-model.md) §4–§5）：
- **本地通道（Q2）**：主动迁移先停准入并等工作线程 `finally` 真实退出、原 epoch 落 `localGracefulReleased = true` 后再 `transferBucket()`；**超时 31s 迟到退出 + 旧 JVM 持续健康心跳场景**通过不可变退出凭据由新主验证后安全收敛（B-01）；统一释放条件 `verifiedWorkerExit ∨ verifiedProcessDeath ∨ (ownerLiveness == EXPIRED ∧ safetyWindowElapsed ∧ boundedStorageIOProven)`，**无法证明停止的超长破坏性删除在安全窗口期满后仍持续持槽告警**（B-02，存储重叠 `= 0`）；旧主迟到写入（`table_process` / `cleanup_state` / `paimon_table_creation_time` / `table_metadata`）100% 抛出 `RuntimeStateConflictException`；
- **远程通道（Q1）**：资源预留拒绝走 `PREPARED` 退避绝不误报 `UNKNOWN`；`DISPATCHING` 崩溃下 `LOOKUP`/`IDEMPOTENT_SUBMIT` 按 `SubmitProbeResult` 自动恢复（且 `cancelRequested == true` 禁止以重提探测），`NONE`（`HttpRemoteSparkStandAloneSubmit`）进入 `UNKNOWN_SUBMIT_HOLD` 持槽告警；`CANCELING` 持续轮询至远端终态（验证 `DefaultTableProcessStore` 状态机允许 `CANCELING -> KILLED/CANCELED/SUCCESS/FAILED`）；`cancelRequested == true` 时远端 `FAILED` 严禁新建重试；仅当存在 `qid` 时归档 `qids` 且复用冻结 `hql`/`older_than`/`clean-orphans-trigger-time`；单围栏事务同写成功与水位；
- **升级与全路径删表**：覆盖 `table_lifecycle=IDLE` + 多条旧版并发 `"local"` / 远程 `RUNNING`/`CANCELING`/`UNKNOWN` 混合记录（并行追踪已知作业，旧版无意图键空外部标识进入 `UNKNOWN_SUBMIT_HOLD` 绝不误判为 `PREPARED`）；禁用插件遗留外部作业纯追踪（零调用 `open()`）；Pin-only 孤立 Pin 不被误释放；两阶段安全删表同时覆盖 `DefaultTableManager.dropTableMetadata(...)` 与 `DefaultTableService.disposeTable(...)`（外部消失表未确认停止前保留 runtime/过程/checkpoint 凭据）。

---

## 5. 门禁四：多湖行为等价、Lance 真实插件闭环、8 维隔离与三通道取消（`SC-003` / `SC-004` / `SC-006` / `SC-007`）

```bash
# amoro-common 契约测试 + Iceberg 6 项 + Paimon 3 项，显式列出全部等价与契约测试类并逐类核验新鲜 XML（F25-A）
rm -rf amoro-common/target/surefire-reports amoro-format-iceberg/target/surefire-reports amoro-format-paimon/target/surefire-reports
./mvnw test -pl amoro-common -am \
  "-Dtest=TestUnifiedLifecycleSpiContracts" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-common TestUnifiedLifecycleSpiContracts

./mvnw test -pl amoro-format-iceberg -am \
  "-Dtest=TestIcebergUnifiedLifecycleEquivalence,TestIcebergAndMixedControlPlaneAdapters,*Maintainer*" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-format-iceberg TestIcebergUnifiedLifecycleEquivalence TestIcebergAndMixedControlPlaneAdapters

./mvnw test -pl amoro-format-paimon -am \
  "-Dtest=TestPaimonUnifiedLifecycleEquivalence,TestPaimonControlPlaneAdapters" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-format-paimon TestPaimonUnifiedLifecycleEquivalence TestPaimonControlPlaneAdapters

# Lance 真实插件 + 测试 YAML + 测试级 RuntimeSupport/MaintainerProvider + 五条件指标闭环
rm -rf amoro-format-lance/target/surefire-reports amoro-ams/target/surefire-reports
./mvnw test -pl amoro-format-lance -am \
  "-Dtest=TestLanceFormatLifecyclePlugin" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-format-lance TestLanceFormatLifecyclePlugin

./mvnw test -pl amoro-ams -am \
  "-Dtest=TestLanceControlPlaneIntegration,TestSelfOptimizingTableMetrics,TestMaintenanceZeroPollutionIsolation,TestUnifiedThreeChannelCancelRouting,TestDefaultOptimizingService" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
verify_surefire_classes amoro-ams TestLanceControlPlaneIntegration TestSelfOptimizingTableMetrics TestMaintenanceZeroPollutionIsolation TestUnifiedThreeChannelCancelRouting TestDefaultOptimizingService
```

**预期**：全部用例真实执行且 100% 通过；维护动作（含分布式通道维护）对七态优化状态、Pending 摘要、优化历史/分页总数与用户可见优化配额污染数均为 `0`；跨表取消先于幂等返回被拒；`ams_self_optimizing_tables` 严格按五条件统计（不受零核心/无组影响）。

---

## 6. 门禁五：千表混合背压 + 邮箱零 I/O 基准、三库升级实机与发行包全量验收（`SC-006` / `SC-007`）

### 6.1 千表混合背压、三层资源预算与邮箱零 I/O 实测
```bash
./mvnw test -pl amoro-ams -am \
  "-Dtest=TestUnifiedLifecycleBackpressureAndScaleBenchmark" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build
```

**验收硬阈值**：
- 邮箱工作线程直接插桩统计的 JDBC / HTTP / 存储 I/O 调用次数严格 **`== 0`**（覆盖 `ActiveBlockerCache` TTL 到期/主动失效、初次挂载恢复、恢复重试与队列饱和路径，F15）；
- 队列深度、峰值工作线程数与并发资源预留严格有界，饱和退避后 100% 唤醒，维护评估不挤占优化规划池；
- 热表调和 P99 与 `pollTask` P99 均 **`< 10 ms`**；
- 三层预算达标：`TableControlEnvelope ≤ 384 B/表`（附完整常驻内存报告）、checkpoint JSON 体积符合 4 档上限、单次空转/仲裁/序列化/恢复瞬时分配量纳入实测统计无异常泄漏（F25-D）。

### 6.2 三库（Derby / Docker MySQL 5.7 / Docker PostgreSQL）新装、009→010 升级与 `EXPLAIN` 验收
```bash
# 1. Derby 初始化 + 009->010 升级 + 有真实混合灌数的运行计划与分页回归单测
./mvnw test -pl amoro-ams -am "-Dtest=TestUnifiedLifecycleDatabaseUpgrade" \
  -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true -Pskip-dashboard-build

# 2. Docker MySQL 5.7 & PostgreSQL 15 独立子 Shell 验收（全程 set -euo pipefail，各自清理自身容器，绝不互相覆盖 trap；使用真实 timestamp/timestamptz 类型，且高维护占比 table_id=2 灌入 6,400 行含 533 条优化记录保障 OFFSET 500 返回 20 条非空结果，并断言查询结果与采集耗时，F25-B/C/D）
(
set -euo pipefail
RUN_TAG="amoro-010-$$"
MYSQL_CTR="${RUN_TAG}-mysql57"
PG_CTR="${RUN_TAG}-pg15"
trap 'docker rm -f "${MYSQL_CTR}" "${PG_CTR}" >/dev/null 2>&1 || true' EXIT

docker run -d --name "${MYSQL_CTR}" \
  -e MYSQL_ROOT_PASSWORD=amoro \
  -p 3308:3306 mysql:5.7 --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci
until docker exec "${MYSQL_CTR}" mysqladmin ping -uroot -pamoro --silent; do sleep 1; done
docker exec "${MYSQL_CTR}" mysql -uroot -pamoro -e "CREATE DATABASE amoro_fresh; CREATE DATABASE amoro_upgrade;"
docker exec -i "${MYSQL_CTR}" mysql -uroot -pamoro amoro_fresh < amoro-ams/src/main/resources/mysql/ams-mysql-init.sql
git show feat/ams-optimizing-control-plane:amoro-ams/src/main/resources/mysql/ams-mysql-init.sql | \
  docker exec -i "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade
# MySQL create_time/finish_time 为 timestamp（ams-mysql-init.sql:183-184）：使用 FROM_UNIXTIME(...)
# table_id=1: 1,200 行（600 优化 + 600 维护）；table_id=2: 6,400 行（533 优化 + 5,867 维护，91.7% 维护占比，OFFSET 500 稳定返回 20 条）
python3 - <<'PY' | docker exec -i "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade
print("INSERT INTO table_process (process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, create_time, finish_time, action_class) VALUES")
rows = []
for i in range(1, 1201):
    is_opt = (i % 2 == 0)
    ac = "NULL" if (i <= 200) else ("'REWRITE_DATA'" if is_opt else "'EXPIRE_VERSIONS'")
    pt = "'MINOR'" if is_opt else "'expire-snapshots'"
    rows.append(f"({i}, 1, NULL, 'SUCCESS', {pt}, 'finished', 'AMORO', 0, FROM_UNIXTIME({1700000000+i}), FROM_UNIXTIME({1700000001+i}), {ac})")
for i in range(1201, 7601):
    is_opt = ((i - 1200) % 12 == 0)  # 6400 / 12 = 533 optimizing rows (> 520)
    ac = "'REWRITE_DATA'" if is_opt else "'EXPIRE_VERSIONS'"
    pt = "'MAJOR'" if is_opt else "'clean-orphan-files'"
    rows.append(f"({i}, 2, NULL, 'SUCCESS', {pt}, 'finished', 'LOCAL_AMS', 0, FROM_UNIXTIME({1700000000+i}), FROM_UNIXTIME({1700000001+i}), {ac})")
print(",\n".join(rows) + ";")
PY
docker exec -i "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade < amoro-ams/src/main/resources/mysql/upgrade-unified-lifecycle-010.sql
docker exec "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade -e "ANALYZE TABLE table_process;"
OPT_PRED="(action_class IN ('REWRITE_DATA','BUILD_INDEX') OR (action_class IS NULL AND UPPER(process_type) IN ('MINOR','MAJOR','FULL','REWRITE','REWRITE_DATA','REWRITE-DATA','BUILD_INDEX','BUILD-INDEX')))"
for pair in "1:600" "2:533"; do
  tid="${pair%%:*}"; exp_cnt="${pair##*:}"
  docker exec "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade -e "EXPLAIN SELECT * FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20;"
  docker exec "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade -e "EXPLAIN SELECT * FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20 OFFSET 500;"
  docker exec "${MYSQL_CTR}" mysql -uroot -pamoro amoro_upgrade -e "EXPLAIN SELECT COUNT(*) FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED};"
  cnt=$(docker exec "${MYSQL_CTR}" mysql -N -s -uroot -pamoro amoro_upgrade -e "SELECT COUNT(*) FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED};")
  deep=$(docker exec "${MYSQL_CTR}" mysql -N -s -uroot -pamoro amoro_upgrade -e "SELECT COUNT(*) FROM (SELECT process_id FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20 OFFSET 500) t;")
  test "${cnt}" -eq "${exp_cnt}" && test "${deep}" -eq 20
done

# 3. Docker PostgreSQL 15：create_time/finish_time 为 timestamptz（ams-postgres-init.sql:253-254）：使用 to_timestamp(...)
docker run -d --name "${PG_CTR}" \
  -e POSTGRES_PASSWORD=amoro -e POSTGRES_DB=postgres -p 5439:5432 postgres:15
until docker exec "${PG_CTR}" pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done
docker exec "${PG_CTR}" psql -U postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE amoro_fresh;" -c "CREATE DATABASE amoro_upgrade;"
docker exec -i "${PG_CTR}" psql -U postgres -d amoro_fresh -v ON_ERROR_STOP=1 < amoro-ams/src/main/resources/postgres/ams-postgres-init.sql
git show feat/ams-optimizing-control-plane:amoro-ams/src/main/resources/postgres/ams-postgres-init.sql | \
  docker exec -i "${PG_CTR}" psql -U postgres -d amoro_upgrade -v ON_ERROR_STOP=1
python3 - <<'PY' | docker exec -i "${PG_CTR}" psql -U postgres -d amoro_upgrade -v ON_ERROR_STOP=1
print("INSERT INTO table_process (process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, create_time, finish_time, action_class) VALUES")
rows = []
for i in range(1, 1201):
    is_opt = (i % 2 == 0)
    ac = "NULL" if (i <= 200) else ("'REWRITE_DATA'" if is_opt else "'EXPIRE_VERSIONS'")
    pt = "'MINOR'" if is_opt else "'expire-snapshots'"
    rows.append(f"({i}, 1, NULL, 'SUCCESS', {pt}, 'finished', 'AMORO', 0, to_timestamp({1700000000+i}), to_timestamp({1700000001+i}), {ac})")
for i in range(1201, 7601):
    is_opt = ((i - 1200) % 12 == 0)
    ac = "'REWRITE_DATA'" if is_opt else "'EXPIRE_VERSIONS'"
    pt = "'MAJOR'" if is_opt else "'clean-orphan-files'"
    rows.append(f"({i}, 2, NULL, 'SUCCESS', {pt}, 'finished', 'LOCAL_AMS', 0, to_timestamp({1700000000+i}), to_timestamp({1700000001+i}), {ac})")
print(",\n".join(rows) + ";")
PY
docker exec -i "${PG_CTR}" psql -U postgres -d amoro_upgrade -v ON_ERROR_STOP=1 < amoro-ams/src/main/resources/postgres/upgrade-unified-lifecycle-010.sql
docker exec "${PG_CTR}" psql -U postgres -d amoro_upgrade -v ON_ERROR_STOP=1 -c "ANALYZE table_process;"
for pair in "1:600" "2:533"; do
  tid="${pair%%:*}"; exp_cnt="${pair##*:}"
  docker exec "${PG_CTR}" psql -U postgres -d amoro_upgrade -v ON_ERROR_STOP=1 \
    -c "EXPLAIN ANALYZE SELECT * FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20;" \
    -c "EXPLAIN ANALYZE SELECT * FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20 OFFSET 500;" \
    -c "EXPLAIN ANALYZE SELECT COUNT(*) FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED};"
  cnt=$(docker exec "${PG_CTR}" psql -U postgres -d amoro_upgrade -tAc "SELECT COUNT(*) FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED};")
  deep=$(docker exec "${PG_CTR}" psql -U postgres -d amoro_upgrade -tAc "SELECT COUNT(*) FROM (SELECT process_id FROM table_process WHERE table_id = ${tid} AND ${OPT_PRED} ORDER BY process_id DESC LIMIT 20 OFFSET 500) t;")
  test "${cnt}" -eq "${exp_cnt}" && test "${deep}" -eq 20
done
)
```

### 6.3 全模块 Reactor `verify` 与最终 `dist` 发行包（含全部内部 JAR 类与 SPI）检查
```bash
# 完整构建并执行受影响模块 verify（覆盖单元测试 + Spotless + Checkstyle + Apache RAT）
./mvnw verify -pl amoro-common,amoro-format-lance,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-ams,amoro-optimizer/amoro-optimizer-common,amoro-optimizer/amoro-optimizer-standalone,dist -am \
  -Pskip-dashboard-build

# 独立子 Shell 解压最终 dist 发行包核验：真实根目录为 amoro-${project.version}（bin.xml:28），存在 lifecycle-plugins.yaml、零 process-factories.yaml，且扫描全部 *.jar（含重命名的 optimizer-job.jar 等）零旧类与零旧 ProcessFactory SPI（F25-C/D）
(
set -euo pipefail
DIST_TGZ=$(ls dist/target/apache-amoro-*-bin.tar.gz | head -n 1)
DIST_TMP=$(mktemp -d)
trap 'rm -rf "${DIST_TMP}"' EXIT
tar -xzf "${DIST_TGZ}" -C "${DIST_TMP}"
DIST_ROOT=$(find "${DIST_TMP}" -mindepth 1 -maxdepth 1 -type d -name 'amoro-*' | head -n 1)
test -n "${DIST_ROOT}"
test -f "${DIST_ROOT}/conf/plugins/lifecycle-plugins.yaml"
test -z "$(find "${DIST_TMP}" -name 'process-factories.yaml')"
LEGACY_REGEX='(SupportsProcessPlugins|ProcessFactory|ActionCoordinator|ProcessTriggerStrategy|LegacyProcessFactoryBridge|ProcessService|ActionCoordinatorScheduler|TableProcessFactoryManager|ProcessFactoryRouter|TableProcessExecutor|DefaultActionCoordinator|SupportProcessManagement|IcebergProcessFactory|AbstractIcebergMaintenanceProcess|SnapshotsExpiringProcess|OrphanFilesCleaningProcess|DanglingDeleteFilesCleaningProcess|DataExpiringProcess|TagsAutoCreatingProcess|HiveCommitSyncProcess|PaimonProcessFactory|PaimonMaintainProcessFactory|PaimonTableMetaSyncProcess)(\$[^/]+)?\.class$|META-INF/services/org\.apache\.amoro\.process\.ProcessFactory$'
while IFS= read -r jar; do
  if jar tf "${jar}" | grep -Eq "${LEGACY_REGEX}"; then
    echo "Legacy class/SPI residue found in ${jar}" >&2
    exit 1
  fi
done < <(find "${DIST_TMP}" -name '*.jar')
)
```

**预期**：全部受影响模块 `verify` 全绿，指定新增测试类均在 Surefire XML 报告中确认真实执行（`tests > 0`）；三库新装、真实 009→010 升级与 `EXPLAIN` 均通过；发行包配置及内部 JAR 100% 零旧壳残留。
