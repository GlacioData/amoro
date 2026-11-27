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

# Tasks: `dev` 分支升级 JDK 17 与 Iceberg 1.10.2

Source plan: [tasks/plan-jdk17-upgrade.md](./plan-jdk17-upgrade.md)  
Source spec: [SPEC-dev-jdk17-upgrade.md](../SPEC-dev-jdk17-upgrade.md)

---

## Task 1: 根构建配置与工具链切换至 JDK 17

**Description:** 将根 `pom.xml` 的默认编译版本切换为 Java 17，移除 `java8`/`java11` profile，补齐 `jvm.module.opens` / `jvm.module.exports` / `amoro.surefire.baseArgLine` 与 `maven-compiler-plugin` / `maven-javadoc-plugin` 导出参数，升级 `cglib.version` 至 `3.3.0`，引入 `maven-enforcer-plugin`（JDK `>= 17` + 冲突日志禁令），并在 `.mvn/jvm.config`、`dev/reformat`、`README.md` 适配 JDK 17。

**Acceptance criteria:**
- [x] `pom.xml` 默认 `java.source.version=17`、`java.target.version=17`，且不再存在 `java8`、`java11` profile。
- [x] `maven-enforcer-plugin` 在 JDK 17 下通过，在 JDK 11 下明确报错拦截。
- [x] JDK 17 下 `./mvnw validate`（Checkstyle + Spotless）零无关格式变更通过。
- [x] `amoro-openapi-sdk` 在 JDK 17 下编译及测试通过且 classfile major version 为 `61`（`amoro-common` 编译单测待内网 Nexus 拉取 `amoro-shade-thrift:0.25.0-0.9-SNAPSHOT` 后补跑）。

**Verification:**
- [x] Validate passes (JDK 17): `JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home ./mvnw validate -B -ntp` (17/17 PASS)
- [x] Enforcer rejects JDK 11: `JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-11.jdk/Contents/Home ./mvnw validate -N -B -ntp` (exit 1, `Amoro requires JDK 17 or higher to build.`)
- [ ] Tests pass (pending Nexus): `JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home ./mvnw test -pl amoro-common -Pspark-3.5,scala-2.12 -B -ntp`

**Dependencies:** None

**Files likely touched:**
- `.mvn/jvm.config`
- `pom.xml`
- `dev/reformat`
- `README.md`

**Estimated scope:** Medium (4 files)

---

## Checkpoint 1: After Task 1
- [ ] JDK 17 `./mvnw validate` 全绿
- [ ] JDK 11 被 Enforcer 拦截
- [ ] `amoro-common` 在 JDK 17 下编译与单测全绿（确认 JaCoCo / Spotless / Kerberos 反射均无异常）

---

## Task 2: 升级 Iceberg 至 1.10.2 体系并完成格式模块适配

**Description:** 参考 `master` `#4338` 与 `#4378`，将 `pom.xml` 中的 Iceberg 升级至 `1.10.2`、Parquet 统一至 `1.16.0`、`parquet-jackson` 升至 `1.16.0`，在 `amoro-ams/pom.xml`、`dist/pom.xml`、`amoro-optimizer/pom.xml` 补齐 Iceberg/Avro(`1.12.1`) 依赖管理；移植 `AdaptHiveGenericParquetReaders`、`AdaptHiveParquetReader`、`IcebergRewriteExecutorTest` 适配，并新增 `TestMaintenanceIcebergCompatibility`（Hive reader 用例）与 `TestIcebergTaskSerialization` 回归测试。优先验证全模块统一 `1.10.2`，若 `amoro-mixed-hive` 遇不可轻量兼容的 API 冲突则退回 `connector-iceberg.version=1.8.1` 拆分。

**Acceptance criteria:**
- [ ] AMS / Optimizer / dist 使用 Iceberg `1.10.2` + Parquet `1.16.0`，Optimizer 使用 Avro `1.12.1`。
- [ ] `amoro-format-iceberg` 与 `amoro-format-mixed/amoro-mixed-hive` 在 JDK 17 下编译通过且单测全绿（含 `IcebergRewriteExecutorTest`）。
- [ ] `TestMaintenanceIcebergCompatibility` 与 `TestIcebergTaskSerialization` 在 JDK 17 下通过。

**Verification:**
- [ ] Tests pass: `./mvnw test -pl amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-optimizer/amoro-optimizer-common -am -Pspark-3.5,scala-2.12 -B -ntp`
- [ ] Focused AMS compatibility test: `./mvnw test -pl amoro-ams -am -Pskip-dashboard-build -Pspark-3.5,scala-2.12 -Dtest=TestMaintenanceIcebergCompatibility -B -ntp`

**Dependencies:** Task 1

**Files likely touched:**
- `pom.xml`
- `amoro-ams/pom.xml`
- `dist/pom.xml`
- `amoro-optimizer/pom.xml`
- `amoro-format-iceberg/src/test/java/org/apache/amoro/optimizing/IcebergRewriteExecutorTest.java`
- `amoro-format-mixed/amoro-mixed-hive/src/main/java/org/apache/iceberg/data/parquet/AdaptHiveGenericParquetReaders.java`
- `amoro-format-mixed/amoro-mixed-hive/src/main/java/org/apache/iceberg/parquet/AdaptHiveParquetReader.java`
- `amoro-ams/src/test/java/org/apache/amoro/server/optimizing/TestMaintenanceIcebergCompatibility.java`
- `amoro-optimizer/amoro-optimizer-common/src/test/java/org/apache/amoro/optimizer/common/TestIcebergTaskSerialization.java`

**Estimated scope:** Medium-Large (7-9 small targeted files; split commit between POM upgrade and test/reader fixes)

---

## Task 3: 收口 Optimizer 模块（Standalone SLF4J2 + Spark Surefire + Flink 1.20）

**Description:** 修复 `amoro-optimizer-standalone` 残留的 `log4j-slf4j-impl` 为 `log4j-slf4j2-impl`，修复 `amoro-optimizer-spark` 覆盖父 POM Surefire `<argLine>` 的缺陷（合并 `@{argLine} ${amoro.surefire.baseArgLine}`），并移植 `master` `#4378` 中 `FlinkExecutor.taskCancellationTimeoutMs` 对 Flink 1.20 `Duration` 的兼容修复及单元测试。

**Acceptance criteria:**
- [ ] `amoro-optimizer-standalone/pom.xml` 使用 `log4j-slf4j2-impl`，无 SLF4J 1.x 冲突绑定。
- [ ] `amoro-optimizer-spark/pom.xml` 保留父 POM 全部 `--add-opens`/`--add-exports` 与 JaCoCo `@{argLine}`。
- [ ] `amoro-optimizer-flink` 的 `TestFlinkExecutor` 新增测试通过，所有 optimizer 子模块在 JDK 17 下测试通过。

**Verification:**
- [ ] Tests pass: `./mvnw test -pl amoro-optimizer/amoro-optimizer-standalone,amoro-optimizer/amoro-optimizer-flink,amoro-optimizer/amoro-optimizer-spark -am -Pspark-3.5,scala-2.12 -B -ntp`

**Dependencies:** Task 2

**Files likely touched:**
- `amoro-optimizer/amoro-optimizer-standalone/pom.xml`
- `amoro-optimizer/amoro-optimizer-spark/pom.xml`
- `amoro-optimizer/amoro-optimizer-flink/src/main/java/org/apache/amoro/optimizer/flink/FlinkExecutor.java`
- `amoro-optimizer/amoro-optimizer-flink/src/test/java/org/apache/amoro/optimizer/flink/TestFlinkExecutor.java`

**Estimated scope:** Small (4 files)

---

## Task 4: `amoro-producer` 废弃 Spark 3.2.1 编译支持并验证 JDK 17

**Description:** 移除 `amoro-producer/pom.xml` 中的 `producer-paimon-0.9.0` profile（Spark `3.2.1` + Paimon `0.9.0` + SLF4J `1.7.30`），更新 `amoro-producer/README.md` 及过期测试/代码引用，验证 Spark `3.5.4` + Paimon `1.3.2` 在 JDK 17 下编译、单测和 fat JAR 打包全部通过。

**Acceptance criteria:**
- [x] `amoro-producer/pom.xml` 不再包含 `producer-paimon-0.9.0`、`3.2.1`、`paimon-spark-3.2`、`slf4j.version=1.7.30`。
- [x] `amoro-producer/README.md` 与测试不再声称支持 Spark 3.2.1 构建。
- [x] JDK 17 下 `amoro-producer` 单测全绿（`tests=272, failures=0, errors=0, skipped=4`），成功打包 `amoro-producer-1.0.4-jar-with-dependencies.jar`（174MB）。

**Verification:**
- [x] Tests & Package: `./mvnw clean verify -pl amoro-producer -Pspark-3.5,scala-2.12 -Drat.skip=true -B -ntp` (PASS)

**Dependencies:** Task 1

**Files likely touched:**
- `amoro-producer/pom.xml`
- `amoro-producer/README.md`
- `amoro-producer/src/test/scala/org/apache/amoro/producer/paimon/PaimonSnapshotRuntimeTest.scala`
- `amoro-producer/src/main/scala/org/apache/amoro/producer/paimon/PaimonExpireSnapshotsAction.scala` (if needed)

**Estimated scope:** Small (2-4 files)

---

## Checkpoint 2: After Tasks 2-4
- [ ] `amoro-common`、`amoro-format-iceberg`、`amoro-mixed-hive`、`amoro-format-paimon`、`amoro-optimizer/*`、`amoro-producer` 在 JDK 17 下编译与单测全绿
- [ ] Enforcer 日志禁令与 JDK 17 规则在所有模块生效

---

## Task 5: 升级构建打包脚本与 ECS 运行时脚本

**Description:** 更新 `build.sh` 移除 `-P java11` 并增加 JDK ≥ 17 校验；移植 `master` `#4385` 至 `load-config.sh` 和 `ams.sh` 并增加 JDK < 17 快速失败；将 `ams.sh` 的 JDK 8 GC 日志参数升级为 JDK 17 标准 `-Xlog:gc*` 轮转参数；修复 `optimizer.sh` 使用 `$JAVA_RUN` 检测版本并补齐 `krb5` `--add-opens`；将 `update_amoro.sh` 改为 `${JAVA_HOME:-/data/work/frame/jdk-17}`。

**Acceptance criteria:**
- [x] 所有更新的 shell 脚本通过 `bash -n` 语法检查。
- [x] 使用 JDK 11 运行 `load-config.sh` 时立即报错退出（非零退出码）。
- [x] 使用 JDK 17 运行时正确组装 `-Xlog:gc*` 与全部 `--add-opens`（含 `java.security.jgss/sun.security.krb5=ALL-UNNAMED`），并在真实 Zulu JDK 17 上验证生成 `gc-*.log`。
- [x] `dist/src/main/amoro-bin/bin/` 下无 JDK 11 硬编码。

**Verification:**
- [x] Syntax check: `bash -n build.sh dev/reformat dev/dependencies.sh dist/src/main/amoro-bin/bin/{load-config.sh,ams.sh,optimizer.sh,update_amoro.sh}` (PASS)
- [x] Behavioral check: 分别以 `temurin-11.jdk`（拒绝退出）与 `zulu-17.jdk`（`JAVA_MAJOR=17` 且 `-Xlog:gc*` 实跑生成日志）验证通过

**Dependencies:** Task 1

**Files likely touched:**
- `build.sh`
- `dist/src/main/amoro-bin/bin/load-config.sh`
- `dist/src/main/amoro-bin/bin/ams.sh`
- `dist/src/main/amoro-bin/bin/optimizer.sh`
- `dist/src/main/amoro-bin/bin/update_amoro.sh`

**Estimated scope:** Medium (5 files)

---

## Task 6: 同步 CI 工作流、依赖清单与分发许可

**Description:** 参考 `master` 同步升级 `.github/workflows/core-hadoop3-ci.yml` 与 `deps.yml` 至 JDK 17 + Spark 3.5（并匹配 `dev` 模块列表含 `amoro-producer`），删除失效的 `core-hadoop2-ci.yml` 与 `trino-ci.yml`；更新 `dev/dependencies.sh`（去掉失效 `hadoop2` 清单）并刷新 `dev/deps/dependencies-hadoop-3-spark-3.5`；若 Iceberg `1.10.2` 引入新的二进制传递依赖（如 JTS），同步补齐 `LICENSE-binary` / `licenses-binary/LICENSE.jts`。

**Acceptance criteria:**
- [ ] `.github/workflows/core-hadoop3-ci.yml`、`deps.yml`、`openapi-sdk-ci.yml` 均使用 JDK 17 且无过时 `-Pjava11` / 已裁剪模块引用。
- [ ] `core-hadoop2-ci.yml`、`trino-ci.yml` 已清理。
- [ ] `./dev/dependencies.sh --check` 在 JDK 17 下通过。
- [ ] `apache-rat:check` 与新增二进制依赖许可一致。

**Verification:**
- [ ] Dependency manifest check: `./dev/dependencies.sh --check`
- [ ] RAT & Validate: `./mvnw validate apache-rat:check -DskipTests -B -ntp`

**Dependencies:** Task 2, Task 3, Task 4

**Files likely touched:**
- `.github/workflows/core-hadoop3-ci.yml`
- `.github/workflows/deps.yml`
- `.github/workflows/core-hadoop2-ci.yml` (delete)
- `.github/workflows/trino-ci.yml` (delete)
- `dev/dependencies.sh`
- `dev/deps/dependencies-hadoop-3-spark-3.5`
- `LICENSE-binary` / `licenses-binary/LICENSE.jts` (if introduced)

**Estimated scope:** Medium (5-7 files)

---

## Task 7: 全量 JDK 17 构建、单测、Validate 与字节码校验

**Description:** 在 JDK 17（`zulu-17.jdk`）下执行 `./mvnw validate`、`./build.sh` 产包、全模块单元测试（含 `amoro-format-paimon`、`amoro-metrics`、`amoro-ams` 等）、`apache-rat:check`，用 `javap -v` 抽检主要模块 classfile version 为 `61`，并用 `temurin-11.jdk` 确认 Enforcer 拒绝构建。

**Acceptance criteria:**
- [ ] `./build.sh` 在 JDK 17 下产出 `output/apache-amoro-*-bin.tar.gz` 与 `amoro-producer` shade JAR。
- [ ] 所有活跃模块单测结果明确核验（Surefire 报告确认测试实际运行；如遇 `dev` 既有 Docker/环境限制失败须给出根因证据）。
- [ ] `./mvnw validate` 与 `apache-rat:check` 全通过。
- [ ] `javap -v` 确认核心类主版本均为 `61`（Java 17）。

**Verification:**
- [ ] Full build & package: `./build.sh`
- [ ] Validate + RAT: `./mvnw validate apache-rat:check -B -ntp`
- [ ] Module tests: 全模块定向/集成单测命令 + Surefire 报告核对
- [ ] Bytecode version check: `javap -v` 抽检核心类 major version == 61

**Dependencies:** Tasks 1-6

**Files likely touched:** None (verification; fix any discovered regressions incrementally)

**Estimated scope:** Verification phase

---

## Task 8: JDK 17 运行时冒烟测试（AMS + Standalone Optimizer）

**Description:** 将 Task 7 产出的 `output/apache-amoro-*-bin.tar.gz` 解压至临时目录，配置本地 Derby，在 JDK 17（`zulu-17.jdk`）下通过 `bin/ams.sh` 启动 AMS 并通过 `bin/optimizer.sh` 启动 Standalone Optimizer，核验日志无 `--add-opens`/GC/SLF4J 异常、GC 日志正常生成、Dashboard/REST API 正常、Optimizer 成功注册并心跳在线，并验证 Iceberg `1.10.2` / Paimon `1.4.2` / `amoro-producer` 核心链路，测试后清理临时进程。

**Acceptance criteria:**
- [ ] AMS 在 JDK 17 下通过 `ams.sh` 正常启动，端口 `1630`/`1260`/`1261` 监听就绪，REST API / Dashboard 响应正常。
- [ ] Standalone Optimizer 通过 `optimizer.sh` 正常启动并注册到 AMS。
- [ ] 启动与运行日志中无 `InaccessibleObjectException`、无 GC 参数告警/错误、无 SLF4J 绑定冲突，且 `logs/gc-*.log` 已正常创建。
- [ ] 测试结束后清理所有启动的后台进程。

**Verification:**
- [ ] Live startup & API/log checks under `zulu-17.jdk`

**Dependencies:** Task 7

**Files likely touched:** None (runtime verification)

**Estimated scope:** Verification phase

---

## Checkpoint 3: Final Sign-off
- [ ] Spec §8 SC-1 ~ SC-8 全部核验并记录确切命令与输出证据
- [ ] `git status` 与 `git diff dev...HEAD` 复审无无关文件、无临时产物残留
