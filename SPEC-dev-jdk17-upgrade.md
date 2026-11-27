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

# Spec: `dev` 分支升级 JDK 17 与 Iceberg 1.10.2 — V1

- **状态**：Approved（已确认并进入实施，详见 [Plan](tasks/plan-jdk17-upgrade.md) 与 [Tasks](tasks/todo-jdk17-upgrade.md)）
- **目标分支**：`dev`（分析基线：`b486a739a`，Amoro `1.0.4`；实施分支：`feature/upgrade-jdk17`，独立 worktree：`../amoro-wt/upgrade-jdk17`）
- **参考分支**：`master`（参考基线：`62c96f4da`）
- **本机验证 JDK**：OpenJDK Zulu 17（`/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home`，`17.0.20.1`）
- **更新时间**：2026-11-27

## 前置假设（Assumptions）

1. **生产环境全链路支持 JDK 17**：AMS、Standalone Optimizer、Flink 1.20 Optimizer、Spark 3.5 Optimizer 与 `amoro-producer`（Spark 3.5）对应的执行集群均支持运行 Java 17 字节码（classfile version 61）。
2. **不再保留 JDK 8/11 双版本编译兼容**：`dev` 默认 `java.source.version` / `java.target.version` 直接切换为 `17`，移除 `java8`、`java11` profile 并启用 Maven Enforcer 最低 JDK 17 门禁。
3. **保持格式化风格零大规模 diff 漂移**：优先通过在 `.mvn/jvm.config` 增加 `jdk.compiler` 模块导出参数让现有 `spotless-maven-plugin` + `google-java-format 1.7` 在 JDK 17 下直接通过校验，避免因升级 `google-java-format` 主版本造成全仓库无关格式化变更；仅当导出参数无法工作时再经确认调整插件版本。
4. **使用 `--add-exports` + `<source>/<target>=17`（而非 `<release>17</release>`）**：由于 `amoro-common` 等测试/构建链依赖 JDK 内部导出（`sun.net.util`、`sun.rmi.registry`、`sun.security.krb5`），`javac --release 17` 会拒绝与 `--add-exports` 组合使用，因此沿用 `master`（`#4244`）的 `<source>17</source>` + `<target>17</target>` + `<compilerArgs>` 方案。
5. **非目标模块与部署面保持不动**：不恢复 `dev` 已裁剪模块，不改动 Docker 镜像与 Helm Charts，不对存量业务代码做 Java 17 语法重构。

---

## 1. Objective（目标与背景）

### 1.1 需求目标

将 `dev` 分支（Amoro 1.0.x 生产演进分支）整体切换为以 **JDK 17** 为默认编译目标与生产运行环境的底座，同时参考 `master` 分支完成以下配套迁移与清理：

1. **JDK 17 底座切换**：编译源/目标字节码、Maven 插件、Surefire 测试 JVM 参数、Enforcer JDK 门禁、打包脚本（`build.sh`）与 ECS 运行/升级脚本全面切至 JDK 17，移除 `java8`/`java11` 旧 profile。
2. **Iceberg 跟随 `master` 升级**：将 `dev` 当前停留在 `1.6.1`（曾于 `4cb730293` 因适配 JDK 8 机器环境从 `1.7.2` 回退）的 Iceberg 依赖升级至 `master` 的 `1.10.2` 体系，补齐 Parquet `1.16.0`、Optimizer Avro `1.12.1` 及少量 Reader / Executor / 测试适配。
3. **废弃 Spark 3.2.1 编译支持**：移除 `amoro-producer` 中的 `producer-paimon-0.9.0` profile（Spark `3.2.1` + Paimon `0.9.0` + SLF4J `1.7.30`），彻底消除 SLF4J 1.x 与 Spark 3.2 历史遗留。
4. **CI 与日志依赖收口**：修复 `amoro-optimizer-standalone` 残留的 `log4j-slf4j-impl`，引入日志冲突 Enforcer 规则，并同步升级 `.github/workflows/` 至 JDK 17，清理失效的 `core-hadoop2-ci.yml` 与 `trino-ci.yml`。

### 1.2 受益对象与驱动原因

- **User**：负责维护、打包和在 ECS/计算集群部署 `dev`（Amoro 1.0.x）生产版本的研发与运维团队。
- **Why now**：推进生产环境（AMS、Optimizer、`amoro-producer` 及关联 Spark 3.5 / Flink 1.20 集群）统一升级到 JDK 17，补齐 JDK 17 配套的 Iceberg 版本升级，并消除旧 JDK 8/11、Spark 3.2.1 与 CI 遗留包袱。

### 1.3 `master` 参考提交与 `dev` 现状映射

| 参考提交（`master`） | 说明 | `dev` 当前状态 | 本次迁移动作 |
|---|---|---|---|
| `55d32d3bf` (`#1896`) | `ams.sh` 基础 `--add-opens` | 已包含 | 保留并补全 `krb5` 与 GC 参数 |
| `b3f11aaf0` (`#3568`) | JDK 8/11 profile | 已包含 | 切为默认 JDK 17，移除 `java8`/`java11` |
| `dc4a211bd` (`#4028`) | `maven-shade-plugin` 3.6.1 | 已包含 | 保持不变 |
| `7b23e5363` (`#4142`) | JDK 17 持续优化单测稳定化 | 已包含 | 保持不变 |
| `9126f7318` (`#4244`, `AMORO-3853`) | Java 17 构建支持、Surefire opens/exports、Compiler/Javadoc exports、CI | **未合入**（Flink/Hudi/Trino 模块在 `dev` 已裁剪；SLF4J `2.0.17` 在 `dev` 已提前升级） | 移植根 `pom.xml` JVM opens/exports、Compiler/Javadoc 配置与 Surefire 配置，并直接设为默认 JDK 17 |
| `f4e73310b` (`#4336`) | 统一 `log4j-slf4j2-impl` 与 Enforcer 冲突日志禁令 | **部分已做**（`amoro-ams` 已切，但 `amoro-optimizer-standalone` 仍为 `log4j-slf4j-impl`） | 修复 `amoro-optimizer-standalone` 并补全根 `pom.xml` 的 `maven-enforcer-plugin` 规则 |
| `ed4623f85` (`#4385`, `AMORO-4384`) | `load-config.sh` JDK 主版本检测 + `ams.sh` JDK 17+ `krb5` `--add-opens` | **未合入** | 完整移植，并同步增强 `optimizer.sh`（使用 `$JAVA_RUN` + 补齐 `krb5` opens）与 `ams.sh` GC 参数 |
| `18859a662` (`#4338`, `AMORO-4337`) | Iceberg `1.7.2 → 1.8.1` + `IcebergRewriteExecutorTest` posSchema 修复 | **未合入**（`dev` 在 `4cb730293` 甚至回退到了 `1.6.1`） | 移植 `IcebergRewriteExecutorTest` 修复（Flink bridge 模块在 `dev` 不存在） |
| `1bdac4670` (`#4378`, `AMORO-4377`) | Iceberg 升至 `1.10.2` + Parquet 统一 `1.16.0` + Avro `1.12.1` + Reader/FlinkExecutor 适配 | **未合入** | 移植核心依赖管理、Parquet 统一、`AdaptHiveGenericParquetReaders`/`AdaptHiveParquetReader`/`FlinkExecutor` 适配与回归单测 |
| `b123af64c` (`AMORO-3909`) / `6af75bbe2` (`#4452`) | CI 矩阵收敛与停止 Hadoop 2 支持 | **未合入** | 清理 `core-hadoop2-ci.yml` / `trino-ci.yml`，升级 `core-hadoop3-ci.yml` / `deps.yml` 至 JDK 17 + Hadoop 3 + Spark 3.5 |

---

## 2. Tech Stack & Dependency Delta（技术栈与依赖变更矩阵）

### 2.1 本次变更项（仅限 JDK 17 与 Iceberg 1.10.2 强相关）

| 组件 / 属性 | `dev` 现状（`b486a739a`） | 目标版本 / 状态 | 变更原因 |
|---|---|---|---|
| **默认 JDK / 字节码目标** | `java.source.version=8`，`java.target.version=8`，`java11` profile `[11,)`，`java8` profile | 默认 `java.source.version=17`，`java.target.version=17`；移除 `java8`/`java11` profile；Enforcer 强制 JDK `>= 17` | 整体切换至 JDK 17 默认构建与运行 |
| **Iceberg** | `iceberg.version=1.6.1` | 优先全模块统一 `iceberg.version=1.10.2`；若 `amoro-mixed-hive` 存在仅 `1.8.1` 兼容冲突则回退为 `master` 的 `1.10.2` + `connector-iceberg.version=1.8.1` 拆分 | 跟随 `master` 升级适配 JDK 17 |
| **Parquet** | `parquet-jackson=1.13.1`，`parquet-avro=1.15.2`（其余未统一锁定） | 统一 `parquet.version=1.16.0`（`parquet-{avro,column,common,encoding,hadoop,format-structures}`）与 `parquet-jackson.version=1.16.0` | Iceberg `1.10.2` 必需（参照 `master` `#4378`） |
| **Avro（`amoro-optimizer`）** | 继承传递版本 | 在 `amoro-optimizer/pom.xml` 中管理 `avro.version=1.12.1` | Iceberg `1.10.2` Optimizer 序列化必需（参照 `master` `#4378`） |
| **CGLIB** | `cglib.version=2.2.2` | `cglib.version=3.3.0` | 对齐 `master`，规避旧 ASM 3.3 无法解析 Java 17 字节码（classfile v61） |
| **Standalone Optimizer 日志绑定** | `log4j-slf4j-impl`（SLF4J 1.x） | `log4j-slf4j2-impl`（SLF4J 2.x） | `dev` 已升级 SLF4J `2.0.17`，消除启动 `No SLF4J providers were found` |
| **Maven Enforcer 插件** | 未配置 | 引入 `maven-enforcer-plugin`：① `requireJavaVersion` `[17,)`；② `bannedDependencies` 禁用 `log4j-to-slf4j`、`log4j-slf4j-impl`、`slf4j-log4j12`、`slf4j-simple`、`slf4j-nop`、`slf4j-jdk14` | 防止回退到 JDK 11 或重新引入 SLF4J 1.x 冲突绑定 |
| **Surefire / Compiler / Javadoc JVM 参数** | 仅 `amoro-optimizer-spark` 有零散 `--add-exports` | 根 `pom.xml` 定义 `jvm.module.opens`、`jvm.module.exports`、`amoro.surefire.baseArgLine`，Compiler/Javadoc 统一注入 3 项 `--add-exports`；`amoro-optimizer-spark` 合并而非覆盖父 POM `argLine` | 保证 JDK 17 下编译、文档生成与所有单测稳定通过 |
| **`.mvn/jvm.config`** | 仅有 GC 与 `--enable-native-access` | 补充 `jdk.compiler` 必要 `--add-exports`（供 `google-java-format 1.7` 在 JDK 17 运行，实测验证） | 确保 `./mvnw validate` 与 `dev/reformat` 在 JDK 17 下通过且零无关格式漂移 |
| **JaCoCo** | `maven-jacoco-plugin.version=0.8.7` | JDK 17 实测验证；如出现 classfile v61 插桩报错则升级至 `0.8.12` | 避免 JDK 17 测试覆盖率插桩失败 |
| **`amoro-producer` Spark 3.2.1 支持** | 存在 `producer-paimon-0.9.0` profile（Spark `3.2.1` + Paimon `0.9.0` + SLF4J `1.7.30`） | **移除** `producer-paimon-0.9.0` profile 及对应编译/文档/Spark 3.2.1 专用单测残留，保留 Spark `3.5.4` + Paimon `1.3.2` | 明确废弃 Spark 3.2.1 编译支持 |

### 2.2 明确锁定的非变更核心依赖（Strict Freeze）

以下组件版本在本次升级中 **保持与 `dev` 当前版本完全一致，禁止顺带升级**：

- Paimon：`1.4.2`（`amoro-producer`：`1.3.2`）
- Spark：`3.5.4`（`spark-3.5` profile 保持现有语义，不升级 Spark 4.1）
- Flink：`1.20.3`
- Scala：`2.12.15`（`scala.binary.version=2.12`）
- Hadoop：`3.4.2`
- Hive：`3.1.3`
- Javalin：`5.6.5` / Jetty：`11.0.26`
- SLF4J：`2.0.17` / Log4j：`2.20.0`
- `amoro-shade-thrift`：`0.25.0-0.9-SNAPSHOT`
- `fabric8-kubernetes-client`：`6.13.5`
- `amoro-web` 前端工具链（Vue 3.5 / Element Plus 2.14.8 / Vite 8 / Node 22 / pnpm 9.6）

---

## 3. Commands（可执行命令清单）

所有命令默认在 **JDK 17**（本机 `JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home`）环境下执行：

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"

# 0. 检查 JDK 版本（必须为 17+）
java -version && ./mvnw -v

# 1. 代码规范与格式化校验（Checkstyle + Spotless）
./mvnw validate

# 2. 自动格式化（仅格式化 dev 活跃模块）
./dev/reformat

# 3. 生产出包脚本（编译打包并将 apache-amoro-*-bin.tar.gz 复制到 output/）
./build.sh

# 4. 全模块编译与单元测试（跳过前端加速后端回归）
./mvnw clean test -Pskip-dashboard-build -Pspark-3.5,scala-2.12 -B -ntp

# 5. 全模块验证（含 Apache RAT 许可检查、Enforcer 规则与完整打包）
./mvnw clean verify -Pspark-3.5,scala-2.12 -B -ntp

# 6. 分模块定向回归（按依赖顺序）
./mvnw test -pl amoro-common -Pspark-3.5,scala-2.12 -B -ntp
./mvnw test -pl amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive -am -Pspark-3.5,scala-2.12 -B -ntp
./mvnw test -pl amoro-format-paimon -am -Pspark-3.5,scala-2.12 -B -ntp
./mvnw test -pl amoro-ams -am -Pskip-dashboard-build -Pspark-3.5,scala-2.12 -B -ntp
./mvnw test -pl amoro-optimizer/amoro-optimizer-common,amoro-optimizer/amoro-optimizer-standalone,amoro-optimizer/amoro-optimizer-flink,amoro-optimizer/amoro-optimizer-spark -am -Pspark-3.5,scala-2.12 -B -ntp
./mvnw test -pl amoro-producer -am -Pspark-3.5,scala-2.12 -B -ntp

# 7. 单独构建 amoro-producer fat JAR（Spark 3.5 + Paimon 1.3.2）
./mvnw clean package -pl amoro-producer -am -Pspark-3.5,scala-2.12 -DskipTests -B -ntp

# 8. 依赖清单校验与刷新
./dev/dependencies.sh --check
./dev/dependencies.sh --replace

# 9. 运行时冒烟（使用 build.sh 产出的 output/apache-amoro-*-bin.tar.gz 解压目录）
${AMORO_HOME}/bin/ams.sh start-foreground
${AMORO_HOME}/bin/optimizer.sh start-foreground 1024 -a thrift://127.0.0.1:1261 -p 1 -g local
```

---

## 4. Project Structure & Change Map（项目结构与改动地图）

```text
.mvn/jvm.config                                 → 补充 JDK 17 构建期必需的 jdk.compiler --add-exports（保障 Spotless/GJF 1.7 运行）
pom.xml                                         → 默认 Java 17 编译配置、JVM opens/exports、Surefire baseArgLine、Enforcer 门禁（JDK≥17 + 日志冲突禁令）、Iceberg 1.10.2 + Parquet 1.16.0 + CGLIB 3.3.0、清理 java8/java11 profile
build.sh                                        → 移除 -P java11，补充 JDK 17 校验并确保产包命令与新 POM 一致
dev/reformat                                    → 适配 dev 实际存在的模块与 profile（移除不存在的 spark-3.3 等失效参数）
dev/dependencies.sh & dev/deps/                 → 移除已停止的 hadoop2 清单检查，同步刷新 spark-3.5 依赖清单
README.md                                       → 更新 JDK 17 构建要求说明

amoro-common/                                   → 继承根 POM JDK 17 与 Surefire opens/exports；验证 Kerberos 反射（TableMetaStore.java）
amoro-format-iceberg/
  pom.xml                                       → 跟随 Iceberg 1.10.2 升级配置
  src/test/.../IcebergRewriteExecutorTest.java  → 移植 #4338：posSchema 改为 MetadataColumns.DELETE_FILE_PATH / DELETE_FILE_POS
amoro-format-mixed/
  pom.xml                                       → 仅含 amoro-mixed-hive；跟随 Iceberg 升级配置
  amoro-mixed-hive/src/main/.../AdaptHiveGenericParquetReaders.java
                                                → 移植 #4378：super(types, readers) → super(readers)
  amoro-mixed-hive/src/main/.../AdaptHiveParquetReader.java
                                                → 移植 #4378：model.setPageSource(pages, rowPosition) → model.setPageSource(pages)
amoro-format-paimon/                            → 继承根 POM Surefire argLine（保留现有 classpathDependencyExcludes）
amoro-ams/
  pom.xml                                       → 移植 #4378 Iceberg 1.10.2 依赖管理
  src/test/.../TestMaintenanceIcebergCompatibility.java
                                                → 移植 #4378 兼容性测试（仅保留 AdaptHiveGenericParquetReaders 用例）
amoro-optimizer/
  pom.xml                                       → 移植 #4378：管理 avro.version=1.12.1 与 iceberg-api / iceberg-bundled-guava
  amoro-optimizer-common/src/test/.../TestIcebergTaskSerialization.java
                                                → 移植 #4378：验证 Iceberg 1.10.2 + Avro 1.12.1 下 DataFile 序列化往返
  amoro-optimizer-standalone/pom.xml            → 移植 #4336：log4j-slf4j-impl → log4j-slf4j2-impl
  amoro-optimizer-flink/src/main/.../FlinkExecutor.java
                                                → 移植 #4378：taskCancellationTimeoutMs(...) 兼容 Flink 1.20 Duration 类型
  amoro-optimizer-flink/src/test/.../TestFlinkExecutor.java
                                                → 移植 #4378：补充 testTaskCancellationTimeoutAcrossFlinkVersions 单测
  amoro-optimizer-spark/pom.xml                 → 修复 Surefire <argLine>：合并 @{argLine} ${amoro.surefire.baseArgLine} --add-exports=java.base/sun.nio.ch=ALL-UNNAMED
amoro-producer/
  pom.xml                                       → 移除 producer-paimon-0.9.0 profile（Spark 3.2.1 + Paimon 0.9.0 + SLF4J 1.7.30）
  README.md                                     → 移除 Spark 3.2.1 / Paimon 0.9.0 构建说明，注明最低 JDK 17 与 Spark 3.5+
  src/test/scala/.../PaimonSnapshotRuntimeTest.scala
                                                → 清理 Spark 3.2.1 / Paimon 0.9.0 过期兼容断言

dist/
  pom.xml                                       → 移植 #4378 Iceberg 1.10.2 dependencyManagement（保留 dev 已有的 jetty-bom）
  src/main/amoro-bin/bin/load-config.sh         → 移植 #4385：get_java_major_version() + JAVA_MAJOR 导出 + JDK < 17 快速失败
  src/main/amoro-bin/bin/ams.sh                 → 移植 #4385（追加 krb5 --add-opens）+ 升级为 JDK 17 -Xlog:gc* 轮转参数
  src/main/amoro-bin/bin/optimizer.sh           → 修复版本检测使用 $JAVA_RUN；补齐 krb5 --add-opens；JDK < 17 快速失败
  src/main/amoro-bin/bin/update_amoro.sh        → 改为 ${JAVA_HOME:-/data/work/frame/jdk-17}

.github/workflows/
  core-hadoop3-ci.yml                           → 升级为 JDK 17 + Spark 3.5，更新 paths（含 amoro-producer，移除不存在模块）
  deps.yml                                      → 升级 JDK 矩阵至 '17'
  openapi-sdk-ci.yml                            → 确认 JDK '17' 与命令匹配
  core-hadoop2-ci.yml / trino-ci.yml            → 清理删除
```

---

## 5. Code Style & Reference Snippets（规范与关键实现示例）

所有源码文件保留 Apache License 2.0 文件头，Java 代码遵循 `google-java-format 1.7`（Spotless）与 `tools/maven/checkstyle.xml`，Scala 代码遵循 `tools/maven/scalafmt.conf`。

- **Root `pom.xml`**：设置 `<java.source.version>17</java.source.version>`、`<java.target.version>17</java.target.version>`，在 `pluginManagement` 中给 `maven-compiler-plugin`、`maven-javadoc-plugin` 配置 `--add-exports`，给 `maven-surefire-plugin` 配置 `<argLine>@{argLine} ${amoro.surefire.baseArgLine}</argLine>`（保留 JaCoCo `@{argLine}` 迟绑定）。
- **Shell 脚本**：`load-config.sh` 统一提供 `get_java_major_version()` 与 `JAVA_MAJOR >= 17` 门禁；`ams.sh` 使用 `-Xlog:gc*,gc+heap*,gc+metaspace*:file=${AMORO_LOG_DIR}/gc-%t.log:time,level,tags:filecount=10,filesize=10M` 替代已废弃的 JDK 8 GC 日志参数，并包含 `--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED`。
- **Java 适配**：参考 `master` `#4378` 的最小定向改动，不做存量代码语法改写。

---

## 6. Testing Strategy（测试与验证策略）

1. **单元测试与集成测试**：JUnit 5 / 现有 JUnit 4 用例、`DerbyPersistence`、`AMSServiceTestBase`、`amoro-producer` Scala 测试；移植/新增 `TestMaintenanceIcebergCompatibility`（Hive reader）、`TestIcebergTaskSerialization`、`TestFlinkExecutor.testTaskCancellationTimeoutAcrossFlinkVersions`、`IcebergRewriteExecutorTest` 修复。
2. **门禁验证**：JDK 17 下 `./mvnw validate`、`apache-rat:check`、`javap -v` classfile version 61 抽检；JDK 11 下验证 `maven-enforcer-plugin` 明确拦截；Shell 脚本 `bash -n` 与模拟 JDK 11 / 真实 JDK 17 启动行为验证。
3. **运行时冒烟（Layer 2）**：解压 `./build.sh` 产出的 `apache-amoro-*-bin.tar.gz`，在 JDK 17 下启动真实 AMS 与 Standalone Optimizer，验证零 `--add-opens` 反射报错、零 GC 参数告警、零 SLF4J 冲突、Dashboard/REST API 可访问、Optimizer 成功注册心跳，并验证 Iceberg `1.10.2` / Paimon `1.4.2` / `amoro-producer`（Spark `3.5`）核心链路。

---

## 7. Boundaries（边界约束）

- **Always**：基于 `feature/upgrade-jdk17`（源自 `dev`）工作；仅暂存任务相关文件；新文件带 Apache 2.0 头；变更第三方依赖时同步检查 `LICENSE-binary` / `NOTICE-binary` 与 `dev/deps/`；所有验证命令和结果如实记录。
- **Ask first**：升级 `spotless-maven-plugin`/`google-java-format` 主版本（可能引起全库格式变化）、升级冻结清单中的任何核心依赖、修改数据库 Schema、推送远端分支。
- **Never**：跳过/删除失败测试或弱化断言以凑绿灯；升级冻结列表中的组件或修改 Docker/Helm；批量改写存量业务代码为 Java 17 语法；保留 `producer-paimon-0.9.0` 或 `log4j-slf4j-impl`。

---

## 8. Success Criteria（可测试的验收标准）

### Layer 1：构建与自动化验收（合入 `dev` 前必过）

- [ ] **SC-1**：JDK 17 下 `./mvnw clean verify -Pspark-3.5,scala-2.12 -B -ntp` 通过；JDK 11 下被 `maven-enforcer-plugin` 明确拦截；抽检产物 classfile major version 为 `61`。
- [ ] **SC-2**：JDK 17 下 `./build.sh` 成功在 `output/` 产出 `apache-amoro-*-bin.tar.gz` 与 `amoro-producer` Spark 3.5 fat JAR。
- [ ] **SC-3**：所有 `dev` 活跃模块在 JDK 17 下单元测试通过（Surefire 确认实际运行用例，记录既有 `dev` 基线已知环境类失败如 Docker 不可用时的精确边界）。
- [ ] **SC-4**：JDK 17 下 `./mvnw validate`（Checkstyle + Spotless）和 `apache-rat:check` 通过，无大面积无关格式 diff。
- [ ] **SC-5**：`pom.xml` 无 `java8`/`java11` profile；`amoro-producer` 无 `producer-paimon-0.9.0`/Spark `3.2.1`/SLF4J `1.7.30`；无 `log4j-slf4j-impl` 依赖；`dist/.../bin/*.sh` 无 JDK 11 硬编码。
- [ ] **SC-6**：`.github/workflows/` 已同步更新至 JDK 17 + Hadoop 3 + Spark 3.5 并移除 `core-hadoop2-ci.yml` 与 `trino-ci.yml`。

### Layer 2：运行时冒烟验收（生产上线前必过）

- [ ] **SC-7**：JDK 17 下解压产出 tar 包拉起 AMS 与 Standalone Optimizer，进程就绪且心跳在线，日志零 `InaccessibleObjectException`、零 GC 参数告警、零 SLF4J 冲突，GC 日志按 `-Xlog:gc*` 正常生成。
- [ ] **SC-8**：JDK 17 下验证 Iceberg `1.10.2` 表读写/优化、Paimon `1.4.2` 表读写/优化及 `amoro-producer`（Spark `3.5`）核心链路通过。

---

## 9. Out of Scope (Deferred)

1. Docker 镜像（`docker/*`）升级至 Java 17。
2. Helm Charts（`charts/amoro/*`）升级。
3. 非 Iceberg 核心组件大版本升级（Spark `4.1`、Javalin `6`/Jetty `12`、Paimon 升级、Hadoop `3.4.3`、`fabric8 7.4.0`）。
4. 存量业务代码 Java 17 语法重构（含回滚 `4cb730293` 中的语法降写）。
5. 恢复 `dev` 已裁剪的社区模块（`hudi`/`lance`/`mixed-flink`/`mixed-spark`/`mixed-trino`/`mcp-server`）。

---

## 10. Resolved Decisions（原 Open Questions 已全部确认）

1. **`update_amoro.sh` JDK 17 路径**：采用 `export JAVA_HOME="${JAVA_HOME:-/data/work/frame/jdk-17}"`。
2. **Iceberg 模块版本策略**：优先验证全模块统一升级至 `1.10.2`；仅当 `amoro-mixed-hive` 出现底层 API 冲突时回退为 `master` 的 `1.10.2` + `1.8.1` 拆分。
3. **失效 CI 工作流清理**：删除 `core-hadoop2-ci.yml` 与 `trino-ci.yml`，`core-hadoop3-ci.yml` 与 `deps.yml` 对齐 `dev` 的 JDK 17 + Hadoop 3 + Spark 3.5（含 `amoro-producer`）。
4. **实施分支与本机 JDK 17**：独立 worktree `../amoro-wt/upgrade-jdk17`（分支 `feature/upgrade-jdk17`，基线 `dev` `b486a739a`），计划文档写入 `tasks/plan-jdk17-upgrade.md` 与 `tasks/todo-jdk17-upgrade.md`，本机验证使用 `zulu-17.jdk`（OpenJDK `17.0.20.1`）。
