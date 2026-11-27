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

# Implementation Plan: `dev` 分支升级 JDK 17 与 Iceberg 1.10.2

Source spec: [SPEC-dev-jdk17-upgrade.md](../SPEC-dev-jdk17-upgrade.md)  
Task list: [tasks/todo-jdk17-upgrade.md](./todo-jdk17-upgrade.md)  
Worktree / Branch: `/Users/conradjam/codes/javaProjects/amoro-wt/upgrade-jdk17` (`feature/upgrade-jdk17`, base `dev` `b486a739a`)  
Local JDK 17: `/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home` (`17.0.20.1`)

## Overview

在独立 worktree `feature/upgrade-jdk17` 上，以低风险、可逐段验证的垂直/依赖顺序完成 `dev` 分支的 JDK 17 底座切换与 Iceberg `1.10.2` 跟随升级：先打通根构建、Spotless/Checkstyle 与 Enforcer 门禁（风险前置），再完成 Iceberg `1.10.2` + Parquet `1.16.0` + Avro `1.12.1` 升级与适配，随后收口 Optimizer 日志/Surefire 参数并废弃 `amoro-producer` 的 Spark `3.2.1` 支持，接着升级 `build.sh` 与 ECS 运行脚本、同步 CI 与依赖清单，最终完成全量构建验证及真实 JDK 17 下 AMS + Standalone Optimizer 运行时冒烟。

## Dependency Graph

```text
[Task 1] 根构建切 JDK 17 (.mvn/jvm.config + pom.xml + Enforcer + CGLIB 3.3.0)
    │
    ├──► [Task 2] Iceberg 1.10.2 + Parquet 1.16.0 + Avro 1.12.1 依赖与代码适配
    │         │
    │         ├──► [Task 3] Optimizer 收口 (standalone slf4j2 + spark surefire argLine + flink executor)
    │         │
    │         └──► [Task 4] amoro-producer 废弃 Spark 3.2.1 (producer-paimon-0.9.0) 并验证 JDK 17
    │
    ├──► [Task 5] 打包与 ECS 运行脚本升级 (build.sh + load-config.sh + ams.sh + optimizer.sh + update_amoro.sh)
    │
    └──► [Task 6] CI 工作流同步与依赖/许可清单收口 (.github/workflows + dev/reformat + dev/deps + LICENSE-binary)
              │
              ▼
         [Task 7] 全量 JDK 17 构建、单测、Validate、Enforcer 负向校验与字节码主版本抽检
              │
              ▼
         [Task 8] 产出 tar 包 JDK 17 运行时冒烟 (AMS + Standalone Optimizer + Iceberg/Paimon/Producer)
```

## Architecture Decisions

1. **Spotless / `google-java-format 1.7` 零格式漂移策略**：先通过在 `.mvn/jvm.config` 添加 `jdk.compiler` 导出参数（`api`, `file`, `parser`, `tree`, `util`）让现有 `spotless-maven-plugin 2.27.2` + `google-java-format 1.7` 在 JDK 17 下直接运行，避免升级格式化器导致数百文件无关变更。
2. **Surefire `@{argLine}` 迟绑定保留 JaCoCo**：根 `pom.xml` 中 `maven-surefire-plugin` 使用 `<argLine>@{argLine} ${amoro.surefire.baseArgLine}</argLine>`，`amoro-optimizer-spark/pom.xml` 同样合并 `@{argLine} ${amoro.surefire.baseArgLine} --add-exports=java.base/sun.nio.ch=ALL-UNNAMED`，防止子模块覆盖导致 `--add-opens` 或 JaCoCo agent 丢失。
3. **Iceberg 全模块优先统一 `1.10.2`**：由于 `dev` 已移除 `mixed-spark`/`mixed-flink`/`mixed-trino`，先测试全模块统一 `iceberg.version=1.10.2`（配合 `parquet.version=1.16.0`、`avro.version=1.12.1`）。仅当 `amoro-mixed-hive` 出现无法轻量适配的 `1.10.2` 破坏性变更时，才回退到 `master`（`#4378`）的 `iceberg.version=1.10.2` + `connector-iceberg.version=1.8.1` 拆分。
4. **Enforcer 双重门禁**：使用 `maven-enforcer-plugin` 在 `validate`/`verify` 阶段强制 `requireJavaVersion=[17,)` 与 `bannedDependencies`（禁用 `log4j-to-slf4j`、`log4j-slf4j-impl`、`slf4j-log4j12`、`slf4j-simple`、`slf4j-nop`、`slf4j-jdk14`），从源头杜绝 JDK 11 回退和 SLF4J 1.x 混入。
5. **`dev` 已知基线失败与本次改动隔离**：参考主工作区既有记录，若全量 `amoro-ams` 测试中出现非本次改动导致的既有环境类失败（如 Docker 不可用测试），须逐一核查失败栈并对照基线给出明确证据，不得盲目跳过或弱化测试。

## Task List（索引，完整验收与验证命令见 `tasks/todo-jdk17-upgrade.md`）

### Phase 1: Foundation（JDK 17 构建底座，高风险前置）
- [x] **Task 1**：根 POM、`.mvn/jvm.config`、`dev/reformat`、`README.md` 全面切换至 JDK 17（含 Enforcer 门禁与 CGLIB `3.3.0`）

### Checkpoint 1: Foundation
- [x] JDK 17 下 `./mvnw validate` 全 17 模块通过、JDK 11 下被 Enforcer 拦截（`amoro-common` 单测受私有快照 `amoro-shade-thrift:0.25.0-0.9-SNAPSHOT` 缺失阻塞，留待内网环境执行）

### Phase 2: Iceberg 1.10.2、Optimizer 与 Producer
- [x] **Task 2**：升级 Iceberg 至 `1.10.2` + connector `1.8.1`（含 Parquet `1.16.0`、Avro `1.12.1`、`AdaptHive*ParquetReader*`、`IcebergRewriteExecutorTest` 与兼容性回归测试）
- [x] **Task 3**：收口 Optimizer 模块（`standalone` 切 `log4j-slf4j2-impl`、`spark` 合并 Surefire `argLine`、`flink` 移植 `FlinkExecutor` `Duration` 兼容与测试）
- [x] **Task 4**：`amoro-producer` 正式废弃 Spark `3.2.1`（移除 `producer-paimon-0.9.0` profile、清理文档与过期断言）并在 JDK 17 下 `clean verify` 全绿（272 tests, 0 failures, 174MB fat JAR）

### Checkpoint 2: Core Modules
- [x] `amoro-producer`、`amoro-openapi-sdk`（Java classfile major version `61`）与全 17 模块 `./mvnw validate` 通过
- [ ] 内网 Nexus 环境下补跑 `amoro-common`、`amoro-format-iceberg`、`amoro-mixed-hive`、`amoro-format-paimon`、`amoro-optimizer/*`、`amoro-ams` 单测（需 `amoro-shade-thrift:0.25.0-0.9-SNAPSHOT`）

### Phase 3: Scripts, CI & Dependency Manifests
- [x] **Task 5**：更新打包与 ECS 运行脚本（`build.sh`、`load-config.sh`、`ams.sh`、`optimizer.sh`、`update_amoro.sh`），已实测 JDK 11 拦截、JDK 17 放行与真实 HotSpot `-Xlog:gc*` + `--add-opens`
- [x] **Task 6**：同步 `.github/workflows/` CI 配置（升级 JDK 17、移除 `core-hadoop2-ci.yml` 与 `trino-ci.yml`）、更新 `dev/dependencies.sh` 并补齐 JTS 二进制许可（`./dev/dependencies.sh --replace` 刷新 `dependencies-hadoop-3-spark-3.5` 需内网 Nexus）

### Checkpoint 3: Full Verification & Smoke Test
- [ ] **Task 7**：内网 Nexus 环境补跑 `./build.sh` 全包构建、剩余后端模块单测与 `./dev/dependencies.sh --replace`
- [ ] **Task 8**：内网/测试环境解压产出 tar 包执行 JDK 17 运行时冒烟（AMS + Standalone Optimizer + Iceberg/Paimon/Producer）

## Risks and Mitigations

| 风险 | 影响 | 缓解策略 |
|---|---|---|
| `google-java-format 1.7` 在 JDK 17 上报 `IllegalAccessError` | 高（阻断 `validate`） | Task 1 优先在 `.mvn/jvm.config` 添加 `jdk.compiler` `--add-exports` 并实跑 `./mvnw validate` 验证 |
| `jacoco-maven-plugin 0.8.7` 对 Java 17 字节码（v61）插桩报错 | 中（阻断 `test`） | Task 1 实跑 `amoro-common` 单测立刻暴露；若失败则升级至 `0.8.12` |
| `amoro-format-iceberg` / `amoro-mixed-hive` 与 Iceberg `1.10.2` 存在未预见 API 变更 | 高 | Task 2 先编跑这两个模块；若存在较大 API 断裂则按 `master` `#4378` 回退为 `connector-iceberg.version=1.8.1` + AMS/Optimizer `1.10.2` |
| `scala-maven-plugin 4.8.1` + Scala `2.12.15` 在 JDK 17 下编译 `amoro-producer` 报目标字节码参数冲突 | 中 | Task 4 专项验证 `amoro-producer` 编译、单测与 shade fat JAR 打包 |
| `amoro-optimizer-spark` 或 `amoro-ams` 单测在 JDK 17 缺少额外 `--add-opens` | 中 | Task 3 / Task 7 逐模块跑 Surefire 并捕获任何 `InaccessibleObjectException` 补充至 `jvm.module.opens` 与 `ams.sh`/`optimizer.sh` |
| `dev/dependencies.sh` 依赖的 `hadoop2` profile 仍被脚本遍历导致失败 | 中 | Task 6 同步更新 `dev/dependencies.sh` 移除已停止的 `hadoop2` 循环并刷新 `dependencies-hadoop-3-spark-3.5` |
