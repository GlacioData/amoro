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

# Quickstart & Validation Guide: 面向十万级多格式湖仓表的声明式统一调度控制面

**Feature**: `specs/008-ams-scheduling-control-plane`
**Branch**: `feat/ams-scheduling-control-plane`
**References**: [spec.md](./spec.md) · [plan.md](./plan.md) · [data-model.md](./data-model.md) · [contracts](./contracts/control-plane-spi-and-persistence-contracts.md)

本指南定义可重复执行的端到端验证场景，用于证明新一代声明式控制面满足形式化正确性、十万表规模承载、多格式统一抽象及 15 项历史反例清零的全部验收标准（`SC-001 ~ SC-008`）。

---

## 一、前置环境准备

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home
export MVN_BIN=/Users/SL/software/apache-maven-3.9.11/bin/mvn
# JDK 11+ 运行 amoro-ams Mockito spy 测试必备
export JAVA_TOOL_OPTIONS="-javaagent:${HOME}/.m2/repository/net/bytebuddy/byte-buddy-agent/1.12.19/byte-buddy-agent-1.12.19.jar"
```

在隔离干净的 worktree 中检出集成分支（切勿污染主工作区）：

```bash
git -C /Users/SL/javaProject/amoro worktree add \
  /tmp/amoro-008-verify \
  refs/heads/feat/ams-scheduling-control-plane
cd /tmp/amoro-008-verify
```

---

## 二、验证场景 1：TLA+ 形式化模型全状态穷举门禁（`SC-001`）

每次对状态机转移、冲突矩阵、提交存证或分片协议做任何修改后，首先执行官方 Lamport TLC 全状态穷举检验：

```bash
./specs/008-ams-scheduling-control-plane/tla/verify-nextgen-tla.sh
```

**预期结果**：
- `NextGenReconcileKernel`：`274` 异构状态、深度 `33`，`AllKernelSafety` 与时序活性 `Prop_AlwaysConvergesToIdle` **0 错误**；
- `NextGenMultiFormatCoordinator`：`5,664` 异构状态、深度 `19`，`AllMultiFormatSafety`（覆盖 Iceberg / Paimon / Lance）**0 错误**；
- `NextGenShardedScaleScheduler`：`7,351` 异构状态、深度 `18`，`AllDistributedSafety` **0 错误**；
- 退出码严格为 `0`。

---

## 三、验证场景 2：分 PR 编译、风格门禁与模块回归（`PR-01 ~ PR-07`）

严禁使用 `mvn install` 污染本地 `~/.m2`，统一使用离线非交互模式配合精确模块与测试过滤运行：

```bash
# 1. 代码格式与 Checkstyle 静态门禁 (每个 PR 提交前必跑)
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build \
  -pl amoro-common,amoro-ams,amoro-format-iceberg,amoro-format-mixed,amoro-format-paimon \
  spotless:apply checkstyle:check

# 2. PR-01: amoro-common 控制面契约与多格式 SPI 回归
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build -pl amoro-common \
  -DfailIfNoTests=false -Dtest="org.apache.amoro.controlplane.**" test

# 3. PR-02 ~ PR-05: amoro-ams 持久化 CAS / 单飞邮箱 / 状态机 / 派发环 / HA 与两阶段资源回归
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build -pl amoro-ams -am \
  -DfailIfNoTests=false \
  -Dtest="org.apache.amoro.server.controlplane.**,TestDefaultOptimizingService,TestTableManager,TestDefaultProcessService,TestDataBaseHighAvailabilityContainer" \
  test

# 4. PR-06: Iceberg / Mixed / Paimon 格式生命周期插件与 PublicationProbe / VersionPin 回归
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build \
  -pl amoro-format-iceberg,amoro-format-mixed,amoro-format-paimon -am \
  -DfailIfNoTests=false -Dtest="*LifecyclePlugin*,*CommitGuard*,*PublicationProbe*,*ExpireSnapshot*" \
  test
```

**预期结果**：
- Checkstyle 违例数为 `0`；
- Apache RAT 针对所有新增文件的未批准许可证数为 `0`；
- 各模块测试通过率 `100%`。

---

## 四、验证场景 3：十万表常驻内存与高并发派发基准验证（`SC-002`, `SC-003`）

在 `PR-07` 提供的十万表规模验证套件中模拟 `100,000` 张受管表（`95,000` 冷表 + `5,000` 热表 + `500` 并发异步远程维护作业）：

```bash
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build -pl amoro-ams -am \
  -DfailIfNoTests=false \
  -Dtest="TestControlPlaneHundredThousandTableScale" test
```

**预期量化门禁**：
- `100,000` 张空闲 `TableControlEnvelope`（含 `ConfigProfilePool` 享元）常驻占用 $\le 64\text{ MB}$；
- 全局 `SingleFlightMailBoxScheduler` 中每张表活跃排队实例数 $\le 1$；
- 100 线程并发 `pollTask` P99 延迟 $< 50\text{ ms}$；
- 500 个运行中外部作业场景下 `ReconcileWorker` 线程栈中 `Thread.sleep` 阻塞数为 `0`。

---

## 五、验证场景 4：15 项历史反例混沌故障注入回归（`SC-004 ~ SC-007`）

运行 `PR-07` 混沌验收套件，逐项复现旧 `dev` 分支上由 TLC 捕获的 15 类并发/崩溃场景并断言 `0%` 复现：

```bash
"$MVN_BIN" -o -B -ntp -Pskip-dashboard-build -pl amoro-ams -am \
  -DfailIfNoTests=false \
  -Dtest="TestControlPlaneChaosTlaRegression" test
```

**核心断言清单**：
1. **TLA-01 / 03 / 07**：并发取消与提交竞争 `0` 次幽灵写湖；`CommitReceipt=IN_FLIGHT` 注入崩溃后经 `PublicationProbe` `100%` 收敛回 `IDLE`；
2. **TLA-02 / 04**：外层 JDBC 提交失败回滚后内存与 DB 零偏差；`pollTask` 持久化失败后 `PLANNED` 任务零丢失；
3. **TLA-05 / 15**：同表多把不冲突 `TableBlocker` `100%` 并存；`OPTIMIZE` 锁严格拦截提交；`PLANNING` 与 `RECONCILING_COMMIT` 期间并发过期清理零 NPE 且基准快照 `100%` 存活；
4. **TLA-08 ~ 14**：节点分片迁空（`assignedBuckets = {}`）后旧表卸载率 `100%` 且陈旧世代提交拦截率 `100%`；单次丢租后节点心跳不断且可重选当主；切主健康 Optimizer 误杀数为 `0`；慢启动容器零超发且未认证卡死资源一键释放成功；分片迁移外部作业误杀率为 `0%`；维护任务严格按配置上限完成重试。

---

## 六、验证后清理

```bash
cd /Users/SL/javaProject/amoro
git worktree remove /tmp/amoro-008-verify
```
