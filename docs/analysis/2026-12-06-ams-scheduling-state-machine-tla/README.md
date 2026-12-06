<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance with
 - the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# AMS 任务调度状态机全量审计与 TLA+ 形式化验证套件（Route A 基线）

本目录沉淀基于 `dev` 分支（基准提交 `b2871f13d`）对 `amoro-ams` 任务调度体系的全量显式/隐式状态机源码审计报告、Leslie Lamport **TLA+** 数学验证模型及 **Route A（一步到位声明式控制面重构）** 架构契约基线。

## 目录结构

| 文件 | 说明 |
|---|---|
| [01-implicit-state-machines-audit.md](./01-implicit-state-machines-audit.md) | `amoro-ams` 三轨调度架构、4 套显式状态机、12 套隐藏隐式状态机及 `L1-L8` 锁序死锁证明 |
| [02-tla-formal-verification-and-route-a-blueprint.md](./02-tla-formal-verification-and-route-a-blueprint.md) | TLA+ 形式化建模设计、TLC 穷举找出的 15 条 `dev` 最短反例轨迹与 Route A 声明式控制面重构蓝图 |
| [tla/AmoroOptimizingStateMachine.tla](./tla/AmoroOptimizingStateMachine.tla) | 核心自优化状态机规约（`TableRuntime` × `OptimizingQueue` × `TaskRuntime` × `NestedSqlSession` × `CommitGuard` × `TableBlocker`） |
| [tla/AmoroHAShardingFencing.tla](./tla/AmoroHAShardingFencing.tla) | 多节点 HA 租约、Bucket 分片迁移、`OptimizerKeeper` 与湖表提交 Fencing 规约 |
| [tla/AmoroDualTrackProcess.tla](./tla/AmoroDualTrackProcess.tla) | `ProcessService` 通用维护流与自优化轨同表快照竞争规约 |
| [tla/AmoroOptimizingStateMachine_Fixed.cfg](./tla/AmoroOptimizingStateMachine_Fixed.cfg) | 核心自优化模块 `TARGET_FIXED` 穷举模型检验配置（含 Safety + Temporal Liveness） |
| [tla/AmoroHAShardingFencing_Fixed.cfg](./tla/AmoroHAShardingFencing_Fixed.cfg) | HA 分片与 Fencing 模块 `TARGET_FIXED` 穷举模型检验配置 |
| [tla/AmoroDualTrackProcess_Fixed.cfg](./tla/AmoroDualTrackProcess_Fixed.cfg) | 双轨通用流程模块 `TARGET_FIXED` 穷举模型检验配置 |
| [tla/run-tlc-verification.sh](./tla/run-tlc-verification.sh) | 一键运行 `TARGET_FIXED` 全状态穷举验证与 `DEV_AS_BUILT` 15 项反例复现的可复现脚本 |
| [03-tlc-counterexample-traces.md](./03-tlc-counterexample-traces.md) | 官方 `tlc2.TLC` 实机生成的 15 条 `DEV_AS_BUILT` 最短反例路径摘要 |
| [04-control-plane-refactoring-comparison-and-evidence.md](./04-control-plane-refactoring-comparison-and-evidence.md) | 声明式调度控制面重构全景对比、第一性原理释义、15+1 项缺陷根除对照、10 万表性能实测与 531/531 全量验收证据 |

## 快速复现验证

```bash
# 如本地已有 tla2tools.jar 可通过环境变量指定；否则脚本将自动下载至临时目录
TLA2TOOLS_JAR=/path/to/tla2tools.jar \
  ./docs/analysis/2026-12-06-ams-scheduling-state-machine-tla/tla/run-tlc-verification.sh
```
