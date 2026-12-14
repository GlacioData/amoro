---
title: "Paimon"
url: paimon-format
aliases:
    - "formats/paimon"
menu:
    main:
        parent: Formats
        weight: 200
---
<!--
 - Licensed to the Apache Software Foundation (ASF) under one or more
 - contributor license agreements.  See the NOTICE file distributed with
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
# Paimon Format

Paimon format refers to [Apache Paimon](https://paimon.apache.org/) table.
Paimon is a streaming data lake platform with high-speed data ingestion, changelog tracking and efficient real-time analytics.

By registering Paimon's catalog with Amoro, users can view information such as Schema, Options, Files, Snapshots, DDLs, Compaction information, and more for Paimon tables.
To operate on Paimon tables with SQL, use an external Spark or Flink client with the Paimon connector. See [Spark Getting Started](../spark-getting-started/) or [Flink Getting Started](../flink-getting-started/) for connector setup. Configure the engine to use the same Paimon catalog and warehouse registered with Amoro, including its metastore and storage access settings.

For registering catalog operation steps, please refer to [Managing Catalogs](../managing-catalogs/).

### 运行时表默认属性

在 Amoro 的 Paimon Catalog 中，所有以 `table-default.` 开头的属性都会作为表默认属性，
例如：

```properties
table-default.scan.manifest.parallelism=4
table-default.write-buffer-size=32mb
table-default.num-sorted-run.compaction-trigger=7
table-default.self-optimizing.min-plan-interval=18000000
```

加载已有主键表和 Append 表时，Amoro 去掉 `table-default.` 前缀，逐项补充表自身尚未
配置的属性，创建带有这些默认值的原生表内存副本，供当前表的刷新和优化规划使用。
例如 `table-default.write-buffer-size` 会注入为原生表的 `write-buffer-size`，不再局限于
Manifest 扫描并行度。表自身的配置始终优先于 Catalog 默认值；两者均未配置时沿用
Paimon 原生默认值。表元数据中已有的属性也遵循此优先级，不会被 Catalog 默认值覆盖。

默认属性名不能为空，空名称会在 Catalog 初始化时报错。所有默认属性值均原样传递，
按 Paimon 或 Amoro 对该表参数的定义解析和使用，不为单个参数单独规范化或提前校验。
加载表时，缺失属性通过 Paimon 原生动态参数和 schema 校验；不可变属性（例如
`merge-engine`、`bucket-key`）不能通过运行时默认值修改。表中已有参数对应的默认值
不会应用，也不会参与这次原生校验。注入不会把 Catalog 专用参数变为表参数。

运行时注入不会写回 Paimon 表元数据，也不会修改 Catalog 缓存中的原始表。沿用现有
Catalog 更新机制，修改或移除默认值后，后续表加载采用新配置；已创建的扫描、正在执行
的规划和已下发任务保持原有配置。通过 Catalog 重新加载当前表的回调也应用该默认值。
注入沿用本次加载的 schema，不因扫描快照或时间参数重新绑定历史 schema。
历史健康分析重新绑定历史 schema 的扫描不在此运行时注入范围内。

`scan.manifest.parallelism` 限制单次扫描内部的 Manifest 并行度，用于降低并行物化的
内存峰值；它不会减少需要扫描的 Manifest 总量，也不是整个 AMS 的重扫描并发上限。
不要仅凭线程池总线程数判断是否生效，应检查加载后的原生表
`store().newScan().parallelism()`。

{{< hint info >}}
If you want to use S3 or OSS, please download the 
[S3](https://repo.maven.apache.org/maven2/org/apache/paimon/paimon-s3/0.5.0-incubating/paimon-s3-0.5.0-incubating.jar), 
[OSS](https://repo.maven.apache.org/maven2/org/apache/paimon/paimon-oss/0.5.0-incubating/paimon-oss-0.5.0-incubating.jar) 
package and put it in the 'lib' directory of the Amoro installation package.
{{< /hint >}}

## Self-optimizing for BUCKET_UNAWARE tables

Amoro can automatically merge small files for Paimon AppendOnly tables whose bucket
is set to `-1` (the `BUCKET_UNAWARE` mode). This AppendOnly planner does not handle
primary-key tables or tables with a fixed positive bucket count. Eligible primary-key
tables use the independent planner described below.

### Enable the lifecycle plugin

The Paimon `FormatLifecyclePlugin` (`name: paimon`) is configured in
`$AMORO_CONF_DIR/plugins/lifecycle-plugins.yaml` under `lifecycle-plugins:`:

```yaml
lifecycle-plugins:
  - name: paimon
    enabled: true
    priority: 100
    properties:
      optimizing.enabled: "true"
```

The plugin provides two distinct kill-switches for grey-scale rollout:

* Top-level `enabled: false` disables registration of the entire `paimon`
  `FormatLifecyclePlugin`, so neither self-optimizing nor any Paimon maintenance
  actions (`sync-table-meta`, `expire-snapshots`, `clean-orphans`) run.
* `properties.optimizing.enabled: "false"` disables only `REWRITE_DATA`
  self-optimizing (`PaimonFormatLifecyclePlugin.isOptimizingEnabled(TableFormat.PAIMON)`
  returns `false`), so the AMS scheduler does not route Paimon tables into optimizing
  while independently enabled maintenance actions (such as `sync-table-meta`,
  `expire-snapshots`, `clean-orphans`) continue to run.

### Table eligibility

The plugin switch only enables Paimon routing. A Paimon table is eligible for
self-optimizing only when both effective table properties are set as follows:

```text
write-only=true
self-optimizing.enabled=true
```

This unified eligibility rule applies to both AppendOnly and primary-key compaction,
and to optimization maintenance actions including snapshot expiration and orphan-file
cleanup. Metadata synchronization is independent of this rule. In addition to the
unified rule, the table must still match the shape supported by its planner: AppendOnly
tables (no primary key) support `bucket=-1` (`BUCKET_UNAWARE`) as well as eligible
`HASH_FIXED` AppendOnly tables; primary-key tables support `HASH_FIXED` or
`HASH_DYNAMIC` and must not enable `pk-clustering-override`.

### Watching progress

Once the plugin and table eligibility are both enabled, each supported Paimon table is
refreshed periodically by the same `TableRuntimeRefreshExecutor` that drives Iceberg.
Each optimizing cycle transitions the table runtime state through:

```
IDLE → PLANNING → OPTIMIZING → COMMITTING → IDLE
```

You can observe this progression on the Dashboard `Optimizing` tab, or by querying
`GET /api/ams/v1/optimize/tables` via the REST API.

Planner 与任务执行器的分派取决于表形态，不能将所有 Paimon 优化任务统一识别为
`OptimizingType.MINOR` 或 `PaimonCompactionExecutorFactory`：

| 表路径 | Planner | 规划结果 `OptimizingType` | `task-executor-factory-impl` |
| --- | --- | --- | --- |
| AppendOnly（`bucket=-1` 或受支持的 `HASH_FIXED`，无主键） | `PaimonOptimizingPlanner` | 根据分区或 bucket 评估结果生成 `MINOR`、`MAJOR` 或 `FULL`；同一轮存在多种候选时，Plan 使用其中最高的类型 | `org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory` |
| 主键表、`HASH_FIXED`/`HASH_DYNAMIC` | `PaimonPrimaryKeyOptimizingPlanner` | 根据下文的主键表单次决策生成 `MINOR`、`MAJOR` 或 `FULL` | `org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory` |

`task-executor-factory-impl` 实际保存对应 Factory 的完整类名。核对运行状态或排查
Optimizer 分派问题时，应先按表形态确认 Planner，再同时检查 Plan 的
`OptimizingType` 和任务携带的 Factory；主键任务不应被分派给 AppendOnly Executor。

The `summary()` of each finished task carries four keys (all byte-level counts):

```
compacted-files, compacted-bytes, produced-files, produced-bytes
```

### Troubleshooting

| Symptom | Likely cause / fix |
| --- | --- |
| Table stays `IDLE` even though many small files exist | Check that the `paimon` `FormatLifecyclePlugin` has `enabled: true` and `optimizing.enabled: "true"` in `$AMORO_CONF_DIR/plugins/lifecycle-plugins.yaml`, then check the effective table properties are `write-only=true` and `self-optimizing.enabled=true`. Finally verify the table shape is supported: an AppendOnly table (no primary key) with `bucket=-1` or an eligible `HASH_FIXED` layout, or a primary-key table using `HASH_FIXED`/`HASH_DYNAMIC` without `pk-clustering-override`. |
| `NoClassDefFoundError: org.apache.paimon.append.AppendCompactCoordinator` in the Optimizer log | `paimon-bundle` jar is missing from the Optimizer distribution `lib/` directory. Rebuild the distribution or drop the jar in manually. |
| `OptimizingCommitException: Paimon commit failed … RuntimeException` | An external writer committed concurrently between plan and commit; AMS will mark this process failed and re-plan automatically on the next tick. No action needed unless it repeats indefinitely. |
| `IllegalStateException: missing required fields (table / taskBytes)` in Optimizer | The task input was truncated or the Planner shipped an empty `PaimonCompactionInput`; usually an upgrade-skew issue. Check that AMS and Optimizer are on the same Amoro version. |
| Table goes `PLANNING → IDLE` immediately | The planner ran `AppendCompactCoordinator.run()` and found zero candidate files. Lower `target-file-size` or `compaction.min.file-num` on the table if you expect more aggressive compaction. |

### Limitations in the first version

* The AppendOnly path supports AppendOnly tables (no primary key) with `bucket=-1`
  (`BUCKET_UNAWARE`) or eligible `HASH_FIXED` buckets.
  Primary-key `HASH_FIXED` and `HASH_DYNAMIC` tables use a separate path and configuration.
* REST Catalog is not tested; FileSystem and Hive Metastore catalogs are the
  tested code paths.
* Paimon-specific metrics (compaction lag, rewrite throughput) are not yet
  exposed to Dashboard — the first version reuses the standard `optimizing_*`
  metric family.

## Paimon 主键表单次规划与执行语义

Paimon 主键表优化仅覆盖同时满足以下条件的表：

* 有效表属性同时为 `write-only=true` 与 `self-optimizing.enabled=true`；
* 存在主键；
* bucket 模式为 `HASH_FIXED` 或 `HASH_DYNAMIC`；
* 未开启 `pk-clustering-override`。

AppendOnly 优化路径、Iceberg 及其他表格式不使用本节策略。

### MINOR、MAJOR 与 FULL

规划器固定读取一次目标 snapshot 的全部 live data files，并为每个
`partition + bucket` 重建 Paimon `Levels`：

```text
R = L0 文件数 + 非空高 level 数
C = num-sorted-run.compaction-trigger
S = num-sorted-run.stop-trigger
N = Paimon 1.4.2 官方 normal CompactStrategy 的 pick() 存在候选
M = N && R > S
```

其中 `N` 不是文件数阈值的近似值。它完整沿用 Paimon 1.4.2 的
Universal、early-full、off-peak、force-up-L0 与 lookup 优先级；规划端按真实执行链最多探测两次 `pick()`。

单次决策顺序如下：

1. 存在 `M`：只规划 MAJOR，并忽略 MINOR interval；
2. 不存在 `M`、存在 `N` 且 MINOR interval 到期：规划全部 `N` 为 MINOR；
3. 否则继续判断既有 FULL interval 与 partition idle 条件；
4. 仍不满足则本轮不规划。

执行映射固定为：

```text
MINOR -> compact(false)
MAJOR -> compact(false)
FULL  -> compact(true)
```

MAJOR 是 Amoro 对“存在 normal compaction 候选且 `R>S`”的高压分类，不是
Paimon FULL compaction。Paimon 的 normal strategy 可能因 size amplification、size ratio、early-full
等规则选择较大的高 level 文件，所以 MAJOR 记录中出现大文件不等于执行了 `compact(true)`。

### MAJOR 单次 bucket 上限

配置项：

```text
paimon-optimizer.primary-key.major.max-bucket-ratio
```

默认有效值为 `0.33`。配置使用十进制精确计算，先按 `RoundingMode.DOWN`
截取两位，再将低于 `0.33` 的值钳制为 `0.33`。例如：

```text
0.302 -> 0.30 -> 0.33
0.339 -> 0.33
0.341 -> 0.34
```

blank、非十进制、`NaN`、无穷或原始值大于 `1.00` 时，本轮主键表规划拒绝执行。
若固定 snapshot 中共有 `A` 个 active buckets，则单次 MAJOR 最多选择：

```text
B = ceil(A * effectiveRatio)
```

候选按以下顺序确定性排序后取前 `B` 个：

```text
R DESC
physical file count DESC
file size DESC
serialized partition bytes unsigned ASC
bucket ASC
```

主键表 MAJOR 判定不使用额外文件数阈值，也不会读取或兼容已移除的旧阈值配置。

### 升级说明

该修正不提供旧 Paimon 主键 PROCESS payload 的无损接管。升级前应先 drain 或终止旧版本正在运行的
Paimon 主键表优化 PROCESS，再统一升级 AMS 与 Optimizer。重启后每轮直接基于当时捕获的新 snapshot
重新规划，不持久化 bucket cursor、候选文件列表或跨轮公平状态。

升级后应从表属性和 Catalog 默认属性中清理已移除的主键专用启用开关与 MAJOR 文件数阈值。
这些旧属性不再读取、不再输出兼容 WARN，也不能替代统一的 `write-only=true` 与
`self-optimizing.enabled=true` 准入条件。
