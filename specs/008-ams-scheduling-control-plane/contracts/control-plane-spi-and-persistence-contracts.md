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

# Phase 1 Contracts: 控制面 SPI、持久化 CAS SQL、Thrift 透传与兼容性契约

**Feature**: `specs/008-ams-scheduling-control-plane`
**Branch**: `feat/ams-scheduling-control-plane`

本文档锁定跨模块编译契约（`amoro-common` 公共 SPI）、三库（MySQL / PostgreSQL / Derby）增量持久化与 CAS SQL 契约、Thrift 零破坏透传契约以及多格式（Iceberg / Paimon / Mixed / Hudi / Lance）插件接入红线。

---

## 一、`amoro-common` 控制面核心接口契约（`PR-01`）

依赖铁律：`amoro-format-{iceberg,mixed,paimon,hudi,lance}` $\longrightarrow$ `amoro-common` $\longleftarrow$ `amoro-ams`。**严禁 `amoro-ams` 反向引入任何格式私有类。**

### 1.1 声明式控制面调和原语（`org.apache.amoro.controlplane`）

```java
public interface Controller {
  /** Single idempotent, non-blocking reconcile step. Throws TerminalState to permanently stop. */
  TransitionResult invoke();
}

public enum TransitionResult {
  COMPLETED,   // Single step succeeded; re-evaluate or settle to steady state
  FINISHED,    // Action/process reached terminal state
  UNCOMPLETED, // Async work dispatched or waiting for external/retry progress
  FAILED       // Non-recoverable failure transitioned to FAILED/DRAINING
}

public final class TerminalState extends RuntimeException {
  public static final TerminalState INSTANCE = new TerminalState();
  private TerminalState() {
    super(null, null, false, false); // Zero stack-trace allocation
  }
}

public interface Transition {
  TransitionResult tryTransition();
}
```

### 1.2 统一多格式生命周期插件 SPI（`org.apache.amoro.controlplane.spi`）

```java
public enum TableActionClass {
  REWRITE_DATA,
  BUILD_INDEX,
  EXPIRE_VERSIONS,
  RECLAIM_STORAGE,
  SYNC_METADATA
}

public enum ActionUrgency {
  EMERGENCY(100),
  CRITICAL_BLOCKER(90),
  REWRITE(70),
  INDEX(60),
  NORMAL_MAINTENANCE(40),
  LOW_GC(20);
  // Higher weight wins admission; ties broken deterministically by plugin priorityOrder & wait time.
}

public interface ActionConflictPolicy {
  /**
   * Returns true if candidate action cannot run concurrently with active action on the same table.
   * Global baseline (same actionClass conflict, EXPIRE_VERSIONS vs RECLAIM_STORAGE) is enforced
   * by ActionArbiter before delegating format-specific rules (e.g., Lance REWRITE_DATA vs BUILD_INDEX).
   */
  boolean conflictsWith(ActionDescriptor active, ActionDescriptor candidate);
}

public interface CommitPublicationProbe {
  enum ProbeOutcome { PUBLISHED, NOT_PUBLISHED, INDETERMINATE }

  /**
   * Read-only idempotent verification invoked during RECONCILING_COMMIT when a CommitReceipt
   * remains IN_FLIGHT after a crash or uncertain storage IO error.
   */
  ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt);
}

public interface FormatLifecyclePlugin extends ActivePlugin {
  Set<TableFormat> supportedFormats();

  Set<TableActionClass> supportedActionClasses(TableFormat format);

  ActionConflictPolicy conflictPolicy(TableFormat format);

  /** Lightweight version & necessity check; MUST NOT retain heavy file lists when unnecessary. */
  TableActionEvaluation evaluate(ActionEvalContext context);

  /** Plan 1..N StagedTaskDescriptors (with CapabilityTag) or an ExternalAsyncJobSpec. */
  TableActionPlan plan(ActionPlanContext context);

  /** Create format committer for OPTIMIZER_TASKS actions requiring centralized AMS commit. */
  Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context);

  /** Read-only publication probe resolving uncertain IN_FLIGHT CommitReceipts across all formats. */
  CommitPublicationProbe publicationProbe(TableFormat format);
}
```

> **向后兼容桥接契约**：提供 `LegacyProcessFactoryBridge implements FormatLifecyclePlugin`，自动包裹尚未迁完的第三方自定义 `ProcessFactory`，确保所有存量插件零编译破坏。

---

## 二、数据库零停机增量 DDL 与 CAS SQL 契约（`PR-02`）

以下 DDL 同步落位至 `amoro-ams/src/main/resources/{mysql,postgres,derby}/` 的初始化脚本与增量升级脚本，全部使用安全默认值，支持滚动升级：

### 2.1 增量表结构变更（MySQL 语法示意，PostgreSQL / Derby 同步等价映射）

```sql
-- 1. table_runtime: 双元 CAS 护栏 + 十万表分片加载索引
ALTER TABLE table_runtime
  ADD COLUMN state_version BIGINT NOT NULL DEFAULT 0 COMMENT 'Monotonic optimistic concurrency version',
  ADD COLUMN shard_epoch   BIGINT NOT NULL DEFAULT 0 COMMENT 'Monotonic shard ownership epoch',
  ADD INDEX idx_bucket_id (bucket_id);

-- 2. bucket_shard_epoch: 单桶原子世代权威表 (消除多节点非原子 persistAssignments 脑裂)
CREATE TABLE IF NOT EXISTS bucket_shard_epoch (
  cluster_name   VARCHAR(64)  NOT NULL,
  bucket_id      VARCHAR(16)  NOT NULL,
  owner_node_key VARCHAR(128) DEFAULT NULL,
  shard_epoch    BIGINT       NOT NULL DEFAULT 0,
  updated_at     BIGINT       NOT NULL DEFAULT 0,
  PRIMARY KEY (cluster_name, bucket_id)
);

-- 3. table_process: 乐观版本列 + 分类隔离列 + 活跃查询索引
ALTER TABLE table_process
  ADD COLUMN state_version BIGINT      NOT NULL DEFAULT 0,
  ADD COLUMN action_class  VARCHAR(32) DEFAULT NULL,
  ADD INDEX idx_table_status (table_id, status);

-- 4. resource: 两阶段生命周期状态 + 拉起超时截止时间戳
ALTER TABLE resource
  ADD COLUMN resource_status       VARCHAR(32) NOT NULL DEFAULT 'AUTHENTICATED',
  ADD COLUMN provision_deadline_ts BIGINT      DEFAULT NULL;
```

### 2.2 强制乐观并发 SQL 契约（MyBatis Mapper）

| Mapper 方法 | SQL 强制守卫条件 | 失败处理契约 |
| :--- | :--- | :--- |
| `TableRuntimeMapper.updateRuntimeIfVersion` | `WHERE table_id = #{meta.tableId} AND shard_epoch = #{expectedShardEpoch} AND state_version = #{expectedStateVersion}`，同时 `SET state_version = state_version + 1` | 返回 `0` 行必须抛 `RuntimeStateConflictException` 回滚事务且**不执行**任何 `afterCommit` 内存投影。 |
| `TableProcessMapper.updateProcessIfVersion` | `WHERE process_id = #{processId} AND table_id = #{tableId} AND state_version = #{expectedStateVersion}`，同时 `SET state_version = state_version + 1` | 返回 `0` 行必须抛 `RuntimeStateConflictException`，杜绝 Last-Write-Wins 覆盖已取消/已完成过程。 |
| `OptimizingProcessMapper.scheduleTaskIfPlanned` | `UPDATE task_runtime SET status = 'SCHEDULED', optimizer_token = ?, thread_id = ?, start_time = ?, properties = ? WHERE process_id = ? AND task_id = ? AND status = 'PLANNED'` | 仅返回 `1` 行并在 `afterCommit` 成功后从 `ReadyProcessRing` 移出任务，返回 `0` 行跳过并同步移除陈旧内存条目。 |
| `BucketShardEpochMapper.casAssignOwner` | `UPDATE bucket_shard_epoch SET owner_node_key = #{newOwner}, shard_epoch = shard_epoch + 1, updated_at = #{now} WHERE cluster_name = #{cluster} AND bucket_id = #{bucketId} AND shard_epoch = #{expectedEpoch}` | 单桶原子切换世代；旧节点一切携带旧 `shard_epoch` 的状态写与提交立即失效。 |
| `TableProcessMapper.deleteExpiredTerminalBefore` | `DELETE FROM table_process WHERE table_id = #{tableId} AND process_id <= #{maxProcessId} AND status IN ('SUCCESS', 'FAILED', 'CLOSED', 'CANCELED', 'KILLED')` | 强过滤终态集合，彻底阻断清理器物理删除仍在运行/待恢复的活跃过程。 |

---

## 三、Thrift 协议与异构执行能力零破坏透传契约（`PR-04`）

不修改 `amoro-common/src/main/thrift/amoro_optimizing_service.thrift` 的任何字段编号或方法签名，全部新元信息通过既有 `optional map<string, string> properties` 向下兼容透传：

| 键名常量（`TaskProperties` / `OptimizerProperties`） | 载体位置 | 语义与兼容回退 |
| :--- | :--- | :--- |
| `amoro.optimizer.capabilities` | `OptimizerRegisterInfo.properties` | 逗号分隔的能力标签集合（例如 `"cpu-general,gpu-vector"`）；旧版 Optimizer 未传此键时，AMS 默认视为 `{"cpu-general"}`。 |
| `amoro.task.capability` | `OptimizingTask.properties` | 该子任务要求的执行能力标签（默认 `"cpu-general"`；Lance 向量索引构建设为 `"gpu-vector"`）；`ReadyProcessRing` 严格按标签匹配派发。 |
| `amoro.task.action-class` | `OptimizingTask.properties` | 标识 `TableActionClass.name()`，供执行器监控打点与超时策略区分（维护任务豁免全局 Compaction 超时）。 |
| `amoro.task.attempt-id` | `OptimizingTask.properties` & `OptimizingTaskResult.summary` | 保留并强化既有单调重试代次校验；配合 `TaskRuntime` `volatile` 字段阻断旧轮次迟到完成包。 |

---

## 四、REST API 与监控指标兼容契约（`PR-04` & `PR-05`）

1. **过程取消全覆盖**：`POST /api/ams/v1/tables/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/cancel`（及通用 `/processes/{processId}/cancel`）统一路由至 `TableControlService.cancelProcess(tableId, processId)`，通过写 `Spec` 触发单飞邮箱进入 `DRAINING`，支持取消 `REWRITE_DATA`、`BUILD_INDEX` 及所有维护类过程。
2. **未认证资源一键释放**：`DELETE /api/ams/v1/optimizers/groups/{group}/optimizers/{jobId}`（`OptimizerController.releaseOptimizer`）同时支持释放 `PROVISIONING`（无 `optimizer` 实例行）与 `AUTHENTICATED` 状态资源，并同步驱逐内存授权与重排在途任务。
3. **表优化概览统计严格隔离**：`DefaultTableManager.buildTableOptimizingInfos` 与 `AmsOptimizingHistory` 仅查询 `action_class IN ('REWRITE_DATA', 'BUILD_INDEX')`（兼向下兼容 `action_class IS NULL AND process_type IN ('MINOR','MAJOR','FULL')`），高频 `EXPIRE_VERSIONS`/`SYNC_METADATA` 永不污染优化历史与配额指标。
4. **控制面可观测指标**：暴露 `amoro_control_plane_envelope_count`、`amoro_control_plane_mailbox_queue_depth`、`amoro_control_plane_reconcile_duration_ms`、`amoro_control_plane_cas_conflicts_total`、`amoro_control_plane_ready_ring_size`、`amoro_control_plane_commit_probe_resolutions_total`。

---

## 五、模块白名单与 7-PR 隔离门禁契约

| PR 单元 | 允许修改的模块白名单 | 严格禁止触碰范围 |
| :--- | :--- | :--- |
| **`PR-01`** | `amoro-common` | `amoro-ams`, `amoro-format-*`, `amoro-optimizer`, `amoro-web` |
| **`PR-02`** | `amoro-ams`（`persistence/`, `table/blocker/`, `process/DefaultTableProcessStore`, `resources/{mysql,postgres,derby}/`） | `amoro-format-*`, `amoro-optimizer`, `amoro-web`, Thrift IDL |
| **`PR-03`** | `amoro-ams`（`controlplane/scheduler/`, `controlplane/envelope/`, `scheduler/PeriodicTableScheduler`） | `amoro-format-*`, `amoro-optimizer`, `amoro-web` |
| **`PR-04`** | `amoro-ams`（`controlplane/reconcile/`, `controlplane/dispatch/`, `controlplane/commit/`, `optimizing/`, `table/DefaultTableRuntime`, `process/`） | `amoro-optimizer`, `amoro-web`, Thrift IDL |
| **`PR-05`** | `amoro-ams`（`ha/`, `AmsAssignService`, `table/DefaultTableService`, `resource/`, `manager/`, `dashboard/controller/Optimizer*`） | `amoro-format-*`, `amoro-optimizer`, `amoro-web` |
| **`PR-06`** | `amoro-format-iceberg` / `amoro-format-mixed` / `amoro-format-paimon` **仅限薄层控制面适配器**（`FormatLifecyclePlugin` 桥接、`CommitPublicationProbe` 只读委托、`VersionPin` 下界接入）+ `amoro-ams` 移除旧格式硬编码 | **严格禁止修改既有 Iceberg / Mixed / Paimon 具体 Compaction / Rewrite 规划器、执行器、分桶恢复、DV 维护与文件合并内核算法类**；禁止触碰 `amoro-optimizer`、`amoro-web`、Thrift IDL |
| **`PR-07`** | `amoro-common`（Lance 插件测试契约套件）, `amoro-ams`（10w 表基准与 15 项混沌验证测试套件）, `amoro-format-lance`（若合入分支后挂载适配器） | Thrift IDL, `amoro-web`, 既有 Iceberg / Paimon Compaction 内核 |

### 逐步强制本地提交门禁（`DR-002`）

- 每一个步骤（`PR-01 ~ PR-07`）在通过 `spotless:apply checkstyle:check`、对应模块 JUnit 5 回归、白名单审计与对抗审查 `APPROVE` 后，**必须立即向本地分支 `feat/ams-scheduling-control-plane` 生成一次独立 `git commit`**，不得将多步改动合并延迟提交，且严禁未经明确授权执行 `git push`。
