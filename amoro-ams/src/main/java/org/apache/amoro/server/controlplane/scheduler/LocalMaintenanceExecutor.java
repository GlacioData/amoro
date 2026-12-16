/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.amoro.server.controlplane.scheduler;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.maintainer.ExternalTableMetadataSyncer;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools.LocalMaintenanceSlot;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.Observation;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.OwnerLiveness;
import org.apache.amoro.server.optimizing.maintainer.DefaultTableMaintainerContext;
import org.apache.amoro.server.optimizing.maintainer.TableMaintainerRegistry;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Executes local maintenance after publication commits. The reconciler owns plan arbitration and
 * phase construction. This executor owns the process, lane, pins and checkpoint writes for the
 * published attempt. No storage work or HA probe runs under the table row lock.
 */
public final class LocalMaintenanceExecutor extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(LocalMaintenanceExecutor.class);

  // One lane per table. Keep queued and draining workers visible across executor replacement
  // within the same JVM incarnation, even after the old controller has detached.
  private static final ConcurrentMap<Long, Worker> ACTIVE = new ConcurrentHashMap<>();

  /** Explicit summary marker for a deferral or NO_OP. An empty summary alone means success. */
  public static final String OUTCOME_KEY = "outcome";

  public enum Outcome {
    SUCCEEDED(ProcessStatus.SUCCESS, "finished"),
    SKIPPED_DEFERRED(ProcessStatus.SUCCESS, "finished"),
    CANCELLED(ProcessStatus.CANCELED, "canceled"),
    FAILED(ProcessStatus.FAILED, TableProcessMeta.FAILED_TERMINAL_STAGE),
    EPOCH_LOST(null, null);

    private final ProcessStatus status;
    private final String stage;

    Outcome(ProcessStatus status, String stage) {
      this.status = status;
      this.stage = stage;
    }
  }

  /**
   * Pure cursor transitions supplied by the reconciler, which owns the package-private
   * LifecycleCheckpoint.executing, at(DRAINING) and afterAction methods. No persistence or I/O.
   */
  public interface CheckpointTransitions {
    LifecycleCheckpoint executing(LifecycleCheckpoint planning, TableActionPlan plan);

    LifecycleCheckpoint draining(LifecycleCheckpoint current);

    LifecycleCheckpoint afterAction(LifecycleCheckpoint current, boolean resolved);
  }

  /** The worker can only check admission and acknowledge its own exit. */
  static final class Binding {
    final BooleanSupplier canStart;
    final Runnable exited;

    Binding(BooleanSupplier canStart, Runnable exited) {
      this.canStart = canStart;
      this.exited = exited;
    }
  }

  interface Workers {
    Binding register(
        NestedSqlSession session,
        long tableId,
        long processId,
        long epoch,
        DefaultTableService.LocalMaintenanceDrainHook drain);

    boolean consumeExit(
        long tableId,
        long processId,
        long epoch,
        BiConsumer<NestedSqlSession, LifecycleCheckpoint> converge);
  }

  private final FencedTableTransaction transactions = new FencedTableTransaction();
  private final BoundedAsyncStagePools pools;
  private final LifecycleMetrics metrics;
  private final ActionLaneStore lanes;
  private final VersionPinStore pins;
  private final CheckpointTransitions transitions;
  private final String nodeKey;
  private final String incarnationId;
  private final OwnerLivenessProbe probe;
  private final Workers workers;
  private final TableMaintainerRegistry maintainers;
  private final ExternalTableMetadataSyncer syncer;
  private final Set<Long> waiting = new HashSet<>();

  public LocalMaintenanceExecutor(
      BoundedAsyncStagePools pools,
      LifecycleMetrics metrics,
      ActionLaneStore lanes,
      VersionPinStore pins,
      CheckpointTransitions transitions,
      DefaultTableService tables) {
    this(
        pools,
        metrics,
        lanes,
        pins,
        transitions,
        tables.localOwnerNodeKey(),
        tables.localOwnerIncarnationId(),
        tables.ownerLivenessProbe(),
        new Workers() {
          @Override
          public Binding register(
              NestedSqlSession session,
              long tableId,
              long processId,
              long epoch,
              DefaultTableService.LocalMaintenanceDrainHook drain) {
            DefaultTableService.LocalWorker localWorker =
                tables.registerLocalWorker(session, tableId, processId, epoch, drain);
            return new Binding(localWorker::canStart, localWorker::exited);
          }

          @Override
          public boolean consumeExit(
              long tableId,
              long processId,
              long epoch,
              BiConsumer<NestedSqlSession, LifecycleCheckpoint> converge) {
            return tables.consumeLocalExit(tableId, processId, epoch, converge);
          }
        },
        TableMaintainerRegistry.instance(),
        ServiceLoader.load(ExternalTableMetadataSyncer.class));
  }

  @VisibleForTesting
  LocalMaintenanceExecutor(
      BoundedAsyncStagePools pools,
      LifecycleMetrics metrics,
      ActionLaneStore lanes,
      VersionPinStore pins,
      CheckpointTransitions transitions,
      String nodeKey,
      String incarnationId,
      OwnerLivenessProbe probe,
      Workers workers,
      TableMaintainerRegistry maintainers,
      Iterable<ExternalTableMetadataSyncer> syncers) {
    Iterator<ExternalTableMetadataSyncer> providers = syncers == null ? null : syncers.iterator();
    syncer = providers != null && providers.hasNext() ? providers.next() : null;
    if (syncer == null) {
      throw new IllegalStateException("Missing ExternalTableMetadataSyncer");
    }
    if (providers.hasNext()) {
      throw new IllegalStateException("Multiple ExternalTableMetadataSyncers");
    }
    this.pools = Objects.requireNonNull(pools, "pools");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    this.lanes = Objects.requireNonNull(lanes, "lanes");
    this.pins = Objects.requireNonNull(pins, "pins");
    this.transitions = Objects.requireNonNull(transitions, "transitions");
    if (nodeKey == null
        || nodeKey.trim().isEmpty()
        || incarnationId == null
        || incarnationId.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing local owner identity");
    }
    this.nodeKey = nodeKey;
    this.incarnationId = incarnationId;
    this.probe = Objects.requireNonNull(probe, "probe");
    this.workers = Objects.requireNonNull(workers, "workers");
    this.maintainers = Objects.requireNonNull(maintainers, "maintainers");
    // The pool records both semaphore saturation and dispatch rejection through this hook.
    metrics.bind(pools);
  }

  /**
   * Reserve before creating the planning lane. Close on arbitration loss, replan or abandonment. A
   * null reservation means backpressure, with no durable side effects.
   */
  @Nullable
  public Reservation tryReserve() {
    LocalMaintenanceSlot slot = pools.tryReserveLocalMaintenanceSlot();
    return slot == null ? null : new Reservation(slot);
  }

  /** Single-use permit transferred to the outer transaction, then to the pool on commit. */
  public final class Reservation implements AutoCloseable {
    private final LocalMaintenanceSlot slot;
    private final AtomicBoolean claimed = new AtomicBoolean();

    private Reservation(LocalMaintenanceSlot slot) {
      this.slot = slot;
    }

    /**
     * Publish an arbitrated plan in the caller's fenced transaction. Propagate any failure to roll
     * back the entire admission. Completion runs after exit and should wake the reconciler to
     * reload the durable cursor. EPOCH_LOST leaves convergence to recovery.
     */
    public void admit(
        NestedSqlSession session,
        DefaultTableRuntime runtime,
        long epoch,
        ActionArbiter.PublishValidation publication,
        TableActionPlan plan,
        BiConsumer<Outcome, Throwable> completion) {
      if (!claimed.compareAndSet(false, true)) {
        throw new IllegalStateException("Local maintenance reservation already used");
      }
      try {
        long tableId = runtime.getTableIdentifier().getId();
        FencedTableTransaction.requireFence(session, tableId, epoch);
        long pid = plan.getPlannedProcessId();
        if (!publication.isAdmitted()
            || publication.getTargetProcessId() != pid
            || !plan.isReady()
            || plan.getMode() != ExecutionMode.LOCAL_AMS_MAINTENANCE
            || publication.getMigratedLane().getActionClass()
                != plan.getDescriptor().getActionClass()
            || !publication
                .getMigratedLane()
                .getActionName()
                .equals(plan.getDescriptor().getActionName())
            || !ActionArbiter.LOCAL_AMS_ENGINE.equals(
                publication.getMigratedLane().getExecutionEngine())) {
          throw new IllegalArgumentException("Expected an admitted local maintenance plan");
        }
        Worker worker =
            new Worker(
                runtime,
                tableId,
                pid,
                epoch,
                plan.getDescriptor().getActionName(),
                plan.getLocalMaintenanceSpec(),
                System.currentTimeMillis(),
                Objects.requireNonNull(completion, "completion"));
        if (ACTIVE.putIfAbsent(tableId, worker) != null) {
          throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
        }
        session.afterRollback(
            () -> {
              ACTIVE.remove(tableId, worker);
              slot.close();
            });
        publish(session, worker, publication, plan);
        worker.binding =
            Objects.requireNonNull(
                workers.register(session, tableId, pid, epoch, worker::cancel), "worker binding");
        session.afterCommit(() -> worker.dispatch(slot));
      } catch (RuntimeException | Error failure) {
        slot.close();
        throw failure;
      }
    }

    @Override
    public void close() {
      if (claimed.compareAndSet(false, true)) {
        slot.close();
      }
    }
  }

  private void publish(
      NestedSqlSession session,
      Worker worker,
      ActionArbiter.PublishValidation publication,
      TableActionPlan plan) {
    long id = worker.tableId;
    long pid = worker.processId;
    long planningId = publication.getPlanningProcessId();
    LifecycleCheckpoint planning = readCheckpoint(session, id, planningId);
    ActionDescriptor action = plan.getDescriptor();
    if (planning.getPhase() != ControlPhase.PLANNING
        || planning.isCancelRequested()
        || !action.equals(planning.getAction())
        || (!planning.getPin().isEmpty()
            && !planning.getPin().agreesWith(plan.getPinnedVersion()))) {
      throw conflict(id);
    }
    LifecycleCheckpoint executing =
        transitions
            .executing(planning, plan)
            .withLocalExecution(nodeKey, incarnationId, 0L, 0L, false);
    if (executing.getProcessId() != pid
        || executing.getPhase() != ControlPhase.EXECUTING
        || executing.getMode() != ExecutionMode.LOCAL_AMS_MAINTENANCE
        || !action.equals(executing.getAction())
        || !executing.getPin().agreesWith(plan.getPinnedVersion())
        || executing.isCancelRequested()) {
      throw conflict(id);
    }
    long now = worker.createTime;
    lanes.replaceLaneProcessId(id, planningId, publication.getMigratedLane(), worker.epoch);
    if (!planning.getPin().getDomainVersions().isEmpty()) {
      pins.transferPins(id, planningId, pid, worker.epoch);
    } else {
      long order = Math.max(0L, executing.getPin().getRetentionOrderMillis());
      executing
          .getPin()
          .getDomainVersions()
          .forEach(
              (domain, version) ->
                  pins.addPin(
                      id,
                      VersionPin.of(pid, action.getActionClass(), domain, version, order, now),
                      worker.epoch));
    }
    getMapper(session, TableProcessMapper.class)
        .insertProcessWithActionClass(
            id,
            pid,
            "",
            ProcessStatus.RUNNING,
            action.getActionName(),
            "executing",
            ActionArbiter.LOCAL_AMS_ENGINE,
            0,
            now,
            worker.spec.getProcessParameters(),
            Collections.emptyMap(),
            action.getActionClass().name());
    writeCheckpoint(session, id, planning, executing);
  }

  /** Queued work stays queued so the actual runnable always delivers its exit acknowledgement. */
  public boolean cancelLocalExecution(long tableId, long processId) {
    Worker worker = ACTIVE.get(tableId);
    return worker != null && worker.processId == processId && worker.cancel();
  }

  public boolean isTracked(long tableId, long processId) {
    Worker worker = ACTIVE.get(tableId);
    return worker != null && worker.processId == processId;
  }

  /** Returns a read-only process-store snapshot for any active local run on {@code tableId}. */
  public List<TableProcessStore> activeProcessStores(long tableId) {
    Worker worker = ACTIVE.get(tableId);
    if (worker == null) {
      return Collections.emptyList();
    }
    return Collections.singletonList(worker.toReadOnlyStore());
  }

  private final class Worker {
    private final DefaultTableRuntime runtime;
    private final long tableId;
    private final long processId;
    private final long epoch;
    private final String actionName;
    private final LocalMaintenanceSpec spec;
    private final long createTime;
    private final BiConsumer<Outcome, Throwable> completion;
    private Binding binding;
    private volatile boolean cancelled;
    private volatile Thread runner;
    private boolean settling;

    private Worker(
        DefaultTableRuntime runtime,
        long tableId,
        long processId,
        long epoch,
        String actionName,
        LocalMaintenanceSpec spec,
        long createTime,
        BiConsumer<Outcome, Throwable> completion) {
      this.runtime = runtime;
      this.tableId = tableId;
      this.processId = processId;
      this.epoch = epoch;
      this.actionName = actionName;
      this.spec = spec;
      this.createTime = createTime;
      this.completion = completion;
    }

    private TableProcessStore toReadOnlyStore() {
      return new AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot(
          processId,
          tableId,
          "",
          ProcessStatus.RUNNING,
          actionName,
          "executing",
          ActionArbiter.LOCAL_AMS_ENGINE,
          0,
          createTime,
          0L,
          "",
          spec.getProcessParameters(),
          Collections.emptyMap(),
          actionName == null ? null : Action.register(actionName));
    }

    private synchronized boolean cancel() {
      if (settling) {
        return false;
      }
      cancelled = true;
      if (runner != null) {
        runner.interrupt();
      }
      return true;
    }

    private void dispatch(LocalMaintenanceSlot slot) {
      Task task = new Task();
      try {
        // LocalMaintenanceSlot releases the submitted permit in its own outer finally.
        slot.execute(task);
      } catch (RejectedExecutionException rejected) {
        // Shutdown raced the commit. No pool thread will run, so settle without storage I/O.
        task.cancel(rejected);
      }
    }

    private final class Task implements BoundedAsyncStagePools.CancellableTask {
      private final AtomicBoolean finished = new AtomicBoolean();

      @Override
      public void run() {
        if (finished.compareAndSet(false, true)) {
          Worker.this.run(null);
        }
      }

      @Override
      public void onCancel() {
        cancel(new RejectedExecutionException("Control-plane stage is closed"));
      }

      private void cancel(RejectedExecutionException rejected) {
        if (finished.compareAndSet(false, true)) {
          Worker.this.run(rejected);
        }
      }
    }

    private boolean start() {
      if (cancelled || Thread.currentThread().isInterrupted()) {
        return false;
      }
      if (!binding.canStart.getAsBoolean()) {
        if (cancelled) {
          return false;
        }
        throw conflict(tableId);
      }
      long expiry = probe.currentLocalLeaseExpiryMs();
      return transactions.execute(
          tableId,
          epoch,
          session -> {
            LifecycleCheckpoint current = activeCheckpoint(session, tableId, processId);
            if (current.isCancelRequested() || cancelled) {
              return false;
            }
            if (current.getPhase() != ControlPhase.EXECUTING
                || current.isLocalGracefulReleased()
                || current.getLocalStartedAtMs() != 0
                || !sameIncarnation(current)) {
              throw conflict(tableId);
            }
            // Queue time must never count towards proof that a bounded storage operation ended.
            writeCheckpoint(
                session,
                tableId,
                current,
                current.withLocalExecution(
                    nodeKey, incarnationId, System.currentTimeMillis(), expiry, false));
            return true;
          });
    }

    // Linearize cancel against completion. Never interrupt terminal JDBC or a later task.
    private synchronized boolean stopInterrupts() {
      settling = true;
      runner = null;
      return Thread.interrupted();
    }

    private void run(@Nullable RejectedExecutionException rejected) {
      Outcome outcome = Outcome.FAILED;
      Throwable failure = rejected;
      boolean interrupted = false;
      try {
        Map<String, String> summary = Collections.emptyMap();
        try {
          if (rejected == null) {
            runner = Thread.currentThread();
            if (start()) {
              Context context = new Context(this);
              context.checkCancelled();
              summary = executeTask(spec, context);
              outcome = classify(spec, context, summary);
            } else {
              outcome = Outcome.CANCELLED;
            }
          }
        } catch (RuntimeStateConflictException lost) {
          throw lost;
        } catch (InterruptedException | CancellationException stop) {
          failure = stop;
          outcome = Outcome.CANCELLED;
        } catch (VirtualMachineError | ThreadDeath fatal) {
          throw fatal;
        } catch (Throwable failed) {
          failure = failed;
          outcome = Outcome.FAILED;
        }
        interrupted = stopInterrupts();
        boolean taskError = failure instanceof Error;
        if (!taskError && (cancelled || (interrupted && rejected == null))) {
          outcome = Outcome.CANCELLED;
        }
        outcome = settle(outcome, summary, failure);
      } catch (RuntimeStateConflictException lost) {
        // Forward the original conflict to the controller. No second terminal write.
        outcome = Outcome.EPOCH_LOST;
        failure = lost;
      } catch (RuntimeException | Error persistenceFailure) {
        outcome = Outcome.FAILED;
        failure = persistenceFailure;
        throw persistenceFailure;
      } finally {
        interrupted |= stopInterrupts();
        try {
          binding.exited.run();
        } finally {
          ACTIVE.remove(tableId, this);
          try {
            completion.accept(outcome, failure);
          } finally {
            if (interrupted) {
              Thread.currentThread().interrupt();
            }
          }
        }
      }
    }

    private Outcome settle(Outcome outcome, Map<String, String> summary, Throwable failure) {
      String reason = failure == null ? "" : failure.toString();
      return transactions.execute(
          tableId,
          epoch,
          session -> {
            LifecycleCheckpoint current = activeCheckpoint(session, tableId, processId);
            if (!sameIncarnation(current) || current.isLocalGracefulReleased()) {
              throw conflict(tableId);
            }
            return finish(
                session, runtime, tableId, epoch, current, outcome, spec, summary, reason);
          });
    }
  }

  private Map<String, String> executeTask(LocalMaintenanceSpec spec, Context context)
      throws Exception {
    Map<String, String> result;
    if (spec.isStandardOp()) {
      TableMaintainer maintainer =
          maintainers.create(context.loadTable(), context.getMaintainerContext());
      context.checkCancelled();
      result = executeStandard(maintainer, spec.getStandardOp());
    } else {
      result = spec.getCustomTask().execute(context);
    }
    context.checkCancelled();
    return new HashMap<>(Objects.requireNonNull(result, "Missing local maintenance summary"));
  }

  private static Map<String, String> executeStandard(
      TableMaintainer maintainer, StandardMaintenanceOp op) {
    switch (op) {
      case EXPIRE_SNAPSHOTS:
        return maintainer.expireSnapshots();
      case CLEAN_ORPHAN_FILES:
        return maintainer.cleanOrphanFiles();
      case CLEAN_DANGLING_DELETE_FILES:
        return maintainer.cleanDanglingDeleteFiles();
      case EXPIRE_DATA:
        return maintainer.expireData();
      case AUTO_CREATE_TAGS:
        maintainer.autoCreateTags();
        return Collections.emptyMap();
      default:
        throw new IllegalArgumentException("Unsupported local operation " + op);
    }
  }

  private static Outcome classify(
      LocalMaintenanceSpec spec, Context context, Map<String, String> summary) {
    String marker = summary.get(OUTCOME_KEY);
    if (Outcome.SKIPPED_DEFERRED.name().equals(marker) || "NO_OP".equals(marker)) {
      return Outcome.SKIPPED_DEFERRED;
    }
    // Legacy snapshot maintainers report a pin deferral as zero cleaned files or no count.
    // Only treat that ambiguous result conservatively if the maintainer actually saw pins.
    if (marker == null
        && spec.getStandardOp() == StandardMaintenanceOp.EXPIRE_SNAPSHOTS
        && context.sawPins
        && (summary.isEmpty() || "0".equals(summary.get("snapshot-files-cleaned")))) {
      summary.put(OUTCOME_KEY, Outcome.SKIPPED_DEFERRED.name());
      return Outcome.SKIPPED_DEFERRED;
    }
    return Outcome.SUCCEEDED;
  }

  private final class Context implements LocalActionExecutionContext {
    private final Worker worker;
    private final TableMaintainerContext maintainerContext;
    private boolean sawPins;

    private Context(Worker worker) {
      this.worker = worker;
      this.maintainerContext =
          new DefaultTableMaintainerContext(worker.runtime, pins) {
            @Override
            public List<VersionPin> getActiveVersionPins() {
              return observe(super.getActiveVersionPins());
            }

            @Override
            public List<VersionPin> getActiveVersionPins(String domain) {
              return observe(super.getActiveVersionPins(domain));
            }

            private List<VersionPin> observe(List<VersionPin> active) {
              sawPins |= !active.isEmpty();
              return active;
            }
          };
    }

    @Override
    public ServerTableIdentifier getTableIdentifier() {
      ServerTableIdentifier id = worker.runtime.getTableIdentifier();
      return ServerTableIdentifier.of(
          worker.tableId, id.getCatalog(), id.getDatabase(), id.getTableName(), id.getFormat());
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return worker.runtime.getTableConfiguration();
    }

    @Override
    public Map<String, String> getTableConfig() {
      return Collections.unmodifiableMap(new HashMap<>(worker.runtime.getTableConfig()));
    }

    @Override
    public AmoroTable<?> loadTable() {
      checkCancelled();
      return worker.runtime.loadTable();
    }

    @Override
    public TableMaintainerContext getMaintainerContext() {
      return maintainerContext;
    }

    @Override
    public long getProcessId() {
      return worker.processId;
    }

    @Override
    public long getExpectedShardEpoch() {
      return worker.epoch;
    }

    @Override
    public void syncExternalTableMetadata(ExternalTableMetadataSnapshot snapshot) {
      checkCancelled();
      if (!Objects.equals(snapshot.getTableIdentifier().getId(), worker.tableId)) {
        throw new IllegalArgumentException("Snapshot does not belong to table " + worker.tableId);
      }
      syncer.syncFenced(worker.tableId, worker.epoch, snapshot);
    }

    @Override
    public <T> void updateFormatStateFenced(StateKey<T> key, Function<T, T> updater) {
      checkCancelled();
      if (DefaultTableRuntime.REQUIRED_STATES.contains(key)
          || DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY.equals(key)) {
        throw new IllegalArgumentException("Not a format state: " + key);
      }
      transactions.execute(
          worker.tableId,
          worker.epoch,
          session -> {
            LifecycleCheckpoint current =
                activeCheckpoint(session, worker.tableId, worker.processId);
            if (current.isCancelRequested() || isCancelled()) {
              throw new CancellationException();
            }
            worker.runtime.writeManagedState(session, key, updater);
            return null;
          });
    }

    @Override
    public boolean isCancelled() {
      return worker.cancelled || worker.runner == null || Thread.currentThread().isInterrupted();
    }

    private void checkCancelled() {
      if (isCancelled()) {
        throw new CancellationException();
      }
      if (worker.runner != Thread.currentThread() || NestedSqlSession.hasActiveSession()) {
        throw new IllegalStateException(
            "Local action I/O requires the executing worker outside SQL");
      }
    }
  }

  private Outcome finish(
      NestedSqlSession session,
      DefaultTableRuntime runtime,
      long tableId,
      long epoch,
      LifecycleCheckpoint current,
      Outcome outcome,
      @Nullable LocalMaintenanceSpec spec,
      Map<String, String> summary,
      String reason) {
    FencedTableTransaction.requireFence(session, tableId, epoch);
    long pid = current.getProcessId();
    TableProcessMeta meta = getMapper(session, TableProcessMapper.class).getProcessMeta(pid);
    if (outcome == Outcome.EPOCH_LOST
        || meta == null
        || meta.getTableId() != tableId
        || (!ActionArbiter.LOCAL_AMS_ENGINE.equals(meta.getExecutionEngine())
            && !"local".equalsIgnoreCase(meta.getExecutionEngine()))) {
      throw conflict(tableId);
    }
    switch (meta.getStatus()) {
      case UNKNOWN:
      case PENDING:
      case SUBMITTED:
      case RUNNING:
      case CANCELING:
        break;
      default:
        throw conflict(tableId);
    }
    // A recovered worker is always failed. For live workers re-read durable cancel intent
    // under the same lock as the success watermark, including cancellation during native I/O.
    if (spec != null
        && (current.isCancelRequested() || meta.getStatus() == ProcessStatus.CANCELING)) {
      outcome = Outcome.CANCELLED;
    }
    long now = System.currentTimeMillis();
    if (outcome == Outcome.SUCCEEDED) {
      writeWatermark(session, runtime, spec, now);
    }
    // begin().commit() nests in this session and checks the persisted process state version.
    new DefaultTableProcessStore(runtime, meta, Action.valueOf(meta.getProcessType()))
        .begin()
        .updateTableProcessStatus(outcome.status)
        .updateProcessStage(outcome.stage)
        .updateFinishTime(now)
        .updateTableProcessFailMessage(reason)
        .updateSummary(summary)
        .commit();
    // Recovery can use a different store instance than admission. Avoid creating an empty
    // version_pins row for maintenance that never held a pin.
    lanes.evictCache(tableId);
    pins.evictCache(tableId);
    lanes.removeLane(tableId, pid, epoch);
    if (pins.loadOrGetActivePins(tableId).stream().anyMatch(pin -> pin.getProcessId() == pid)) {
      pins.removePin(tableId, pid, epoch);
    }
    LifecycleCheckpoint idle =
        transitions
            .afterAction(current, outcome == Outcome.SUCCEEDED || outcome == Outcome.CANCELLED)
            .withLocalExecution(null, null, 0L, 0L, false);
    if (idle.getPhase() != ControlPhase.IDLE
        || idle.getProcessId() != 0L
        || idle.getMode() != null) {
      throw conflict(tableId);
    }
    writeCheckpoint(session, tableId, current, schedule(idle, current.getAction(), outcome, now));
    session.afterCommit(() -> detachTable(tableId));
    return outcome;
  }

  private static LifecycleCheckpoint schedule(
      LifecycleCheckpoint idle, @Nullable ActionDescriptor action, Outcome outcome, long now) {
    if (action == null) {
      return idle;
    }
    String key = LifecycleCheckpoint.actionKey(action);
    ActionScheduleState prior = idle.getActionSchedules().get(key);
    if (outcome == Outcome.SUCCEEDED) {
      return idle.withActionSchedule(key, ActionArbiter.onExecutionSucceeded(prior, now, 0L));
    }
    if (outcome == Outcome.FAILED) {
      int failures = prior == null ? 0 : Math.max(0, prior.getConsecutiveFailures());
      long delay = TimeUnit.NANOSECONDS.toMillis(RetryBackoff.DEFAULT.delay(failures));
      return idle.withActionSchedule(key, ActionArbiter.onExecutionBackedOff(prior, now + delay));
    }
    return idle;
  }

  private static void writeWatermark(
      NestedSqlSession session, DefaultTableRuntime runtime, LocalMaintenanceSpec spec, long now) {
    CleanupTimestampField field = spec.getTimestampField();
    if (field == CleanupTimestampField.NONE) {
      return;
    }
    Long override = spec.getTimestampOverrideMillis();
    long timestamp = override != null && override > 0 ? override : now;
    runtime.writeManagedState(
        session,
        TableCleanupState.KEY,
        previous -> {
          // StateKey can return its shared default. Never mutate it before a successful commit.
          TableCleanupState next =
              new TableCleanupState()
                  .setLastSnapshotsExpiringTime(previous.getLastSnapshotsExpiringTime())
                  .setLastOrphanFilesCleanTime(previous.getLastOrphanFilesCleanTime())
                  .setLastDanglingDeleteFilesCleanTime(
                      previous.getLastDanglingDeleteFilesCleanTime())
                  .setLastDataExpiringTime(previous.getLastDataExpiringTime());
          switch (field) {
            case LAST_SNAPSHOTS_EXPIRING_TIME:
              return next.setLastSnapshotsExpiringTime(timestamp);
            case LAST_ORPHAN_FILES_CLEAN_TIME:
              return next.setLastOrphanFilesCleanTime(timestamp);
            case LAST_DANGLING_DELETE_FILES_CLEAN_TIME:
              return next.setLastDanglingDeleteFilesCleanTime(timestamp);
            case LAST_DATA_EXPIRING_TIME:
              return next.setLastDataExpiringTime(timestamp);
            default:
              throw new IllegalArgumentException("Unknown cleanup timestamp field " + field);
          }
        });
  }

  /**
   * Reconcile one recovered attempt. The caller supplies independent death or bounded I/O evidence
   * for this PID only. Both must be false when unproven. Never infer an upper bound from
   * cancellation, a drain timeout, or a lack of heartbeats.
   */
  public boolean reconcileRecoveredLocalMaintenance(
      DefaultTableRuntime runtime,
      long processId,
      long newEpoch,
      long nowMs,
      long takeoverSafetyWindowMs,
      boolean externalDeathProven,
      boolean boundedStorageIOProven) {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Probe worker ownership outside the table transaction");
    }
    long id = runtime.getTableIdentifier().getId();
    // EpochShardCoordinator validates and removes the late receipt in the convergence transaction.
    if (workers.consumeExit(
        id,
        processId,
        newEpoch,
        (session, current) -> converge(session, runtime, id, newEpoch, current))) {
      return true;
    }
    LifecycleCheckpoint observed =
        getAs(
            TableRuntimeMapper.class,
            mapper ->
                decode(mapper.getCurrentState(id, TableTransitions.STATE_KEY), id, processId));
    Observation observation = observeOwner(id, observed, nowMs, externalDeathProven);
    return transactions.execute(
        id,
        newEpoch,
        session -> {
          LifecycleCheckpoint current = activeCheckpoint(session, id, processId);
          // Evidence obtained without the row lock cannot be used for a changed attempt or lease.
          if (current.getVersion() != observed.getVersion()) {
            throw conflict(id);
          }
          boolean boundedIo = boundedStorageIOProven || current.getLocalStartedAtMs() == 0L;
          if (evaluateLocalHandoffRelease(
              id,
              current,
              observation,
              nowMs,
              takeoverSafetyWindowMs,
              externalDeathProven,
              boundedIo)) {
            converge(session, runtime, id, newEpoch, current);
            return true;
          }
          // ZooKeeper has no deadline for a foreign session. Keep the first confirmed absence
          // across polls. A live re-registration invalidates that absence.
          long expiry = current.getLocalLeaseObservedExpiryMs();
          if (observation.getLiveness() == OwnerLiveness.ALIVE
              && observation.getObservedLeaseExpiryMs() == 0L) {
            expiry = 0L;
          } else if (observation.getLiveness() != OwnerLiveness.UNKNOWN) {
            expiry = Math.max(expiry, observation.getObservedLeaseExpiryMs());
          }
          if (current.getPhase() != ControlPhase.DRAINING
              || expiry != current.getLocalLeaseObservedExpiryMs()) {
            LifecycleCheckpoint draining = transitions.draining(current);
            if (draining.getPhase() != ControlPhase.DRAINING
                || draining.getProcessId() != processId
                || draining.getMode() != ExecutionMode.LOCAL_AMS_MAINTENANCE) {
              throw conflict(id);
            }
            writeCheckpoint(
                session,
                id,
                current,
                draining.withLocalExecution(
                    current.getLocalOwnerNodeKey(),
                    current.getLocalOwnerIncarnationId(),
                    current.getLocalStartedAtMs(),
                    expiry,
                    current.isLocalGracefulReleased()));
          }
          session.afterCommit(() -> trackWait(id));
          return false;
        });
  }

  /**
   * Explicitly releases a stuck cross-node local maintenance handoff after an operator has
   * externally confirmed the prior owner process is dead. Refuses if a live worker for the same
   * table and process is still tracked in this JVM incarnation.
   */
  public boolean forceReleaseStuckLocalHandoff(
      DefaultTableRuntime runtime, long processId, long newEpoch, String operatorReason) {
    Objects.requireNonNull(runtime, "runtime");
    if (isBlank(operatorReason)) {
      throw new IllegalArgumentException("Operator reason must not be blank");
    }
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Force-release local handoff outside the table transaction");
    }
    long id = runtime.getTableIdentifier().getId();
    String reason = "Local maintenance force-released by operator: " + operatorReason;
    if (workers.consumeExit(
        id,
        processId,
        newEpoch,
        (session, current) -> converge(session, runtime, id, newEpoch, current, reason))) {
      return true;
    }
    return transactions.execute(
        id,
        newEpoch,
        session -> {
          LifecycleCheckpoint current = activeCheckpoint(session, id, processId);
          if (sameIncarnation(current) && isTracked(id, processId)) {
            throw new IllegalStateException(
                "Cannot force-release live local maintenance worker for table "
                    + id
                    + " process "
                    + processId);
          }
          converge(session, runtime, id, newEpoch, current, reason);
          return true;
        });
  }

  private void converge(
      NestedSqlSession session,
      DefaultTableRuntime runtime,
      long tableId,
      long epoch,
      LifecycleCheckpoint current) {
    converge(
        session,
        runtime,
        tableId,
        epoch,
        current,
        "Local maintenance interrupted by ownership transfer");
  }

  private void converge(
      NestedSqlSession session,
      DefaultTableRuntime runtime,
      long tableId,
      long epoch,
      LifecycleCheckpoint current,
      String reason) {
    finish(
        session,
        runtime,
        tableId,
        epoch,
        current,
        Outcome.FAILED,
        null,
        Collections.emptyMap(),
        reason);
    EpochShardCoordinator.clearLocalWorkerBinding(session, tableId, current.getProcessId(), epoch);
  }

  private static boolean isBlank(@Nullable String value) {
    if (value == null) {
      return true;
    }
    for (int i = 0; i < value.length(); ) {
      int codePoint = value.codePointAt(i);
      if (!Character.isWhitespace(codePoint)) {
        return false;
      }
      i += Character.charCount(codePoint);
    }
    return true;
  }

  private Observation observeOwner(
      long tableId, LifecycleCheckpoint checkpoint, long nowMs, boolean externalDeathProven) {
    String owner = checkpoint.getLocalOwnerNodeKey();
    if (externalDeathProven
        || checkpoint.isLocalGracefulReleased()
        || owner == null
        || owner.trim().isEmpty()) {
      return Observation.unknown("Lease evidence unavailable or unnecessary");
    }
    try {
      Observation observation =
          probe.probeOwner(owner, checkpoint.getLocalLeaseObservedExpiryMs(), nowMs);
      return observation == null ? Observation.unknown("Missing owner observation") : observation;
    } catch (RuntimeException unavailable) {
      LOG.warn("Cannot verify local maintenance owner for table {}", tableId, unavailable);
      return Observation.unknown("Owner probe failed");
    }
  }

  /** Non-consuming evidence check. A late receipt is only proof inside consumeLocalExit. */
  public boolean evaluateLocalHandoffRelease(
      long tableId,
      LifecycleCheckpoint checkpoint,
      Observation observation,
      long nowMs,
      long takeoverSafetyWindowMs,
      boolean externalDeathProven,
      boolean boundedStorageIOProven) {
    if (takeoverSafetyWindowMs < 0L) {
      throw new IllegalArgumentException("Negative takeover safety window");
    }
    String owner = checkpoint.getLocalOwnerNodeKey();
    String incarnation = checkpoint.getLocalOwnerIncarnationId();
    boolean verifiedWorkerExit =
        checkpoint.isLocalGracefulReleased()
            || (sameIncarnation(checkpoint) && !isTracked(tableId, checkpoint.getProcessId()));
    boolean verifiedProcessDeath =
        externalDeathProven
            || (nodeKey.equals(owner)
                && incarnation != null
                && !incarnation.trim().isEmpty()
                && !incarnationId.equals(incarnation));
    long expiry =
        Math.max(
            checkpoint.getLocalLeaseObservedExpiryMs(), observation.getObservedLeaseExpiryMs());
    // Subtract only after the positive bound check to avoid overflowing a deadline.
    boolean safetyWindowElapsed =
        expiry > 0 && nowMs >= expiry && nowMs - expiry >= takeoverSafetyWindowMs;
    return verifiedWorkerExit
        || verifiedProcessDeath
        || (observation.getLiveness() == OwnerLiveness.EXPIRED
            && safetyWindowElapsed
            && boundedStorageIOProven);
  }

  private boolean sameIncarnation(LifecycleCheckpoint checkpoint) {
    return nodeKey.equals(checkpoint.getLocalOwnerNodeKey())
        && incarnationId.equals(checkpoint.getLocalOwnerIncarnationId());
  }

  private synchronized void trackWait(long tableId) {
    if (waiting.add(tableId)) {
      metrics.incrementLocalHandoffWaitTables();
    }
  }

  /** Detach the alert only. Live workers remain tracked until their outermost finally. */
  public synchronized void detachTable(long tableId) {
    if (waiting.remove(tableId)) {
      metrics.decrementLocalHandoffWaitTables();
    }
  }

  private static LifecycleCheckpoint activeCheckpoint(
      NestedSqlSession session, long tableId, long processId) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId, processId);
    if (current.getMode() != ExecutionMode.LOCAL_AMS_MAINTENANCE
        || (current.getPhase() != ControlPhase.EXECUTING
            && current.getPhase() != ControlPhase.DRAINING)) {
      throw conflict(tableId);
    }
    return current;
  }

  private static LifecycleCheckpoint readCheckpoint(
      NestedSqlSession session, long tableId, long processId) {
    return decode(
        getMapper(session, TableRuntimeMapper.class)
            .getCurrentState(tableId, TableTransitions.STATE_KEY),
        tableId,
        processId);
  }

  private static LifecycleCheckpoint decode(TableRuntimeState state, long tableId, long processId) {
    if (state == null || processId <= 0) {
      throw conflict(tableId);
    }
    LifecycleCheckpoint current = LifecycleCheckpoint.decode(state);
    if (current.getProcessId() != processId) {
      throw conflict(tableId);
    }
    return current;
  }

  private static void writeCheckpoint(
      NestedSqlSession session,
      long tableId,
      LifecycleCheckpoint current,
      LifecycleCheckpoint next) {
    if (getMapper(session, TableRuntimeMapper.class)
            .setStateValueIfVersion(
                tableId, TableTransitions.STATE_KEY, current.getVersion(), next.encode())
        != 1) {
      throw conflict(tableId);
    }
  }

  private static RuntimeStateConflictException conflict(long tableId) {
    return new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
  }
}
