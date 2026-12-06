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

package org.apache.amoro.controlplane.lance;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.utils.SerializationUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Reference lifecycle SPI for the simulated Lance dataset. */
public final class LanceLifecyclePluginContract implements FormatLifecyclePlugin {
  private final TableFormat format = TableFormat.register(LANCE_FORMAT_NAME);
  private final boolean maintenanceEnabled;

  public LanceLifecyclePluginContract(boolean maintenanceEnabled) {
    this.maintenanceEnabled = maintenanceEnabled;
  }

  @Override
  public String name() {
    return "simulated-lance";
  }

  @Override
  public void open(Map<String, String> properties) {}

  @Override
  public void close() {}

  @Override
  public Set<TableFormat> supportedFormats() {
    return Collections.singleton(format);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat requested) {
    if (!format.equals(requested)) {
      return Collections.emptySet();
    }
    EnumSet<TableActionClass> actions =
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX);
    if (maintenanceEnabled) {
      actions.add(TableActionClass.EXPIRE_VERSIONS);
      actions.add(TableActionClass.RECLAIM_STORAGE);
    }
    return actions;
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat requested) {
    return format.equals(requested)
        ? ActionConflictPolicy.lanceVectorIndexSafe()
        : ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    SimulatedLanceTable table = (SimulatedLanceTable) context.getTable();
    TableVersionStamp version = table.version();
    TableActionClass action = context.getActionClass();
    switch (action) {
      case REWRITE_DATA:
        return table.manifest().fragments.size() > 1
            ? TableActionEvaluation.necessary(
                descriptor(action, ActionUrgency.REWRITE, CapabilityTag.CPU_GENERAL),
                version,
                version)
            : TableActionEvaluation.notNecessary(version);
      case BUILD_INDEX:
        return table.manifest().index == null
            ? TableActionEvaluation.necessary(
                descriptor(action, ActionUrgency.INDEX, CapabilityTag.GPU_VECTOR), version, version)
            : TableActionEvaluation.notNecessary(version);
      case EXPIRE_VERSIONS:
      case RECLAIM_STORAGE:
        if (context.hasActivePins()) {
          return TableActionEvaluation.retryAfter(version, 100);
        }
        return table.hasHistory()
            ? TableActionEvaluation.necessary(
                descriptor(action, ActionUrgency.LOW_GC, CapabilityTag.CPU_GENERAL),
                version,
                TableVersionStamp.empty())
            : TableActionEvaluation.notNecessary(version);
      default:
        return TableActionEvaluation.notNecessary(version);
    }
  }

  private static ActionDescriptor descriptor(
      TableActionClass action, ActionUrgency urgency, CapabilityTag capability) {
    return ActionDescriptor.builder(action, action.defaultActionName(), urgency)
        .requiredCapability(capability)
        .build();
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    SimulatedLanceTable table = (SimulatedLanceTable) context.getTable();
    ActionDescriptor action = context.getDescriptor();
    TableVersionStamp pinned = context.getExpectedPinnedVersion();
    if (!pinned.isEmpty() && !pinned.agreesWith(table.version())) {
      return TableActionPlan.replanRequired(
          action, ExecutionMode.OPTIMIZER_TASKS, table.version(), context.getProcessId());
    }
    if (!action.getActionClass().isOptimizingLane() && context.hasActivePins()) {
      return TableActionPlan.empty(
          action, ExecutionMode.OPTIMIZER_TASKS, pinned, context.getProcessId());
    }
    SimulatedLanceTable.Manifest manifest = table.manifest();
    FragmentInput input = new FragmentInput(action.getActionClass(), manifest);
    return TableActionPlan.optimizerTasks(
        action,
        pinned,
        context.getProcessId(),
        true,
        Collections.singletonList(
            new FragmentTask(context.getTableRuntime().getTableIdentifier().getId(), input)),
        null,
        null,
        0);
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    SimulatedLanceTable table = (SimulatedLanceTable) context.getTable();
    return Optional.of(
        () -> {
          try {
            FragmentTask task = (FragmentTask) context.getSuccessTasks().get(0);
            switch (context.getDescriptor().getActionClass()) {
              case REWRITE_DATA:
                table.publish(
                    task.getInput().version,
                    Collections.singletonList(Paths.get(task.getOutput())),
                    null,
                    transactionId(context.getCommitToken()));
                break;
              case BUILD_INDEX:
                table.publish(
                    task.getInput().version,
                    table.manifest().fragments,
                    Paths.get(task.getOutput()),
                    transactionId(context.getCommitToken()));
                break;
              case EXPIRE_VERSIONS:
                table.expireBefore(Long.MAX_VALUE);
                break;
              case RECLAIM_STORAGE:
                table.reclaimUnreferencedFragments();
                break;
              default:
                throw new IllegalArgumentException(context.getDescriptor().getActionName());
            }
          } catch (IOException failure) {
            throw new UncheckedIOException(failure);
          }
        });
  }

  @Override
  public boolean supportsManagedCommitRecovery(TableFormat requested) {
    return format.equals(requested);
  }

  @Override
  public CommitPublicationProbe publicationProbe(TableFormat requested) {
    if (!format.equals(requested)) {
      return CommitPublicationProbe.unsupported();
    }
    return (table, receipt) -> {
      if (!(table instanceof SimulatedLanceTable) || !receipt.isInFlight()) {
        return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
      }
      try {
        if (((SimulatedLanceTable) table).hasTransaction(transactionId(receipt.getCommitToken()))) {
          return CommitPublicationProbe.ProbeOutcome.PUBLISHED;
        }
      } catch (IOException unavailable) {
        return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
      }
      return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
    };
  }

  public static UUID transactionId(String amoroToken) {
    return UUID.nameUUIDFromBytes(amoroToken.getBytes(StandardCharsets.UTF_8));
  }

  public static final class FragmentInput extends BaseOptimizingInput {
    private final long version;
    private final TableActionClass action;
    private final List<String> fragments;

    private FragmentInput(TableActionClass action, SimulatedLanceTable.Manifest manifest) {
      this.version = manifest.version;
      this.action = action;
      this.fragments = manifest.fragments.stream().map(Path::toString).collect(Collectors.toList());
    }

    public long version() {
      return version;
    }

    public byte[] execute(Path output) throws IOException {
      if (action == TableActionClass.REWRITE_DATA || action == TableActionClass.BUILD_INDEX) {
        List<String> rows =
            SimulatedLanceTable.readRows(
                fragments.stream().map(Paths::get).collect(Collectors.toList()));
        if (action == TableActionClass.BUILD_INDEX) {
          // A deterministic test index binds row IDs to this exact manifest version.
          rows.replaceAll(row -> row.substring(0, row.indexOf(',')));
          rows.add(0, "IVF_PQ@" + version);
        }
        Files.write(output, rows, StandardCharsets.UTF_8);
      }
      return SerializationUtil.simpleSerialize(output.toString()).array();
    }
  }

  public static final class FragmentTask
      extends StagedTaskDescriptor<FragmentInput, String, TaskMetricsSummary> {
    private FragmentTask(long tableId, FragmentInput input) {
      super(tableId, input, new HashMap<>());
    }

    @Override
    protected void calculateSummary() {
      summary = humanReadable -> Collections.emptyMap();
    }

    @Override
    protected String deserializeOutput(byte[] bytes) {
      return SerializationUtil.simpleDeserialize(bytes);
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return summary;
    }
  }
}
