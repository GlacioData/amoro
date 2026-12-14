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

package org.apache.amoro.formats.paimon.controlplane;

import static org.apache.amoro.shade.guava32.com.google.common.base.Preconditions.checkArgument;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.config.ConfigHelpers;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.commit.PaimonTableCommit;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonPrimaryKeyOptimizingPlanner;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyTableCommit;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.shade.guava32.com.google.common.base.CharMatcher;
import org.apache.amoro.shade.guava32.com.google.common.base.Throwables;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.descriptor.AMSColumnInfo;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.utils.TimeUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Native Paimon compaction, metadata synchronization and Spark maintenance. */
public final class PaimonFormatLifecyclePlugin implements FormatLifecyclePlugin {
  public static final String PLUGIN_NAME = "paimon";

  private static final Logger LOG = LoggerFactory.getLogger(PaimonFormatLifecyclePlugin.class);
  private static final String SYNC = "sync-table-meta";
  private static final String EXPIRE = "expire-snapshots";
  private static final String CLEAN = "clean-orphans";
  private static final long START_DELAY_MILLIS = 10_000L;
  private static final long PIN_RETRY_MILLIS = 30_000L;
  private static final int MIN_RETAIN_MAX = 10;
  private static final int DEFAULT_REMOTE_RETRIES = 3;
  private static final ExecutionRequirement STATIC_TABLE =
      ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE);
  private final PaimonCommitPublicationProbe publicationProbe = new PaimonCommitPublicationProbe();
  private volatile Settings settings =
      new Settings(Collections.emptyMap(), System.currentTimeMillis());
  private volatile Map<String, String> executionUsers = Collections.emptyMap();

  public PaimonFormatLifecyclePlugin() {}

  /** Temporary source compatibility for AMS callers pending migration to the native plugin. */
  @Deprecated
  public PaimonFormatLifecyclePlugin(ProcessFactory ignored) {
    this();
  }

  @Override
  public String name() {
    return PLUGIN_NAME;
  }

  @Override
  public FormatLifecyclePlugin bindProcessFactory(ProcessFactory factory) {
    return this;
  }

  @Override
  public void validateProperties(Map<String, String> properties) {
    new Settings(properties, System.currentTimeMillis());
  }

  @Override
  public void open(Map<String, String> properties) {
    validateProperties(properties);
    settings = new Settings(properties, System.currentTimeMillis());
  }

  @Override
  public void availableExecuteEngines(Collection<ExecuteEngine> engines) {
    Map<String, String> users = new HashMap<>();
    if (engines != null) {
      for (ExecuteEngine engine : engines) {
        if (engine instanceof HttpRemoteSparkStandAloneSubmit) {
          String user = ((HttpRemoteSparkStandAloneSubmit) engine).configuredExecuteUser();
          if (user != null && !user.trim().isEmpty()) {
            users.put(engine.name(), user);
          }
        }
      }
    }
    executionUsers = Collections.unmodifiableMap(users);
  }

  @Override
  public void close() {
    executionUsers = Collections.emptyMap();
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    return Collections.singleton(TableFormat.PAIMON);
  }

  @Override
  public boolean isOptimizingEnabled(TableFormat format) {
    return format == TableFormat.PAIMON
        && settings.actions.containsKey(TableActionClass.REWRITE_DATA);
  }

  @Override
  public boolean isOptimizingEligible(TableRuntime runtime) {
    return PaimonOptimizingEligibility.isEligible(runtime.getTableConfig());
  }

  @Override
  public boolean isActionEnabled(
      @Nullable TableRuntime runtime, @Nullable ActionDescriptor action) {
    if (runtime == null || action == null || runtime.getFormat() != TableFormat.PAIMON) {
      return false;
    }
    Settings config = settings;
    TableActionClass actionClass = action.getActionClass();
    String configuredName = config.actions.get(actionClass);
    if (configuredName == null || !configuredName.equalsIgnoreCase(action.getActionName())) {
      return false;
    }
    if (actionClass == TableActionClass.SYNC_METADATA) {
      return true;
    }
    return isOptimizingEligible(runtime);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat format) {
    return format == TableFormat.PAIMON ? settings.actions.keySet() : Collections.emptySet();
  }

  @Override
  public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
    String name = format == TableFormat.PAIMON ? settings.actions.get(actionClass) : null;
    return name == null ? Collections.emptyList() : Collections.singletonList(name);
  }

  @Override
  public Optional<Duration> initialDelay(TableFormat format, String actionName) {
    Settings config = settings;
    return format == TableFormat.PAIMON
            && SYNC.equalsIgnoreCase(actionName)
            && config.actions.containsKey(TableActionClass.SYNC_METADATA)
        ? config.initialDelay
        : Optional.empty();
  }

  @Override
  public Optional<Duration> scheduleInterval(
      TableFormat format, TableRuntime runtime, String actionName) {
    Settings config = settings;
    if (format != TableFormat.PAIMON) {
      return Optional.empty();
    }
    if (SYNC.equalsIgnoreCase(actionName)
        && config.actions.containsKey(TableActionClass.SYNC_METADATA)) {
      return Optional.of(config.syncInterval);
    }
    if (EXPIRE.equalsIgnoreCase(actionName)
        && config.actions.containsKey(TableActionClass.EXPIRE_VERSIONS)) {
      return Optional.of(config.expireInterval(runtime == null ? null : runtime.getTableConfig()));
    }
    if (CLEAN.equalsIgnoreCase(actionName)
        && config.actions.containsKey(TableActionClass.RECLAIM_STORAGE)) {
      return Optional.of(config.cleanInterval);
    }
    return Optional.empty();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Settings config = settings;
    TableRuntime runtime = context.getTableRuntime();
    TableActionClass action = context.getActionClass();
    String name = config.actions.get(action);
    String requested = context.getActionName();
    if (requested == null && context.getLegacyAction() != null) {
      requested = context.getLegacyAction().getName();
    }
    TableVersionStamp observed = context.getObservedVersion();
    if (runtime.getFormat() != TableFormat.PAIMON
        || name == null
        || (requested != null && !name.equalsIgnoreCase(requested))) {
      return TableActionEvaluation.notNecessary(observed);
    }
    if (action == TableActionClass.REWRITE_DATA) {
      return evaluateRewrite(context);
    }

    long now = context.getEvaluateTimeMillis();
    ExecutionRequirement requirement;
    if (action == TableActionClass.SYNC_METADATA) {
      // AMS schedules subsequent runs from lastSuccessAtMs.
      if (now < config.firstSyncAt) {
        return TableActionEvaluation.notNecessary(observed, config.firstSyncAt - now);
      }
      requirement = config.sync;
    } else {
      Map<String, String> properties = runtime.getTableConfig();
      if (!PaimonOptimizingEligibility.isEligible(properties)) {
        return TableActionEvaluation.notNecessary(observed);
      }
      boolean expire = action == TableActionClass.EXPIRE_VERSIONS;
      Duration interval = expire ? config.expireInterval(properties) : config.cleanInterval;
      TableCleanupState cleanup = runtime.getState(TableCleanupState.KEY);
      long last =
          expire ? cleanup.getLastSnapshotsExpiringTime() : cleanup.getLastOrphanFilesCleanTime();
      long remaining = interval.toMillis() - (now - last);
      if (remaining > 0) {
        return TableActionEvaluation.notNecessary(observed, remaining);
      }
      if (context.hasActivePins()) {
        return TableActionEvaluation.retryAfter(observed, PIN_RETRY_MILLIS);
      }
      if (expire) {
        if (!exceedsRetainMax(runtime, context.getTable(), properties)) {
          return TableActionEvaluation.notNecessary(observed);
        }
        requirement = config.expire;
      } else {
        requirement = config.cleanRequirement(runtime, context.getTable(), now, last);
        if (requirement == null) {
          return TableActionEvaluation.notNecessary(observed);
        }
      }
    }
    ActionUrgency urgency =
        action == TableActionClass.RECLAIM_STORAGE
            ? ActionUrgency.LOW_GC
            : ActionUrgency.NORMAL_MAINTENANCE;
    ActionDescriptor descriptor =
        ActionDescriptor.builder(action, name, urgency).createdAtMillis(now).build();
    return TableActionEvaluation.necessaryWithRequirement(
        descriptor, observed, TableVersionStamp.empty(), requirement);
  }

  private static boolean exceedsRetainMax(
      TableRuntime runtime, @Nullable AmoroTable<?> table, Map<String, String> properties) {
    long count;
    try {
      AmoroTable<?> target = table == null ? runtime.loadTable() : table;
      count = target.snapshotCount();
    } catch (RuntimeException e) {
      LOG.warn("Cannot read Paimon snapshot count for {}", runtime.getTableIdentifier(), e);
      return false;
    }
    try {
      return count > retainMax(properties);
    } catch (NumberFormatException e) {
      // Keep the evaluation floor, but never publish a malformed retention option.
      return count > MIN_RETAIN_MAX;
    }
  }

  private static long lastCommitTime(TableRuntime runtime, @Nullable AmoroTable<?> table) {
    try {
      TableSnapshot snapshot = (table == null ? runtime.loadTable() : table).currentSnapshot();
      if (snapshot == null) {
        throw new IllegalStateException("No Paimon snapshot exists");
      }
      return snapshot.commitTime();
    } catch (RuntimeException e) {
      throw new IllegalStateException(
          "Cannot read latest Paimon snapshot for table " + runtime.getTableIdentifier(), e);
    }
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    Settings config = settings;
    ActionDescriptor descriptor = context.getDescriptor();
    TableActionClass action = descriptor.getActionClass();
    TableRuntime runtime = context.getTableRuntime();
    ExecutionRequirement admitted = context.getAdmittedRequirement();
    TableVersionStamp pin = context.getExpectedPinnedVersion();
    long processId = context.getProcessId();
    if (runtime.getFormat() != TableFormat.PAIMON
        || !descriptor.getActionName().equalsIgnoreCase(config.actions.get(action))) {
      return TableActionPlan.empty(
          descriptor,
          admitted == null ? ExecutionMode.OPTIMIZER_TASKS : admitted.getMode(),
          pin,
          processId);
    }
    if (action == TableActionClass.REWRITE_DATA) {
      return planRewrite(context);
    }

    if (action == TableActionClass.SYNC_METADATA) {
      if (admitted != null && !config.sync.equals(admitted)) {
        return TableActionPlan.replanRequired(descriptor, config.sync.getMode(), pin, processId);
      }
      return TableActionPlan.localMaintenance(
          descriptor,
          pin,
          processId,
          LocalMaintenanceSpec.custom(PaimonFormatLifecyclePlugin::syncMetadata));
    }
    ExecutionMode mode =
        admitted == null ? ExecutionMode.EXTERNAL_ASYNC_ENGINE : admitted.getMode();
    Map<String, String> properties = runtime.getTableConfig();
    if (context.hasActivePins() || !PaimonOptimizingEligibility.isEligible(properties)) {
      return TableActionPlan.empty(descriptor, mode, pin, processId);
    }
    long now =
        context.getPlanTimeMillis() > 0 ? context.getPlanTimeMillis() : System.currentTimeMillis();
    ExecutionRequirement required = config.expire;
    if (action == TableActionClass.RECLAIM_STORAGE) {
      long last = runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime();
      if (now - last < config.cleanInterval.toMillis()) {
        return TableActionPlan.empty(descriptor, mode, pin, processId);
      }
      required = config.cleanRequirement(runtime, context.getTable(), now, last);
      if (required == null) {
        return TableActionPlan.empty(descriptor, mode, pin, processId);
      }
    }
    if (admitted != null && !required.equals(admitted)) {
      return TableActionPlan.replanRequired(descriptor, required.getMode(), pin, processId);
    }
    if (required.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
      return TableActionPlan.localMaintenance(
          descriptor,
          pin,
          processId,
          LocalMaintenanceSpec.custom(
              ignored -> Collections.emptyMap(),
              CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
              descriptor.getCreatedAtMillis(),
              Collections.emptyMap()));
    }
    ExternalAsyncJobSpec job =
        sparkJob(
            config,
            required.getEngineName(),
            descriptor,
            runtime.getTableIdentifier(),
            properties,
            now);
    return TableActionPlan.externalAsyncEngine(descriptor, pin, processId, job);
  }

  private static Map<String, String> syncMetadata(LocalActionExecutionContext context) {
    AmoroTable<?> loaded = context.loadTable();
    ServerTableIdentifier id = context.getTableIdentifier();
    if (!(loaded instanceof PaimonTable) || !(loaded.originalTable() instanceof FileStoreTable)) {
      LOG.warn("Skipping metadata sync for unsupported Paimon table {}", id);
      return Collections.emptyMap();
    }
    PaimonTable table = (PaimonTable) loaded;
    FileStoreTable store = (FileStoreTable) table.originalTable();
    try {
      PaimonTableCreationTime creation = table.doAs(() -> PaimonTableCreationTime.read(store));
      context.updateFormatStateFenced(PaimonTableCreationTime.KEY, previous -> creation);
    } catch (RuntimeException e) {
      // A persistence layer may wrap the fence failure. Never continue under a stale lease.
      for (Throwable cause : Throwables.getCausalChain(e)) {
        if (cause instanceof RuntimeStateConflictException
            || cause instanceof CancellationException) {
          throw (RuntimeException) cause;
        }
      }
      LOG.warn("Unable to sync schema creation time for {}", id, e);
    }

    TableSnapshot snapshot = table.currentSnapshot();
    String changeLocation = null;
    try {
      changeLocation = store.store().changelogManager().changelogDirectory().toString();
    } catch (Exception e) {
      LOG.debug("No changelog directory for {}", id, e);
    }
    List<AMSColumnInfo> columns =
        store.rowType().getFields().stream()
            .map(
                field ->
                    new AMSColumnInfo(
                        field.name(),
                        field.type().asSQLString(),
                        !field.type().isNullable(),
                        field.description()))
            .collect(Collectors.toList());
    context.syncExternalTableMetadata(
        ExternalTableMetadataSnapshot.builder(id)
            .tableLocation(store.location().toString())
            .baseLocation(store.store().pathFactory().dataFilePath().toString())
            .changeLocation(changeLocation)
            .primaryKey(
                store.primaryKeys().isEmpty() ? null : String.join(",", store.primaryKeys()))
            .properties(table.properties())
            .schemaJson(JacksonUtil.toJSONString(columns))
            .bucketMode(store.bucketMode().toString())
            .numBuckets(CoreOptions.fromMap(store.options()).bucket())
            .snapshotId(snapshot == null ? null : snapshot.id())
            .tableComment(store.comment().orElse(null))
            .build());
    return Collections.emptyMap();
  }

  private ExternalAsyncJobSpec sparkJob(
      Settings config,
      String engine,
      ActionDescriptor descriptor,
      ServerTableIdentifier id,
      Map<String, String> properties,
      long triggerTime) {
    String table =
        HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral(
            nonBlank("database", id.getDatabase()) + "." + nonBlank("table", id.getTableName()));
    Map<String, String> params = new LinkedHashMap<>();
    CleanupTimestampField field;
    Long override = null;
    String hql;
    if (descriptor.getActionClass() == TableActionClass.EXPIRE_VERSIONS) {
      Duration retained = retention(properties);
      String olderThan = new Timestamp(triggerTime - retained.toMillis()).toString();
      params.put("older_than", olderThan);
      hql =
          "CALL sys.expire_snapshots(table => '"
              + table
              + "', retain_max => "
              + retainMax(properties)
              + ", older_than => '"
              + olderThan
              + "', options => '"
              + HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral(snapshotOptions(properties))
              + "')";
      field = CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME;
    } else {
      hql = "CALL sys.remove_orphan_files(table => '" + table + "')";
      params.put("clean-orphans-trigger-time", Long.toString(triggerTime));
      field = CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME;
      override = triggerTime;
    }
    HttpRemoteSparkStandAloneSubmit.validateSparkSql(hql);
    if (HttpRemoteSparkStandAloneSubmit.ENGINE_NAME.equals(engine)) {
      positiveInt("spark-version", config.sparkVersion);
    }
    String user = nonBlank("execute.user", executionUsers.getOrDefault(engine, "sljdp"));
    params.put("hql", hql);
    params.put("curUser", user);
    params.put("logUser", user);
    params.put("group", user);
    params.put("userId", "470");
    params.put("sparkVersion", config.sparkVersion);
    params.put("sourceTag", "AMORO");
    Map<String, String> conf = new LinkedHashMap<>();
    conf.put("sparkVersion", config.sparkVersion);
    conf.put("spark.custom.paimon.version", "1.3");
    params.put("conf", JacksonUtil.toJSONString(conf));
    return ExternalAsyncJobSpec.of(
        descriptor.getActionName(), engine, params, DEFAULT_REMOTE_RETRIES, field, override);
  }

  private static Duration retention(Map<String, String> properties) {
    String value =
        properties == null ? null : properties.get(CoreOptions.SNAPSHOT_TIME_RETAINED.key());
    return value == null || value.trim().isEmpty()
        ? CoreOptions.SNAPSHOT_TIME_RETAINED.defaultValue()
        : TimeUtils.parseDuration(value);
  }

  private static int retainMax(Map<String, String> properties) {
    String value = properties.get(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key());
    return value == null || value.trim().isEmpty()
        ? MIN_RETAIN_MAX
        : Math.max(MIN_RETAIN_MAX, Integer.parseInt(value.trim()));
  }

  private static String snapshotOptions(Map<String, String> properties) {
    String limit = CoreOptions.SNAPSHOT_EXPIRE_LIMIT.key();
    String mode = CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE.key();
    String ignoreEmpty = CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT.key();
    String cleanEmpty = CoreOptions.SNAPSHOT_CLEAN_EMPTY_DIRECTORIES.key();
    String executionMode = option(properties, mode, "async");
    checkArgument(
        "sync".equalsIgnoreCase(executionMode) || "async".equalsIgnoreCase(executionMode),
        "Invalid %s: %s",
        mode,
        executionMode);
    return String.join(
        ",",
        limit + "=" + positiveInt(limit, option(properties, limit, "500")),
        mode + "=" + executionMode,
        ignoreEmpty + "=" + bool(ignoreEmpty, option(properties, ignoreEmpty, "true")),
        cleanEmpty + "=" + bool(cleanEmpty, option(properties, cleanEmpty, "true")));
  }

  private static String option(Map<String, String> properties, String key, String fallback) {
    String value = properties.get(key);
    return value == null || value.trim().isEmpty() ? fallback : value.trim();
  }

  private static boolean bool(String key, String value) {
    checkArgument(
        "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
        "Invalid boolean for %s: %s",
        key,
        value);
    return Boolean.parseBoolean(value);
  }

  private static int positiveInt(String key, String value) {
    try {
      int number = Integer.parseInt(value);
      checkArgument(number > 0, "%s must be positive", key);
      return number;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Invalid integer for " + key, e);
    }
  }

  private static String nonBlank(String key, String value) {
    checkArgument(
        value != null && !CharMatcher.whitespace().matchesAllOf(value),
        "%s must not be blank",
        key);
    return value;
  }

  /** Parsed completely before publication, including options of disabled actions. */
  private static final class Settings {
    private final Map<TableActionClass, String> actions;
    private final Optional<Duration> initialDelay;
    private final long firstSyncAt;
    private final Duration syncInterval;
    private final Duration expireInterval;
    private final Duration cleanInterval;
    private final Duration staticThreshold;
    private final ExecutionRequirement sync;
    private final ExecutionRequirement expire;
    private final ExecutionRequirement clean;
    private final String sparkVersion;

    private Settings(Map<String, String> properties, long openedAt) {
      Map<String, String> remaining =
          properties == null ? new HashMap<>() : new HashMap<>(properties);
      Map<TableActionClass, String> enabled = new EnumMap<>(TableActionClass.class);
      if (enabled(remaining, "optimizing.enabled")) {
        enabled.put(
            TableActionClass.REWRITE_DATA, TableActionClass.REWRITE_DATA.defaultActionName());
      }
      if (enabled(remaining, SYNC + ".enabled")) {
        enabled.put(TableActionClass.SYNC_METADATA, SYNC);
      }
      if (enabled(remaining, EXPIRE + ".enabled")) {
        enabled.put(TableActionClass.EXPIRE_VERSIONS, EXPIRE);
      }
      if (enabled(remaining, CLEAN + ".enabled")) {
        enabled.put(TableActionClass.RECLAIM_STORAGE, CLEAN);
      }
      actions = Collections.unmodifiableMap(enabled);
      String delay = remaining.remove(SYNC + ".initial-delay");
      initialDelay =
          delay == null || delay.trim().isEmpty()
              ? Optional.empty()
              : Optional.of(duration(SYNC + ".initial-delay", delay, true));
      syncInterval = interval(remaining, SYNC + ".interval", Duration.ofHours(48));
      long delayMillis = initialDelay.orElse(syncInterval).toMillis();
      checkArgument(
          delayMillis <= Long.MAX_VALUE - START_DELAY_MILLIS - openedAt,
          "Initial sync-table-meta delay overflows the scheduling timestamp");
      firstSyncAt = openedAt + START_DELAY_MILLIS + delayMillis;
      String parallelism = SYNC + ".trigger-parallelism";
      sync =
          ExecutionRequirement.localMaintenance(
              positiveInt(parallelism, value(remaining, parallelism, "2")),
              PinExclusionCapability.NONE);
      expireInterval = interval(remaining, EXPIRE + ".interval", Duration.ofHours(24));
      cleanInterval = interval(remaining, CLEAN + ".interval", Duration.ofHours(48));
      staticThreshold = interval(remaining, CLEAN + ".static-table-threshold", Duration.ofDays(6));
      expire = engine(remaining, EXPIRE + ".engine");
      clean = engine(remaining, CLEAN + ".engine");
      sparkVersion = value(remaining, "spark-version", "354");
      positiveInt("spark-version", sparkVersion);
      checkArgument(
          remaining.isEmpty(), "Unknown Paimon lifecycle properties: %s", remaining.keySet());
    }

    private static String value(Map<String, String> remaining, String key, String fallback) {
      return remaining.containsKey(key) ? nonBlank(key, remaining.remove(key)).trim() : fallback;
    }

    private static boolean enabled(Map<String, String> remaining, String key) {
      return bool(key, value(remaining, key, "true"));
    }

    private static ExecutionRequirement engine(Map<String, String> remaining, String key) {
      return ExecutionRequirement.externalAsyncEngine(
          value(remaining, key, HttpRemoteSparkStandAloneSubmit.ENGINE_NAME),
          PinExclusionCapability.NONE);
    }

    private static Duration interval(Map<String, String> remaining, String key, Duration fallback) {
      return remaining.containsKey(key)
          ? duration(key, nonBlank(key, remaining.remove(key)), false)
          : fallback;
    }

    private static Duration duration(String key, String text, boolean allowZero) {
      try {
        Duration result = ConfigHelpers.TimeUtils.parseDuration(text);
        checkArgument(!result.isNegative() && (allowZero || !result.isZero()), "Invalid duration");
        result.toMillis();
        return result;
      } catch (RuntimeException e) {
        throw new IllegalArgumentException("Invalid duration for " + key + ": " + text, e);
      }
    }

    private Duration expireInterval(Map<String, String> properties) {
      try {
        Duration retained = retention(properties);
        retained.toMillis();
        if (retained.compareTo(Duration.ofHours(1)) > 0) {
          return retained;
        }
      } catch (RuntimeException e) {
        LOG.warn("Invalid Paimon retention, using configured expiration interval", e);
      }
      return expireInterval;
    }

    @Nullable
    private ExecutionRequirement cleanRequirement(
        TableRuntime runtime, @Nullable AmoroTable<?> table, long now, long lastExecuteTime) {
      long committed = lastCommitTime(runtime, table);
      if (now - committed >= staticThreshold.toMillis()) {
        return STATIC_TABLE;
      }
      return committed <= lastExecuteTime ? null : clean;
    }
  }

  private TableActionEvaluation evaluateRewrite(ActionEvalContext context) {
    TableRuntime runtime = context.getTableRuntime();
    boolean eligible = isOptimizingEligible(runtime);
    TableVersionStamp observed = context.getObservedVersion();
    AmoroTable<?> table = context.getTable();
    if (observed.isEmpty()) {
      AmoroTable<?> source = table == null && eligible ? runtime.loadTable() : table;
      if (source != null) {
        observed = TableVersionStamp.fromSnapshot(source.currentSnapshot());
      }
    }
    if (!eligible
        || observed.isEmpty()
        || (!context.isForceEvaluate() && observed.equals(context.getLastReconciledVersion()))) {
      return TableActionEvaluation.notNecessary(observed);
    }
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA,
                TableActionClass.REWRITE_DATA.defaultActionName(),
                ActionUrgency.REWRITE)
            .createdAtMillis(context.getEvaluateTimeMillis())
            .build();
    TableActionEvaluation candidate =
        TableActionEvaluation.necessary(descriptor, observed, observed);
    if (!(table instanceof PaimonTable) || context.getOptimizationContext() == null) {
      return candidate;
    }
    Optional<PendingInputResult> scan =
        table.evaluatePendingInput(context.getOptimizationContext(), Integer.MAX_VALUE);
    return scan.isPresent()
        ? candidate.confirmDemand(scan.get(), context.getEvaluateTimeMillis())
        : TableActionEvaluation.notNecessary(observed);
  }

  private TableActionPlan planRewrite(ActionPlanContext context) {
    TableRuntime runtime = context.getTableRuntime();
    ActionDescriptor descriptor = context.getDescriptor();
    ExecutionMode mode = ExecutionMode.OPTIMIZER_TASKS;
    TableVersionStamp expected = context.getExpectedPinnedVersion();
    if (context.getAdmittedRequirement() != null
        && !ExecutionRequirement.optimizerTasks(descriptor.getRequiredCapability())
            .equals(context.getAdmittedRequirement())) {
      return TableActionPlan.replanRequired(descriptor, mode, expected, context.getProcessId());
    }
    if (!isOptimizingEligible(runtime)) {
      return TableActionPlan.empty(descriptor, mode, TableVersionStamp.empty(), 0L);
    }
    AmoroTable<?> loaded = context.getTable() == null ? runtime.loadTable() : context.getTable();
    if (!(loaded instanceof PaimonTable)) {
      throw new IllegalStateException("Paimon optimizing requires a PaimonTable");
    }
    TableConfiguration configuration = runtime.getTableConfiguration();
    OptimizingConfig optimizing =
        configuration == null ? null : configuration.getOptimizingConfig();
    int retries = optimizing == null ? 0 : Math.max(0, optimizing.getMaxExecuteRetryCount());
    TableOptimizingPlanner planner = createPlanner(context, (PaimonTable) loaded, optimizing);
    if (!planner.isNecessary()) {
      return TableActionPlan.empty(
          descriptor, mode, TableVersionStamp.empty(), planner.getProcessId());
    }
    OptimizingPlanResult<?> result = planner.plan();
    long processId = result.getProcessId();
    // Both Paimon planners target a single snapshot.
    TableVersionStamp planned =
        result.getTargetSnapshotId() < 0
            ? TableVersionStamp.empty()
            : TableVersionStamp.of(
                Collections.singletonMap(
                    TableVersionStamp.DEFAULT_DOMAIN, result.getTargetSnapshotId()),
                TableVersionStamp.UNKNOWN_ORDER,
                null);
    if (!expected.isEmpty()) {
      if (!expected.agreesWith(planned)) {
        return TableActionPlan.replanRequired(descriptor, mode, planned, processId);
      }
      // The retention order is only valid for the snapshot that was actually pinned.
      planned =
          TableVersionStamp.of(
              planned.getDomainVersions(), expected.getRetentionOrderMillis(), null);
    }
    if (result.getTasks().isEmpty()) {
      return TableActionPlan.empty(descriptor, mode, planned, processId);
    }
    return TableActionPlan.optimizerTasks(
        descriptor,
        planned,
        processId,
        true,
        result.getTasks(),
        result.getFromSequence(),
        result.getToSequence(),
        retries,
        result.getOptimizingType());
  }

  private static TableOptimizingPlanner createPlanner(
      ActionPlanContext context, PaimonTable table, @Nullable OptimizingConfig optimizing) {
    TableRuntime runtime = context.getTableRuntime();
    ServerTableIdentifier id = runtime.getTableIdentifier();
    long tableId = id == null || id.getId() == null ? 0L : id.getId();
    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    double cores = context.getAvailableCores() > 0 ? context.getAvailableCores() : 1.0;
    long maxInput = context.getMaxInputSizePerThread();
    OptimizationContext history =
        runtime instanceof OptimizationContext ? (OptimizationContext) runtime : null;
    if (optimizing == null && history != null) {
      optimizing = history.getOptimizingConfig();
    }
    long minor = history == null ? 0L : history.getLastMinorOptimizingTime();
    long major = history == null ? 0L : history.getLastMajorOptimizingTime();
    long full = history == null ? 0L : history.getLastFullOptimizingTime();
    if (PaimonPrimaryKeyOptimizingPlanner.supports(table)) {
      return new PaimonPrimaryKeyOptimizingPlanner(
          table,
          tableId,
          processId,
          cores,
          maxInput,
          optimizing,
          minor,
          major,
          full,
          null,
          history,
          context.getReusableAnalysis());
    }
    return new PaimonOptimizingPlanner(
        table,
        tableId,
        processId,
        cores,
        maxInput,
        optimizing,
        minor,
        major,
        full,
        null,
        history,
        context.getReusableAnalysis());
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    if (!isOptimizingEnabled(context.getTable().format())
        || context.getDescriptor().getActionClass() != TableActionClass.REWRITE_DATA) {
      return Optional.empty();
    }
    if (!(context.getTable() instanceof PaimonTable)) {
      throw new IllegalStateException("Paimon commit requires a PaimonTable");
    }
    // DDL may have changed the schema or bucket mode while the tasks were running.
    PaimonTable cached = (PaimonTable) context.getTable();
    PaimonTable table = cached.refreshCatalogTable().orElse(cached);
    Object raw = table.originalTable();
    List<PaimonCompactionTask> append = new ArrayList<>();
    List<PaimonPrimaryKeyCompactionTask> primary = new ArrayList<>();
    for (StagedTaskDescriptor<?, ?, ?> task : context.getSuccessTasks()) {
      if (task instanceof PaimonPrimaryKeyCompactionTask) {
        primary.add((PaimonPrimaryKeyCompactionTask) task);
      } else if (task instanceof PaimonCompactionTask) {
        append.add((PaimonCompactionTask) task);
      } else {
        throw new IllegalStateException(
            "Unsupported Paimon task type " + task.getClass().getName());
      }
    }
    if (!primary.isEmpty()) {
      if (!append.isEmpty()) {
        throw new IllegalStateException("Cannot commit mixed Paimon task types");
      }
      if (!(raw instanceof FileStoreTable) || raw instanceof AppendOnlyFileStoreTable) {
        throw new IllegalStateException(
            "Paimon primary-key commit requires a primary-key FileStoreTable");
      }
      FileStoreTable store = (FileStoreTable) raw;
      if (store.primaryKeys() == null
          || store.primaryKeys().isEmpty()
          || (store.bucketMode() != BucketMode.HASH_FIXED
              && store.bucketMode() != BucketMode.HASH_DYNAMIC)) {
        throw new IllegalStateException(
            "Paimon primary-key commit requires HASH_FIXED or HASH_DYNAMIC buckets");
      }
      return Optional.of(new PaimonPrimaryKeyTableCommit(table, store, primary));
    }
    if (!(raw instanceof AppendOnlyFileStoreTable) || append.isEmpty()) {
      throw new IllegalStateException(
          "Paimon append commit requires an append-only table and success tasks");
    }
    PaimonCompactionInput identity = append.get(0).getInput();
    for (PaimonCompactionTask task : append) {
      PaimonCompactionInput input = task.getInput();
      if (input == null
          || input.getCommitUser() == null
          || input.getCommitUser().isEmpty()
          || input.getCommitIdentifier() <= 0
          || !input.getCommitUser().equals(identity.getCommitUser())
          || input.getCommitIdentifier() != identity.getCommitIdentifier()) {
        throw new IllegalStateException("Missing or inconsistent Paimon append commit identity");
      }
    }
    return Optional.of(
        new PaimonTableCommit(
            table,
            (AppendOnlyFileStoreTable) raw,
            append,
            identity.getCommitUser(),
            identity.getCommitIdentifier()));
  }

  @Override
  public Optional<String> extractCommitToken(@Nullable TableActionPlan plan) {
    return PaimonCommitPublicationProbe.extractCommitToken(plan);
  }

  @Override
  public Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    if (tasks.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        PaimonCommitPublicationProbe.extractTaskCommitToken(tasks)
            .orElseThrow(
                () -> new IllegalArgumentException("Missing Paimon recovery commit identity")));
  }

  @Override
  public boolean supportsManagedCommitRecovery(@Nullable TableFormat format) {
    return format == TableFormat.PAIMON;
  }

  @Override
  public boolean supportsRecoveryCommitReplay() {
    return true;
  }

  @Override
  public boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
    if (type != OptimizingType.FULL) {
      return false;
    }
    AmoroTable<?> loaded = table.get();
    return loaded instanceof PaimonTable
        && loaded.originalTable() instanceof PrimaryKeyFileStoreTable;
  }

  @Override
  public boolean supportsReplanOnRecovery(OptimizingType type) {
    return type == OptimizingType.FULL;
  }

  @Override
  public boolean supportsReadOnlyFullReconciliation() {
    return true;
  }

  @Override
  public CommitPublicationProbe publicationProbe(@Nullable TableFormat format) {
    return format == TableFormat.PAIMON ? publicationProbe : CommitPublicationProbe.unsupported();
  }
}
