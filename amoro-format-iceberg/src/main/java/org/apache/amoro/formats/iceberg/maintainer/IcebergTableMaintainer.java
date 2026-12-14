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

package org.apache.amoro.formats.iceberg.maintainer;

import static org.apache.amoro.shade.guava32.com.google.common.primitives.Longs.min;

import org.apache.amoro.api.CommitMetaProducer;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.config.TagConfiguration;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.iceberg.controlplane.VersionPinRetentionGuard;
import org.apache.amoro.formats.iceberg.utils.IcebergTableUtil;
import org.apache.amoro.formats.iceberg.utils.RollingFileCleaner;
import org.apache.amoro.iceberg.Constants;
import org.apache.amoro.io.AuthenticatedFileIO;
import org.apache.amoro.io.PathInfo;
import org.apache.amoro.io.SupportsFileSystemOperations;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Strings;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.TableFileUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReachableFileCleanupBridge;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.SerializableFunction;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Table maintainer for Iceberg tables. */
public class IcebergTableMaintainer implements TableMaintainer {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableMaintainer.class);

  public static final String METADATA_FOLDER_NAME = "metadata";
  public static final String DATA_FOLDER_NAME = "data";
  // same as org.apache.iceberg.flink.sink.IcebergFilesCommitter#FLINK_JOB_ID
  public static final String FLINK_JOB_ID = "flink.job-id";
  // same as org.apache.iceberg.flink.sink.IcebergFilesCommitter#MAX_COMMITTED_CHECKPOINT_ID
  public static final String FLINK_MAX_COMMITTED_CHECKPOINT_ID =
      "flink.max-committed-checkpoint-id";

  public static final String EXPIRE_TIMESTAMP_MS = "TIMESTAMP_MS";
  public static final String EXPIRE_TIMESTAMP_S = "TIMESTAMP_S";

  /**
   * Outcome summary key honored by {@code LocalMaintenanceExecutor} to avoid advancing watermarks
   * on deferral.
   */
  public static final String OUTCOME_KEY = "outcome";

  /** Summary value signaling snapshot expiration was conservatively deferred due to active pins. */
  public static final String OUTCOME_SKIPPED_DEFERRED = "SKIPPED_DEFERRED";

  public static final Set<String> AMORO_MAINTAIN_COMMITS =
      Sets.newHashSet(
          CommitMetaProducer.OPTIMIZE.name(),
          CommitMetaProducer.DATA_EXPIRATION.name(),
          CommitMetaProducer.CLEAN_DANGLING_DELETE.name());

  public Table table;
  private final TableIdentifier tableIdentifier;
  private final TableMaintainerContext context;

  public IcebergTableMaintainer(
      Table table, TableIdentifier tableIdentifier, TableMaintainerContext context) {
    this.table = table;
    this.tableIdentifier = tableIdentifier;
    this.context = context;
  }

  @Override
  public Map<String, String> cleanOrphanFiles() {
    TableConfiguration tableConfiguration = context.getTableConfiguration();
    MaintainerMetrics metrics = context.getMetrics();

    if (!tableConfiguration.isCleanOrphanEnabled()) {
      return Maps.newHashMap();
    }

    if (!hasResolvableActivePinsForOrphanClean()) {
      return deferredOrphanCleanSummary(0, 0);
    }

    long keepTime = tableConfiguration.getOrphanExistingMinutes() * 60 * 1000;

    int dataDeleted = cleanContentFiles(System.currentTimeMillis() - keepTime, metrics);

    // refresh
    table.refresh();

    if (!hasResolvableActivePinsForOrphanClean()) {
      return deferredOrphanCleanSummary(dataDeleted, 0);
    }

    // clear metadata files
    int metadataDeleted = cleanMetadata(System.currentTimeMillis() - keepTime, metrics);

    Map<String, String> summary = Maps.newLinkedHashMap();
    summary.put("orphan-data-files-cleaned", String.valueOf(dataDeleted));
    summary.put("orphan-metadata-files-cleaned", String.valueOf(metadataDeleted));
    return summary;
  }

  private static Map<String, String> deferredOrphanCleanSummary(
      int dataDeleted, int metadataDeleted) {
    Map<String, String> summary = Maps.newLinkedHashMap();
    summary.put("orphan-data-files-cleaned", String.valueOf(dataDeleted));
    summary.put("orphan-metadata-files-cleaned", String.valueOf(metadataDeleted));
    summary.put(OUTCOME_KEY, OUTCOME_SKIPPED_DEFERRED);
    return summary;
  }

  @Override
  public Map<String, String> cleanDanglingDeleteFiles() {
    TableConfiguration tableConfiguration = context.getTableConfiguration();
    if (!tableConfiguration.isDeleteDanglingDeleteFilesEnabled()) {
      return Maps.newHashMap();
    }

    Snapshot currentSnapshot = table.currentSnapshot();
    if (currentSnapshot == null) {
      return ImmutableMap.of(
          "dangling-delete-files-cleaned", "0", "dangling-delete-files-size-bytes", "0");
    }
    Optional<String> totalDeleteFiles =
        Optional.ofNullable(currentSnapshot.summary().get(SnapshotSummary.TOTAL_DELETE_FILES_PROP));
    if (totalDeleteFiles.isPresent() && Long.parseLong(totalDeleteFiles.get()) > 0) {
      // clear dangling delete files
      return doCleanDanglingDeleteFiles();
    } else {
      LOG.debug(
          "There are no delete files here, so there is no need to clean dangling delete file for table {}",
          table.name());
      return ImmutableMap.of(
          "dangling-delete-files-cleaned", "0", "dangling-delete-files-size-bytes", "0");
    }
  }

  @Override
  public Map<String, String> expireSnapshots() {
    return expireSnapshots(Collections.emptyList());
  }

  /**
   * Expires outdated snapshots while honoring active {@link VersionPin} retention floors so pinned
   * snapshots (and non-monotonic 64-bit UUIDs) are never deleted ({@code TLA-15}).
   */
  public Map<String, String> expireSnapshots(@Nullable Collection<VersionPin> activePins) {
    if (!expireSnapshotEnabled()) {
      return Maps.newHashMap();
    }
    Collection<VersionPin> effectivePins = resolveActivePins(activePins);
    long unpinnedOlderThan = mustOlderThan(System.currentTimeMillis());
    ExpirationResult result =
        expireSnapshotsWithOutcome(
            unpinnedOlderThan,
            context.getTableConfiguration().getSnapshotMinCount(),
            expireSnapshotNeedToExcludeFiles(),
            effectivePins);

    Map<String, String> summary = Maps.newLinkedHashMap();
    summary.put("snapshot-files-cleaned", String.valueOf(result.cleanedFiles));
    if (result.deferredByPins) {
      summary.put(OUTCOME_KEY, OUTCOME_SKIPPED_DEFERRED);
    }
    return summary;
  }

  public boolean expireSnapshotEnabled() {
    TableConfiguration tableConfiguration = context.getTableConfiguration();
    return tableConfiguration.isExpireSnapshotEnabled();
  }

  @VisibleForTesting
  public void expireSnapshots(long mustOlderThan, int minCount) {
    Collection<VersionPin> effectivePins = resolveActivePins(null);
    if (!effectivePins.isEmpty()) {
      expireSnapshots(mustOlderThan, minCount, expireSnapshotNeedToExcludeFiles(), effectivePins);
      return;
    }
    expireSnapshots(mustOlderThan, minCount, expireSnapshotNeedToExcludeFiles());
  }

  /**
   * Expires snapshots older than {@code mustOlderThan}, clamping against active {@link VersionPin}
   * boundaries before calling {@code expireSnapshots}.
   */
  @VisibleForTesting
  public void expireSnapshots(
      long mustOlderThan, int minCount, @Nullable Collection<VersionPin> activePins) {
    Collection<VersionPin> effectivePins = resolveActivePins(activePins);
    expireSnapshots(mustOlderThan, minCount, expireSnapshotNeedToExcludeFiles(), effectivePins);
  }

  /** Protected pin-aware expiration entry point honoring {@link #protectedVersionDomains()}. */
  protected int expireSnapshots(
      long olderThan,
      int minCount,
      Set<String> exclude,
      @Nullable Collection<VersionPin> activePins) {
    return expireSnapshotsWithOutcome(olderThan, minCount, exclude, activePins).cleanedFiles;
  }

  /**
   * Expires snapshots and tracks whether active {@link VersionPin}s conservatively deferred
   * cleanup.
   */
  protected ExpirationResult expireSnapshotsWithOutcome(
      long unpinnedOlderThan,
      int minCount,
      Set<String> exclude,
      @Nullable Collection<VersionPin> activePins) {
    Set<String> domains = protectedVersionDomains();
    long protectedOlderThan =
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            table, unpinnedOlderThan, activePins, domains);
    boolean hasMatchingPins = hasMatchingPins(activePins, domains);
    if (!VersionPinRetentionGuard.canSafelyExpireSnapshots(
        table, protectedOlderThan, activePins, domains)) {
      LOG.info(
          "Defer snapshot expiration for table {} because active VersionPins cannot be proven safe against branch/ref retention policies",
          table.name());
      return new ExpirationResult(0, true);
    }
    int snapshotsBefore = countSnapshots(table);
    int cleanedFiles = expireSnapshots(protectedOlderThan, minCount, exclude);
    int snapshotsAfter = countSnapshots(table);
    boolean deferredByPins =
        hasMatchingPins
            && protectedOlderThan < unpinnedOlderThan
            && cleanedFiles == 0
            && snapshotsAfter >= snapshotsBefore;
    if (deferredByPins) {
      LOG.info(
          "Defer snapshot expiration completion for table {} because active VersionPins clamped expireOlderThan from {} to {} with 0 snapshots expired",
          table.name(),
          unpinnedOlderThan,
          protectedOlderThan);
    }
    return new ExpirationResult(cleanedFiles, deferredByPins);
  }

  protected int expireSnapshots(long olderThan, int minCount, Set<String> exclude) {
    LOG.debug(
        "Starting snapshots expiration for table {}, expiring snapshots older than {} and retain last {} snapshots, excluding {}",
        table.name(),
        olderThan,
        minCount,
        exclude);
    RollingFileCleaner expiredFileCleaner = new RollingFileCleaner(fileIO(), exclude);
    ExpireSnapshots expireSnapshots =
        table
            .expireSnapshots()
            .retainLast(Math.max(minCount, 1))
            .expireOlderThan(olderThan)
            .deleteWith(expiredFileCleaner::addFile)
            .cleanExpiredFiles(
                true) /* enable clean only for collecting the expired files, will delete them later */;
    // iceberg auto-selects IncrementalFileCleanup for single-ref tables. That strategy walks the
    // current snapshot's ancestor chain and can terminate silently at a missing parent, then revert
    // the ADDED entries of superseded-but-still-referenced manifests below the break - physically
    // deleting data files the current snapshot still references (observed as partition data-file
    // loss in production). The walk only truncates when a snapshot sits outside the current main
    // ancestry, so force the safe ReachableFileCleanup then.
    if (hasSnapshotsOutsideMainAncestry()) {
      ReachableFileCleanupBridge.forceReachable(expireSnapshots);
    }
    expireSnapshots.commit();

    int collectedFiles = expiredFileCleaner.fileCount();
    expiredFileCleaner.clear();
    int cleanedFiles = expiredFileCleaner.cleanedFileCount();
    if (collectedFiles > 0) {
      LOG.info(
          "Expired {}/{} files for table {} order than {}",
          collectedFiles,
          cleanedFiles,
          table.name(),
          DateTimeUtil.formatTimestampMillis(olderThan));
    } else {
      LOG.debug(
          "No expired files found for table {} order than {}",
          table.name(),
          DateTimeUtil.formatTimestampMillis(olderThan));
    }
    return cleanedFiles;
  }

  /**
   * Whether the table holds any snapshot that is not reachable from the current snapshot's ancestor
   * chain. Such a snapshot makes {@code IncrementalFileCleanup}'s ancestor walk truncate, which can
   * lead it to delete data files still referenced by the current snapshot. The walk used here is
   * the same {@link SnapshotUtil#ancestorIds} used by the cleanup, so it detects exactly the states
   * the incremental strategy would mishandle.
   */
  private boolean hasSnapshotsOutsideMainAncestry() {
    Snapshot currentSnapshot = table.currentSnapshot();
    if (currentSnapshot == null) {
      return false;
    }
    Set<Long> mainAncestors =
        Sets.newHashSet(SnapshotUtil.ancestorIds(currentSnapshot, table::snapshot));
    for (Snapshot snapshot : table.snapshots()) {
      if (!mainAncestors.contains(snapshot.snapshotId())) {
        return true;
      }
    }
    return false;
  }

  @Override
  public Map<String, String> expireData() {
    DataExpirationConfig expirationConfig = context.getTableConfiguration().getExpiringDataConfig();
    Types.NestedField field = table.schema().findField(expirationConfig.getExpirationField());
    if (!isValidDataExpirationField(expirationConfig, field, table.name())) {
      return Maps.newHashMap();
    }

    return expireDataFrom(expirationConfig, expireBaseOnRule(expirationConfig, field));
  }

  public Instant expireBaseOnRule(DataExpirationConfig expirationConfig, Types.NestedField field) {
    switch (expirationConfig.getBaseOnRule()) {
      case CURRENT_TIME:
        return Instant.now();
      case LAST_COMMIT_TIME:
        long lastCommitTimestamp = fetchLatestNonOptimizedSnapshotTime(getTable());
        // if the table does not exist any non-optimized snapshots, should skip the expiration
        if (lastCommitTimestamp != Long.MAX_VALUE) {
          // snapshot timestamp should be UTC
          return Instant.ofEpochMilli(lastCommitTimestamp);
        } else {
          return Instant.MIN;
        }
      default:
        throw new IllegalArgumentException(
            "Cannot expire data base on " + expirationConfig.getBaseOnRule().name());
    }
  }

  /**
   * Purge data older than the specified UTC timestamp
   *
   * @param expirationConfig expiration configs
   * @param instant timestamp/timestampz/long field type uses UTC, others will use the local time
   *     zone
   */
  @VisibleForTesting
  public Map<String, String> expireDataFrom(
      DataExpirationConfig expirationConfig, Instant instant) {
    if (instant.equals(Instant.MIN)) {
      return Maps.newHashMap();
    }

    long expireTimestamp = instant.minusMillis(expirationConfig.getRetentionTime()).toEpochMilli();
    LOG.info(
        "Expiring data older than {} in table {} ",
        Instant.ofEpochMilli(expireTimestamp)
            .atZone(
                getDefaultZoneId(table.schema().findField(expirationConfig.getExpirationField())))
            .toLocalDateTime(),
        table.name());

    Expression dataFilter = getDataExpression(table.schema(), expirationConfig, expireTimestamp);

    ExpireFiles expiredFiles = expiredFileScan(expirationConfig, dataFilter, expireTimestamp);
    expireFiles(expiredFiles, expireTimestamp);

    int dataCount = expiredFiles.dataFiles.size();
    int deleteCount = expiredFiles.deleteFiles.size();
    long dataSize = expiredFiles.dataFiles.stream().mapToLong(ContentFile::fileSizeInBytes).sum();
    long deleteSize =
        expiredFiles.deleteFiles.stream().mapToLong(ContentFile::fileSizeInBytes).sum();
    Map<String, String> summary = Maps.newLinkedHashMap();
    summary.put("expired-data-files-cleaned", String.valueOf(dataCount));
    summary.put("expired-data-files-size-bytes", String.valueOf(dataSize));
    summary.put("expired-delete-files-cleaned", String.valueOf(deleteCount));
    summary.put("expired-delete-files-size-bytes", String.valueOf(deleteSize));
    return summary;
  }

  @Override
  public void autoCreateTags() {
    TagConfiguration tagConfiguration = context.getTableConfiguration().getTagConfiguration();
    new AutoCreateIcebergTagAction(table, tagConfiguration, LocalDateTime.now()).execute();
  }

  public int cleanContentFiles(long lastTime, MaintainerMetrics metrics) {
    if (!hasResolvableActivePinsForOrphanClean()) {
      return 0;
    }
    // For clean data files, should getRuntime valid files in the base store and the change store,
    // so acquire in advance
    // to prevent repeated acquisition
    Set<String> validFiles = orphanFileCleanNeedToExcludeFiles();
    LOG.info(
        "Starting cleaning orphan content files for table {} before {}",
        table.name(),
        Instant.ofEpochMilli(lastTime));
    return clearInternalTableContentsFiles(lastTime, validFiles, metrics);
  }

  public int cleanMetadata(long lastTime, MaintainerMetrics metrics) {
    if (!hasResolvableActivePinsForOrphanClean()) {
      return 0;
    }
    LOG.info(
        "Starting cleaning metadata files for table {} before {}",
        table.name(),
        Instant.ofEpochMilli(lastTime));
    return clearInternalTableMetadata(lastTime, metrics);
  }

  public Map<String, String> doCleanDanglingDeleteFiles() {
    LOG.info("Starting cleaning dangling delete files for table {}", table.name());
    Set<DeleteFile> danglingDeleteFiles = IcebergTableUtil.getDanglingDeleteFiles(table);
    int danglingDeleteFilesCnt = clearInternalTableDanglingDeleteFiles(danglingDeleteFiles);
    runWithCondition(
        danglingDeleteFilesCnt > 0,
        () ->
            LOG.info(
                "Deleted {} dangling delete files for table {}",
                danglingDeleteFilesCnt,
                table.name()));

    Map<String, String> summary = Maps.newLinkedHashMap();
    long totalSize = danglingDeleteFiles.stream().mapToLong(ContentFile::fileSizeInBytes).sum();
    summary.put("dangling-delete-files-cleaned", String.valueOf(danglingDeleteFilesCnt));
    summary.put("dangling-delete-files-size-bytes", String.valueOf(totalSize));
    return summary;
  }

  public long mustOlderThan(long now) {
    long mustOlderThan =
        min(
            // The snapshots keep time
            now - snapshotsKeepTime(),
            // The snapshot optimizing plan based should not be expired for committing
            fetchOptimizingPlanSnapshotTime(table),
            // The latest non-optimized snapshot should not be expired for data expiring
            fetchLatestNonOptimizedSnapshotTime(table));

    long latestFlinkCommitTime = fetchLatestFlinkCommittedSnapshotTime(table);
    long flinkCkRetainMillis = context.getTableConfiguration().getFlinkCheckpointRetention();
    if ((now - latestFlinkCommitTime) > flinkCkRetainMillis) {
      // exceed configured flink checkpoint retain time, no need to consider flink committed
      // snapshot
      return mustOlderThan;
    } else {
      // keep at least flink committed snapshot for flink job recovering
      return min(mustOlderThan, latestFlinkCommitTime);
    }
  }

  /**
   * Computes {@link #mustOlderThan(long)} clamped strictly below all active {@link VersionPin}
   * protection floors for {@link #protectedVersionDomains()}.
   */
  public long mustOlderThan(long now, @Nullable Collection<VersionPin> activePins) {
    Collection<VersionPin> effectivePins = resolveActivePins(activePins);
    return VersionPinRetentionGuard.effectiveExpireOlderThan(
        table, mustOlderThan(now), effectivePins, protectedVersionDomains());
  }

  /** Returns the primary {@link VersionPin} domain key corresponding to this maintainer. */
  protected String versionDomain() {
    return TableVersionStamp.DEFAULT_DOMAIN;
  }

  /** Returns all {@link VersionPin} domain keys respected by this maintainer. */
  protected Set<String> protectedVersionDomains() {
    return Collections.singleton(versionDomain());
  }

  public long snapshotsKeepTime() {
    return context.getTableConfiguration().getSnapshotTTLMinutes() * 60 * 1000;
  }

  protected Set<String> expireSnapshotNeedToExcludeFiles() {
    return Collections.emptySet();
  }

  public Set<String> orphanFileCleanNeedToExcludeFiles() {
    return Sets.union(
        IcebergTableUtil.getAllContentFilePath(table),
        IcebergTableUtil.getAllStatisticsFilePath(table));
  }

  protected AuthenticatedFileIO fileIO() {
    return (AuthenticatedFileIO) table.io();
  }

  private int clearInternalTableContentsFiles(
      long lastTime, Set<String> exclude, MaintainerMetrics metrics) {
    String dataLocation = table.location() + File.separator + DATA_FOLDER_NAME;
    Set<String> normalizedExcludes = normalizeExcludePaths(exclude);
    int expected = 0, deleted = 0;

    AuthenticatedFileIO io = fileIO();
    // listPrefix will not return the directory and the orphan file clean should clean the empty
    // dir.
    if (io.supportFileSystemOperations()) {
      SupportsFileSystemOperations fio = io.asFileSystemIO();
      Set<PathInfo> directories = new HashSet<>();
      Set<String> filesToDelete =
          deleteInvalidFilesInFs(fio, dataLocation, lastTime, normalizedExcludes, directories);
      expected = filesToDelete.size();
      deleted = TableFileUtil.deleteFiles(io, filesToDelete);
      /* delete empty directories */
      deleteEmptyDirectories(fio, directories, lastTime, normalizedExcludes);
    } else if (io.supportPrefixOperations()) {
      SupportsPrefixOperations pio = io.asPrefixFileIO();
      Set<String> filesToDelete =
          deleteInvalidFilesByPrefix(pio, dataLocation, lastTime, normalizedExcludes);
      expected = filesToDelete.size();
      deleted = TableFileUtil.deleteFiles(io, filesToDelete);
    } else {
      LOG.warn(
          String.format(
              "Table %s doesn't support a fileIo with listDirectory or listPrefix, so skip clear files.",
              table.name()));
    }

    final int finalExpected = expected;
    final int finalDeleted = deleted;
    runWithCondition(
        expected > 0,
        () -> {
          LOG.info(
              "Deleted {}/{} orphan content files for table {}",
              finalDeleted,
              finalExpected,
              table.name());
          metrics.recordOrphanDataFilesCleaned(finalExpected, finalDeleted);
        });
    if (finalExpected > 0 && finalDeleted < finalExpected) {
      throw new IllegalStateException(
          String.format(
              "Failed to delete all orphan content files for table %s: deleted %d of %d expected files",
              table.name(), finalDeleted, finalExpected));
    }
    return finalDeleted;
  }

  private int clearInternalTableMetadata(long lastTime, MaintainerMetrics metrics) {
    Set<String> validFiles = getValidMetadataFiles(table);
    LOG.info("Found {} valid metadata files for table {}", validFiles.size(), table.name());
    Pattern excludeFileNameRegex = getExcludeFileNameRegex(table);
    LOG.info(
        "Exclude metadata files with name pattern {} for table {}",
        excludeFileNameRegex,
        table.name());
    String metadataLocation = table.location() + File.separator + METADATA_FOLDER_NAME;
    LOG.info("start orphan files clean in {}", metadataLocation);

    AuthenticatedFileIO io = fileIO();
    int expected = 0;
    int deleted = 0;
    if (io.supportPrefixOperations()) {
      SupportsPrefixOperations pio = io.asPrefixFileIO();
      Set<String> filesToDelete =
          deleteInvalidMetadataFile(
              pio, metadataLocation, lastTime, validFiles, excludeFileNameRegex);
      expected = filesToDelete.size();
      deleted = TableFileUtil.deleteFiles(io, filesToDelete);

      final int finalExpected = expected;
      final int finalDeleted = deleted;
      runWithCondition(
          finalExpected > 0,
          () -> {
            LOG.info(
                "Deleted {}/{} metadata files for table {}",
                finalDeleted,
                finalExpected,
                table.name());
            metrics.recordOrphanMetadataFilesCleaned(finalExpected, finalDeleted);
          });
    } else {
      LOG.warn(
          String.format(
              "Table %s doesn't support a fileIo with listDirectory or listPrefix, so skip clear files.",
              table.name()));
    }
    if (expected > 0 && deleted < expected) {
      throw new IllegalStateException(
          String.format(
              "Failed to delete all orphan metadata files for table %s: deleted %d of %d expected files",
              table.name(), deleted, expected));
    }
    return deleted;
  }

  private int clearInternalTableDanglingDeleteFiles(Set<DeleteFile> danglingDeleteFiles) {
    if (danglingDeleteFiles.isEmpty()) {
      return 0;
    }
    RewriteFiles rewriteFiles = table.newRewrite();
    rewriteFiles.rewriteFiles(
        Collections.emptySet(),
        danglingDeleteFiles,
        Collections.emptySet(),
        Collections.emptySet());
    rewriteFiles.set(
        org.apache.amoro.op.SnapshotSummary.SNAPSHOT_PRODUCER,
        CommitMetaProducer.CLEAN_DANGLING_DELETE.name());
    rewriteFiles.commit();
    return danglingDeleteFiles.size();
  }

  /**
   * When committing a snapshot, Flink will write a checkpoint id into the snapshot summary, which
   * will be used when Flink job recovers from the checkpoint.
   *
   * @param table table
   * @return commit time of snapshot with the latest flink checkpointId in summary, return
   *     Long.MAX_VALUE if not exist
   */
  public static long fetchLatestFlinkCommittedSnapshotTime(Table table) {
    Snapshot snapshot = findLatestSnapshotContainsKey(table, FLINK_MAX_COMMITTED_CHECKPOINT_ID);
    return snapshot == null ? Long.MAX_VALUE : snapshot.timestampMillis();
  }

  /**
   * When the current optimizing process not committed or active {@link VersionPin}s protect planned
   * snapshots, return the earliest snapshot timestamp that must be retained for committing.
   *
   * @param table table
   * @return timestamp of earliest protected snapshot, or {@link Long#MAX_VALUE} if none exist
   */
  public long fetchOptimizingPlanSnapshotTime(Table table) {
    long earliest = Long.MAX_VALUE;
    OptimizingInfo optimizingInfo = context.getOptimizingInfo();
    if (optimizingInfo.isProcessing()) {
      long fromSnapshotId = optimizingInfo.getTargetSnapshotId();
      if (fromSnapshotId != Long.MAX_VALUE && fromSnapshotId >= 0L) {
        Snapshot target = findSnapshot(table, fromSnapshotId);
        if (target != null) {
          earliest = Math.min(earliest, target.timestampMillis());
        }
      }
    }
    Set<String> domains = protectedVersionDomains();
    List<VersionPin> allContextPins = context.getActiveVersionPins();
    if (allContextPins != null) {
      for (VersionPin pin : allContextPins) {
        if (pin != null
            && domains.contains(pin.getVersionDomain())
            && pin.getPinnedVersionId() >= 0L) {
          Snapshot pinned =
              requirePinnedSnapshot(table, pin.getPinnedVersionId(), pin.getVersionDomain());
          earliest = Math.min(earliest, pinned.timestampMillis());
        }
      }
    }
    for (String domain : domains) {
      List<VersionPin> domainPins = context.getActiveVersionPins(domain);
      if (domainPins != null) {
        for (VersionPin pin : domainPins) {
          if (pin != null && pin.getPinnedVersionId() >= 0L) {
            Snapshot pinned = requirePinnedSnapshot(table, pin.getPinnedVersionId(), domain);
            earliest = Math.min(earliest, pinned.timestampMillis());
          }
        }
      }
      Set<Long> pinnedIds = context.getPinnedVersionIds(domain);
      if (pinnedIds == null || pinnedIds.isEmpty()) {
        continue;
      }
      for (Long pinnedId : pinnedIds) {
        if (pinnedId == null || pinnedId < 0L) {
          continue;
        }
        Snapshot pinned = requirePinnedSnapshot(table, pinnedId, domain);
        earliest = Math.min(earliest, pinned.timestampMillis());
      }
    }
    return earliest;
  }

  @Nullable
  protected static Snapshot findSnapshot(Table table, long snapshotId) {
    Snapshot direct = table.snapshot(snapshotId);
    if (direct != null) {
      return direct;
    }
    Iterable<Snapshot> snapshots = table.snapshots();
    if (snapshots != null) {
      for (Snapshot snapshot : snapshots) {
        if (snapshot != null && snapshot.snapshotId() == snapshotId) {
          return snapshot;
        }
      }
    }
    return null;
  }

  /**
   * Verifies every active {@link VersionPin} in {@link #protectedVersionDomains()} resolves to a
   * snapshot present in {@link #table} so its content and metadata files are guaranteed to be in
   * the orphan-clean exclusion set.
   */
  protected final boolean hasResolvableActivePinsForOrphanClean() {
    Set<String> domains = protectedVersionDomains();
    List<VersionPin> allContextPins = context.getActiveVersionPins();
    if (allContextPins != null) {
      for (VersionPin pin : allContextPins) {
        if (pin != null && domains.contains(pin.getVersionDomain())) {
          if (pin.getPinnedVersionId() < 0L
              || findSnapshot(table, pin.getPinnedVersionId()) == null) {
            LOG.info(
                "Defer orphan file clean for table {} because active VersionPin {} in domain {} cannot be resolved in current snapshots",
                table.name(),
                pin.getPinnedVersionId(),
                pin.getVersionDomain());
            return false;
          }
        }
      }
    }
    for (String domain : domains) {
      List<VersionPin> domainPins = context.getActiveVersionPins(domain);
      if (domainPins != null) {
        for (VersionPin pin : domainPins) {
          if (pin != null
              && (pin.getPinnedVersionId() < 0L
                  || findSnapshot(table, pin.getPinnedVersionId()) == null)) {
            LOG.info(
                "Defer orphan file clean for table {} because active VersionPin {} in domain {} cannot be resolved in current snapshots",
                table.name(),
                pin.getPinnedVersionId(),
                domain);
            return false;
          }
        }
      }
      Set<Long> pinnedIds = context.getPinnedVersionIds(domain);
      if (pinnedIds != null) {
        for (Long pinnedId : pinnedIds) {
          if (pinnedId != null && pinnedId >= 0L && findSnapshot(table, pinnedId) == null) {
            LOG.info(
                "Defer orphan file clean for table {} because pinned snapshot {} in domain {} cannot be resolved in current snapshots",
                table.name(),
                pinnedId,
                domain);
            return false;
          }
        }
      }
    }
    return true;
  }

  protected final Collection<VersionPin> resolveActivePins(
      @Nullable Collection<VersionPin> explicitPins) {
    Set<VersionPin> resolved = new LinkedHashSet<>();
    if (explicitPins != null && !explicitPins.isEmpty()) {
      for (VersionPin pin : explicitPins) {
        if (pin != null) {
          resolved.add(pin);
        }
      }
    }
    Set<String> domains = protectedVersionDomains();
    List<VersionPin> allContextPins = context.getActiveVersionPins();
    if (allContextPins != null) {
      for (VersionPin pin : allContextPins) {
        if (pin != null && domains.contains(pin.getVersionDomain())) {
          requirePinnedSnapshot(table, pin.getPinnedVersionId(), pin.getVersionDomain());
          resolved.add(pin);
        }
      }
    }
    for (String domain : domains) {
      List<VersionPin> domainPins = context.getActiveVersionPins(domain);
      if (domainPins != null) {
        for (VersionPin pin : domainPins) {
          if (pin != null) {
            requirePinnedSnapshot(table, pin.getPinnedVersionId(), domain);
            String targetDomain =
                domains.contains(pin.getVersionDomain()) ? pin.getVersionDomain() : domain;
            VersionPin normalized =
                targetDomain.equals(pin.getVersionDomain())
                    ? pin
                    : VersionPin.of(
                        pin.getProcessId(),
                        pin.getActionClass(),
                        targetDomain,
                        pin.getPinnedVersionId(),
                        pin.getRetentionOrderMillis(),
                        pin.getPinnedAt());
            resolved.add(normalized);
          }
        }
      }
      Set<Long> pinnedIds = context.getPinnedVersionIds(domain);
      if (pinnedIds == null || pinnedIds.isEmpty()) {
        continue;
      }
      for (Long id : pinnedIds) {
        if (id == null || id < 0L) {
          continue;
        }
        Snapshot pinned = requirePinnedSnapshot(table, id, domain);
        if (VersionPinRetentionGuard.isSnapshotPinned(id, resolved, domain)) {
          continue;
        }
        resolved.add(
            VersionPin.of(
                1L,
                TableActionClass.REWRITE_DATA,
                domain,
                id,
                Math.max(0L, pinned.timestampMillis()),
                0L));
      }
    }
    return new ArrayList<>(resolved);
  }

  private static Snapshot requirePinnedSnapshot(Table table, long snapshotId, String domain) {
    Snapshot pinned = findSnapshot(table, snapshotId);
    if (pinned == null) {
      throw new IllegalStateException(
          "Cannot resolve pinned snapshot "
              + snapshotId
              + " in domain "
              + domain
              + " for "
              + table.name());
    }
    return pinned;
  }

  protected static boolean hasMatchingPins(
      @Nullable Collection<VersionPin> activePins, Collection<String> domains) {
    if (activePins == null || activePins.isEmpty() || domains == null || domains.isEmpty()) {
      return false;
    }
    for (VersionPin pin : activePins) {
      if (pin != null && domains.contains(pin.getVersionDomain())) {
        return true;
      }
    }
    return false;
  }

  protected static int countSnapshots(Table table) {
    int count = 0;
    Iterable<Snapshot> snapshots = table.snapshots();
    if (snapshots != null) {
      for (Snapshot snapshot : snapshots) {
        if (snapshot != null) {
          count++;
        }
      }
    }
    return count;
  }

  /** Internal outcome tracking cleaned file count and conservative pin deferral. */
  protected static final class ExpirationResult {
    final int cleanedFiles;
    final boolean deferredByPins;

    ExpirationResult(int cleanedFiles, boolean deferredByPins) {
      this.cleanedFiles = cleanedFiles;
      this.deferredByPins = deferredByPins;
    }
  }

  public static Snapshot findLatestSnapshotContainsKey(Table table, String summaryKey) {
    Snapshot latestSnapshot = null;
    for (Snapshot snapshot : table.snapshots()) {
      if (snapshot.summary().containsKey(summaryKey)) {
        latestSnapshot = snapshot;
      }
    }
    return latestSnapshot;
  }

  /**
   * When expiring historic data and `data-expire.base-on-rule` is `LAST_COMMIT_TIME`, the latest
   * snapshot should not be produced by Amoro optimizing.
   *
   * @param table iceberg table
   * @return the latest non-optimized snapshot timestamp
   */
  public static long fetchLatestNonOptimizedSnapshotTime(Table table) {
    Optional<Snapshot> snapshot =
        IcebergTableUtil.findFirstMatchSnapshot(
            table, s -> s.summary().values().stream().noneMatch(AMORO_MAINTAIN_COMMITS::contains));
    return snapshot.map(Snapshot::timestampMillis).orElse(Long.MAX_VALUE);
  }

  static Set<String> normalizeExcludePaths(@Nullable Collection<String> rawPaths) {
    if (rawPaths == null || rawPaths.isEmpty()) {
      return Collections.emptySet();
    }
    Set<String> normalized = new LinkedHashSet<>(rawPaths.size());
    for (String rawPath : rawPaths) {
      String normalizedPath = normalizeExcludeOrCandidatePath(rawPath);
      if (!normalizedPath.isEmpty()) {
        normalized.add(normalizedPath);
      }
    }
    return normalized.isEmpty() ? Collections.emptySet() : normalized;
  }

  static String normalizeExcludeOrCandidatePath(@Nullable String rawPath) {
    if (rawPath == null) {
      return "";
    }
    String trimmed = rawPath.trim();
    if (trimmed.isEmpty()) {
      return "";
    }
    String pathComponent;
    try {
      pathComponent = TableFileUtil.getUriPath(trimmed);
    } catch (IllegalArgumentException e) {
      pathComponent = new org.apache.hadoop.fs.Path(trimmed).toUri().getPath();
    }
    if (pathComponent == null || pathComponent.isEmpty()) {
      pathComponent = trimmed;
    }
    while (pathComponent.length() > 1 && pathComponent.endsWith("/")) {
      pathComponent = pathComponent.substring(0, pathComponent.length() - 1);
    }
    return pathComponent;
  }

  static boolean isExcludedLocation(
      @Nullable String candidateLocation, Set<String> normalizedExcludes) {
    if (normalizedExcludes == null || normalizedExcludes.isEmpty()) {
      return false;
    }
    String normalizedCandidate = normalizeExcludeOrCandidatePath(candidateLocation);
    if (normalizedCandidate.isEmpty()) {
      return false;
    }
    if (normalizedExcludes.contains(normalizedCandidate)) {
      return true;
    }
    int slash = normalizedCandidate.lastIndexOf('/');
    while (slash >= 0) {
      String ancestor = slash == 0 ? "/" : normalizedCandidate.substring(0, slash);
      if (normalizedExcludes.contains(ancestor)) {
        return true;
      }
      if (slash == 0) {
        break;
      }
      slash = normalizedCandidate.lastIndexOf('/', slash - 1);
    }
    return false;
  }

  private Set<String> deleteInvalidFilesInFs(
      SupportsFileSystemOperations fio,
      String location,
      long lastTime,
      Set<String> normalizedExcludes,
      Set<PathInfo> directories) {
    if (!fio.exists(location)) {
      return Collections.emptySet();
    }

    Set<String> filesToDelete = new HashSet<>();
    for (PathInfo p : fio.listDirectory(location)) {
      if (p.isDirectory()) {
        directories.add(p);
        filesToDelete.addAll(
            deleteInvalidFilesInFs(fio, p.location(), lastTime, normalizedExcludes, directories));
      } else if (!isExcludedLocation(p.location(), normalizedExcludes)
          && p.createdAtMillis() < lastTime) {
        filesToDelete.add(p.location());
      }
    }
    return filesToDelete;
  }

  private void deleteEmptyDirectories(
      SupportsFileSystemOperations fio,
      Set<PathInfo> paths,
      long lastTime,
      Set<String> normalizedExcludes) {
    paths.forEach(
        p -> {
          if (fio.exists(p.location())
              && !p.location().endsWith(METADATA_FOLDER_NAME)
              && !p.location().endsWith(DATA_FOLDER_NAME)
              && p.createdAtMillis() < lastTime
              && fio.isEmptyDirectory(p.location())
              && !isExcludedLocation(p.location(), normalizedExcludes)) {
            TableFileUtil.deleteEmptyDirectory(fio, p.location(), normalizedExcludes);
          }
        });
  }

  private Set<String> deleteInvalidFilesByPrefix(
      SupportsPrefixOperations pio, String prefix, long lastTime, Set<String> normalizedExcludes) {
    Set<String> filesToDelete = new HashSet<>();
    for (FileInfo fileInfo : pio.listPrefix(prefix)) {
      if (!isExcludedLocation(fileInfo.location(), normalizedExcludes)
          && fileInfo.createdAtMillis() < lastTime) {
        filesToDelete.add(fileInfo.location());
      }
    }

    return filesToDelete;
  }

  private static Set<String> getValidMetadataFiles(Table internalTable) {
    String tableName = internalTable.name();
    Set<String> validFiles = new HashSet<>();
    Iterable<Snapshot> snapshots = internalTable.snapshots();
    int size = Iterables.size(snapshots);
    LOG.info("Found {} snapshots to scan for table {}", size, tableName);
    for (Snapshot snapshot : snapshots) {
      String manifestListLocation = snapshot.manifestListLocation();
      validFiles.add(TableFileUtil.getUriPath(manifestListLocation));
    }
    // valid data files
    Set<String> allManifestFiles = IcebergTableUtil.getAllManifestFiles(internalTable);
    allManifestFiles.forEach(f -> validFiles.add(TableFileUtil.getUriPath(f)));

    Stream.of(
            ReachableFileUtil.metadataFileLocations(internalTable, false).stream(),
            ReachableFileUtil.statisticsFilesLocations(internalTable).stream(),
            Stream.of(ReachableFileUtil.versionHintLocation(internalTable)))
        .reduce(Stream::concat)
        .orElse(Stream.empty())
        .map(TableFileUtil::getUriPath)
        .forEach(validFiles::add);

    return validFiles;
  }

  private static Pattern getExcludeFileNameRegex(Table table) {
    String latestFlinkJobId = null;
    for (Snapshot snapshot : table.snapshots()) {
      String flinkJobId = snapshot.summary().get(FLINK_JOB_ID);
      if (!Strings.isNullOrEmpty(flinkJobId)) {
        latestFlinkJobId = flinkJobId;
      }
    }
    if (latestFlinkJobId != null) {
      // file name starting with flink.job-id should not be deleted
      return Pattern.compile(latestFlinkJobId + ".*");
    }
    return null;
  }

  private Set<String> deleteInvalidMetadataFile(
      SupportsPrefixOperations pio,
      String location,
      long lastTime,
      Set<String> exclude,
      Pattern excludeRegex) {
    Set<String> filesToDelete = new HashSet<>();
    for (FileInfo fileInfo : pio.listPrefix(location)) {
      String uriPath = TableFileUtil.getUriPath(fileInfo.location());
      if (!exclude.contains(uriPath)
          && fileInfo.createdAtMillis() < lastTime
          && (excludeRegex == null
              || !excludeRegex.matcher(TableFileUtil.getFileName(fileInfo.location())).matches())) {
        filesToDelete.add(fileInfo.location());
      }
    }

    return filesToDelete;
  }

  public CloseableIterable<FileEntry> fileScan(
      Table table,
      Expression dataFilter,
      DataExpirationConfig expirationConfig,
      long expireTimestamp) {
    TableScan tableScan = table.newScan().filter(dataFilter).includeColumnStats();

    Snapshot snapshot = IcebergTableUtil.getSnapshot(table, false);
    if (snapshot == null) {
      return CloseableIterable.empty();
    }
    long snapshotId = snapshot.snapshotId();
    CloseableIterable<FileScanTask> tasks =
        snapshotId == Constants.INVALID_SNAPSHOT_ID
            ? tableScan.planFiles()
            : tableScan.useSnapshot(snapshotId).planFiles();
    AtomicBoolean tasksClosed = new AtomicBoolean(false);
    Closeable closeTasksOnce =
        () -> {
          if (tasksClosed.compareAndSet(false, true)) {
            tasks.close();
          }
        };

    try {
      long deleteFileCnt =
          Long.parseLong(
              snapshot.summary().getOrDefault(SnapshotSummary.TOTAL_DELETE_FILES_PROP, "0"));
      Set<DeleteFile> deleteFiles = Collections.emptySet();
      if (deleteFileCnt > 0) {
        deleteFiles = new HashSet<>();
        try (CloseableIterator<FileScanTask> taskIterator = tasks.iterator()) {
          while (taskIterator.hasNext()) {
            FileScanTask task = taskIterator.next();
            if (task != null && !task.deletes().isEmpty()) {
              deleteFiles.addAll(task.deletes());
            }
          }
        } catch (IOException e) {
          throw new RuntimeException(
              "Failed to close delete scan iterator for table " + table.name(), e);
        }
      }

      CloseableIterable<FileScanTask> singleCloseTasks =
          CloseableIterable.combine(tasks, closeTasksOnce);
      CloseableIterable<ContentFile<?>> dataFiles =
          CloseableIterable.transform(singleCloseTasks, task -> (ContentFile<?>) task.file());
      CloseableIterable<ContentFile<?>> deleteFileIterable =
          CloseableIterable.transform(
              CloseableIterable.withNoopClose(deleteFiles), file -> (ContentFile<?>) file);
      Types.NestedField field = table.schema().findField(expirationConfig.getExpirationField());
      Comparable<?> expireValue = getExpireValue(expirationConfig, field, expireTimestamp);
      DateTimeFormatter formatter =
          DateTimeFormatter.ofPattern(expirationConfig.getDateTimePattern(), Locale.getDefault());
      String numberDateFormat = expirationConfig.getNumberDateFormat();

      CloseableIterable<ContentFile<?>> concatFiles =
          CloseableIterable.concat(Arrays.asList(dataFiles, deleteFileIterable));
      CloseableIterable<ContentFile<?>> combinedFiles =
          CloseableIterable.combine(
              concatFiles,
              () -> {
                IOException closeFailure = null;
                try {
                  concatFiles.close();
                } catch (IOException e) {
                  closeFailure = e;
                }
                try {
                  closeTasksOnce.close();
                } catch (IOException e) {
                  if (closeFailure == null) {
                    closeFailure = e;
                  } else if (e != closeFailure) {
                    closeFailure.addSuppressed(e);
                  }
                }
                if (closeFailure != null) {
                  throw closeFailure;
                }
              });

      return CloseableIterable.transform(
          combinedFiles,
          (ContentFile<?> contentFile) -> {
            Literal<Long> literal =
                getExpireTimestampLiteral(
                    contentFile, field, formatter, numberDateFormat, expireValue);
            // copyWithoutStats() returns ContentFile<?> but with a captured wildcard type
            // that needs explicit casting for type inference
            @SuppressWarnings("rawtypes")
            ContentFile<?> fileWithoutStats =
                (ContentFile<?>) ((ContentFile) contentFile.copyWithoutStats());
            return new FileEntry(fileWithoutStats, literal);
          });
    } catch (Throwable failure) {
      try {
        closeTasksOnce.close();
      } catch (IOException closeError) {
        failure.addSuppressed(closeError);
      }
      throw failure;
    }
  }

  public ExpireFiles expiredFileScan(
      DataExpirationConfig expirationConfig, Expression dataFilter, long expireTimestamp) {
    Map<StructLike, DataFileFreshness> partitionFreshness = Maps.newConcurrentMap();
    ExpireFiles expiredFiles = new ExpireFiles();
    try (CloseableIterable<FileEntry> entries =
        fileScan(table, dataFilter, expirationConfig, expireTimestamp)) {
      Queue<FileEntry> fileEntries = new LinkedTransferQueue<>();
      entries.forEach(
          e -> {
            if (mayExpired(e, partitionFreshness, expireTimestamp)) {
              fileEntries.add(e);
            }
          });
      fileEntries
          .parallelStream()
          .filter(e -> willNotRetain(e, expirationConfig, partitionFreshness))
          .forEach(expiredFiles::addFile);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return expiredFiles;
  }

  private static int calExpireDaysForDate(long expireTimestamp, Types.NestedField field) {
    // Round up to next day to ensure inclusive behavior for date boundaries
    // This allows the existing < comparison to work correctly for Date types
    LocalDate expireDate =
        Instant.ofEpochMilli(expireTimestamp)
            .atZone(getDefaultZoneId(field)) //
            .toLocalDate();

    int expireDays = (int) expireDate.plusDays(1).toEpochDay();

    return expireDays;
  }

  /**
   * Convert expiration timestamp to the appropriate value based on field type.
   *
   * <p>This method handles different field types for data expiration:
   *
   * <ul>
   *   <li>TIMESTAMP: converts milliseconds to microseconds
   *   <li>LONG: handles both millisecond and second formats
   *   <li>STRING: formats timestamp as date string using configured pattern
   *   <li>DATE: converts timestamp to days since epoch
   * </ul>
   *
   * @param expirationConfig expiration configuration containing format patterns
   * @param field the field being used for expiration
   * @param expireTimestamp timestamp in milliseconds for expiration boundary
   * @return comparable value appropriate for the field type
   */
  private Comparable<?> getExpireValue(
      DataExpirationConfig expirationConfig, Types.NestedField field, long expireTimestamp) {
    switch (field.type().typeId()) {
        // expireTimestamp is in milliseconds, TIMESTAMP type is in microseconds
      case TIMESTAMP:
        return expireTimestamp * 1000;
      case LONG:
        if (expirationConfig.getNumberDateFormat().equals(EXPIRE_TIMESTAMP_MS)) {
          return expireTimestamp;
        } else if (expirationConfig.getNumberDateFormat().equals(EXPIRE_TIMESTAMP_S)) {
          return expireTimestamp / 1000;
        } else {
          throw new IllegalArgumentException(
              "Number dateformat: " + expirationConfig.getNumberDateFormat());
        }
      case STRING:
        return LocalDateTime.ofInstant(
                Instant.ofEpochMilli(expireTimestamp), getDefaultZoneId(field))
            .format(
                DateTimeFormatter.ofPattern(
                    expirationConfig.getDateTimePattern(), Locale.getDefault()));

      case DATE:
        return calExpireDaysForDate(expireTimestamp, field);
      default:
        throw new IllegalArgumentException(
            "Unsupported expiration field type: " + field.type().typeId());
    }
  }

  /**
   * Check if the given field is valid for data expiration.
   *
   * @param config data expiration config
   * @param field table nested field
   * @param name table name
   * @return true if field is valid
   */
  public static boolean isValidDataExpirationField(
      DataExpirationConfig config, Types.NestedField field, String name) {
    return config.isEnabled()
        && config.getRetentionTime() > 0
        && validateExpirationField(field, name, config.getExpirationField());
  }

  public static final Set<Type.TypeID> DATA_EXPIRATION_FIELD_TYPES =
      Sets.newHashSet(
          Type.TypeID.TIMESTAMP, Type.TypeID.STRING, Type.TypeID.LONG, Type.TypeID.DATE);

  private static boolean validateExpirationField(
      Types.NestedField field, String name, String expirationField) {
    if (Strings.isNullOrEmpty(expirationField) || null == field) {
      LOG.warn(
          String.format(
              "Field(%s) used to determine data expiration is illegal for table(%s)",
              expirationField, name));
      return false;
    }
    Type.TypeID typeID = field.type().typeId();
    if (!DATA_EXPIRATION_FIELD_TYPES.contains(typeID)) {
      LOG.warn(
          String.format(
              "Table(%s) field(%s) type(%s) is not supported for data expiration, please use the "
                  + "following types: %s",
              name,
              expirationField,
              typeID.name(),
              DATA_EXPIRATION_FIELD_TYPES.stream()
                  .map(Enum::name)
                  .collect(Collectors.joining(", "))));
      return false;
    }

    return true;
  }

  /**
   * Create a filter expression for expired files for the `FILE` level. For the `PARTITION` level,
   * we need to collect the oldest files to determine if the partition is obsolete, so we will not
   * filter for expired files at the scanning stage
   *
   * @param expirationConfig expiration configuration
   * @param expireTimestamp expired timestamp
   */
  public static Expression getDataExpression(
      Schema schema, DataExpirationConfig expirationConfig, long expireTimestamp) {
    if (expirationConfig.getExpirationLevel().equals(DataExpirationConfig.ExpireLevel.PARTITION)) {
      return Expressions.alwaysTrue();
    }

    Types.NestedField field = schema.findField(expirationConfig.getExpirationField());
    Type.TypeID typeID = field.type().typeId();
    switch (typeID) {
      case TIMESTAMP:
        return Expressions.lessThanOrEqual(field.name(), expireTimestamp * 1000);
      case LONG:
        if (expirationConfig.getNumberDateFormat().equals(EXPIRE_TIMESTAMP_MS)) {
          return Expressions.lessThanOrEqual(field.name(), expireTimestamp);
        } else if (expirationConfig.getNumberDateFormat().equals(EXPIRE_TIMESTAMP_S)) {
          return Expressions.lessThanOrEqual(field.name(), expireTimestamp / 1000);
        } else {
          return Expressions.alwaysTrue();
        }
      case STRING:
        String expireDateTime =
            LocalDateTime.ofInstant(Instant.ofEpochMilli(expireTimestamp), getDefaultZoneId(field))
                .format(
                    DateTimeFormatter.ofPattern(
                        expirationConfig.getDateTimePattern(), Locale.getDefault()));
        return Expressions.lessThanOrEqual(field.name(), expireDateTime);
      case DATE:
        int expireDays = calExpireDaysForDate(expireTimestamp, field);
        return Expressions.lessThan(field.name(), expireDays);
      default:
        return Expressions.alwaysTrue();
    }
  }

  public void expireFiles(ExpireFiles expiredFiles, long expireTimestamp) {
    Queue<DataFile> dataFiles = expiredFiles.dataFiles;
    Queue<DeleteFile> deleteFiles = expiredFiles.deleteFiles;
    if (dataFiles.isEmpty() && deleteFiles.isEmpty()) {
      return;
    }
    // expire data files
    DeleteFiles delete = table.newDelete();
    dataFiles.forEach(delete::deleteFile);
    delete.set(
        org.apache.amoro.op.SnapshotSummary.SNAPSHOT_PRODUCER,
        CommitMetaProducer.DATA_EXPIRATION.name());
    delete.commit();
    // expire delete files
    if (!deleteFiles.isEmpty()) {
      long snapshotId = IcebergTableUtil.getSnapshotId(table, false);
      RewriteFiles rewriteFiles = table.newRewrite().validateFromSnapshot(snapshotId);
      deleteFiles.forEach(rewriteFiles::deleteFile);
      rewriteFiles.set(
          org.apache.amoro.op.SnapshotSummary.SNAPSHOT_PRODUCER,
          CommitMetaProducer.DATA_EXPIRATION.name());
      rewriteFiles.commit();
    }

    // TODO: persistent table expiration record. Contains some meta information such as table_id,
    // snapshotId,
    //  file_infos(file_content, path, recordCount, fileSizeInBytes, equalityFieldIds,
    // partitionPath,
    //  sequenceNumber) and expireTimestamp...

    LOG.info(
        "Expired files older than {}, {} data files[{}] and {} delete files[{}] for table {}",
        expireTimestamp,
        dataFiles.size(),
        dataFiles.stream().map(ContentFile::path).collect(Collectors.joining(",")),
        deleteFiles.size(),
        deleteFiles.stream().map(ContentFile::path).collect(Collectors.joining(",")),
        table.name());
  }

  public Table getTable() {
    return table;
  }

  public static ZoneId getDefaultZoneId(Types.NestedField expireField) {
    Type type = expireField.type();
    if (type.typeId() == Type.TypeID.STRING) {
      return ZoneId.systemDefault();
    }
    return ZoneOffset.UTC;
  }

  private void runWithCondition(boolean condition, Runnable fun) {
    if (condition) {
      fun.run();
    }
  }

  /** Internal class for expiring files. */
  public static class ExpireFiles {
    Queue<DataFile> dataFiles;
    Queue<DeleteFile> deleteFiles;

    public ExpireFiles() {
      this.dataFiles = new LinkedTransferQueue<>();
      this.deleteFiles = new LinkedTransferQueue<>();
    }

    public void addFile(FileEntry entry) {
      ContentFile<?> file = entry.getFile();
      switch (file.content()) {
        case DATA:
          dataFiles.add((DataFile) file.copyWithoutStats());
          break;
        case EQUALITY_DELETES:
        case POSITION_DELETES:
          deleteFiles.add((DeleteFile) file.copyWithoutStats());
          break;
        default:
          throw new IllegalArgumentException(file.content().name() + "cannot be expired");
      }
    }
  }

  /** Internal class for tracking data file freshness. */
  public static class DataFileFreshness {
    long latestExpiredSeq;
    long latestUpdateMillis;
    long expiredDataFileCount;
    long totalDataFileCount;

    DataFileFreshness(long sequenceNumber, long latestUpdateMillis) {
      this.latestExpiredSeq = sequenceNumber;
      this.latestUpdateMillis = latestUpdateMillis;
    }

    DataFileFreshness updateLatestMillis(long ts) {
      this.latestUpdateMillis = ts;
      return this;
    }

    DataFileFreshness updateExpiredSeq(Long seq) {
      this.latestExpiredSeq = seq;
      return this;
    }

    DataFileFreshness incTotalCount() {
      totalDataFileCount++;
      return this;
    }

    DataFileFreshness incExpiredCount() {
      expiredDataFileCount++;
      return this;
    }
  }

  public static boolean mayExpired(
      FileEntry fileEntry,
      Map<StructLike, DataFileFreshness> partitionFreshness,
      Long expireTimestamp) {
    ContentFile<?> contentFile = fileEntry.getFile();
    StructLike partition = contentFile.partition();

    boolean expired = true;
    if (contentFile.content().equals(FileContent.DATA)) {
      Literal<Long> literal = fileEntry.getTsBound();
      if (partitionFreshness.containsKey(partition)) {
        DataFileFreshness freshness = partitionFreshness.get(partition).incTotalCount();
        if (freshness.latestUpdateMillis <= literal.value()) {
          partitionFreshness.put(partition, freshness.updateLatestMillis(literal.value()));
        }
      } else {
        partitionFreshness.putIfAbsent(
            partition,
            new DataFileFreshness(fileEntry.getFile().dataSequenceNumber(), literal.value())
                .incTotalCount());
      }
      expired = literal.comparator().compare(expireTimestamp, literal.value()) >= 0;
      if (expired) {
        partitionFreshness.computeIfPresent(
            partition,
            (k, v) ->
                v.updateExpiredSeq(fileEntry.getFile().dataSequenceNumber()).incExpiredCount());
      }
    }

    return expired;
  }

  public static boolean willNotRetain(
      FileEntry fileEntry,
      DataExpirationConfig expirationConfig,
      Map<StructLike, DataFileFreshness> partitionFreshness) {
    ContentFile<?> contentFile = fileEntry.getFile();

    switch (expirationConfig.getExpirationLevel()) {
      case PARTITION:
        // if only partial expired files in a partition, all the files in that partition should be
        // preserved
        return partitionFreshness.containsKey(contentFile.partition())
            && partitionFreshness.get(contentFile.partition()).expiredDataFileCount
                == partitionFreshness.get(contentFile.partition()).totalDataFileCount;
      case FILE:
        if (!contentFile.content().equals(FileContent.DATA)) {
          long seqUpperBound =
              partitionFreshness.getOrDefault(
                      contentFile.partition(),
                      new DataFileFreshness(Long.MIN_VALUE, Long.MAX_VALUE))
                  .latestExpiredSeq;
          // only expire delete files with sequence-number less or equal to expired data file
          // there may be some dangling delete files, they will be cleaned by
          // OrphanFilesCleaningProcess
          return fileEntry.getFile().dataSequenceNumber() <= seqUpperBound;
        } else {
          return true;
        }
      default:
        return false;
    }
  }

  private Literal<Long> getExpireTimestampLiteral(
      ContentFile<?> contentFile,
      Types.NestedField field,
      DateTimeFormatter formatter,
      String numberDateFormatter,
      Comparable<?> expireValue) {
    Type type = field.type();
    Literal<Long> literal = Literal.of(Long.MAX_VALUE);

    Map<Integer, ByteBuffer> upperBounds = contentFile.upperBounds();
    if (upperBounds == null || !upperBounds.containsKey(field.fieldId())) {
      return canBeExpireByPartitionValue(contentFile, field, expireValue)
          ? Literal.of(0L)
          : literal;
    }

    Object upperBound = Conversions.fromByteBuffer(type, upperBounds.get(field.fieldId()));
    if (upperBound instanceof Long) {
      if (type.typeId() == Type.TypeID.TIMESTAMP) {
        // nanosecond -> millisecond
        literal = Literal.of((Long) upperBound / 1000);
      } else {
        if (numberDateFormatter.equals(EXPIRE_TIMESTAMP_MS)) {
          literal = Literal.of((Long) upperBound);
        } else if (numberDateFormatter.equals(EXPIRE_TIMESTAMP_S)) {
          // second -> millisecond
          literal = Literal.of((Long) upperBound * 1000);
        }
      }
    } else if (type.typeId() == Type.TypeID.STRING) {
      literal =
          Literal.of(
              LocalDate.parse(upperBound.toString(), formatter)
                  .atStartOfDay()
                  .atZone(getDefaultZoneId(field))
                  .toInstant()
                  .toEpochMilli());
    } else if (type.typeId() == Type.TypeID.DATE) {
      if (upperBound instanceof Integer) {
        literal = Literal.of(((Integer) upperBound).longValue() * 24 * 60 * 60 * 1000);
      }
    }

    return literal;
  }

  @SuppressWarnings("unchecked")
  private boolean canBeExpireByPartitionValue(
      ContentFile<?> contentFile, Types.NestedField expireField, Comparable<?> expireValue) {
    PartitionSpec partitionSpec = table.specs().get(contentFile.specId());
    int pos = 0;
    List<Boolean> compareResults = new ArrayList<>();
    for (PartitionField partitionField : partitionSpec.fields()) {
      if (partitionField.sourceId() == expireField.fieldId()) {
        if (partitionField.transform().isVoid()) {
          return false;
        }

        Comparable<?> partitionUpperBound =
            ((SerializableFunction<Comparable<?>, Comparable<?>>)
                    partitionField.transform().bind(expireField.type()))
                .apply(expireValue);
        Comparable<Object> filePartitionValue =
            contentFile.partition().get(pos, partitionUpperBound.getClass());
        // if the partition value is null, can not determine if it can be expired
        if (filePartitionValue == null) {
          return false;
        }

        int compared = filePartitionValue.compareTo(partitionUpperBound);
        Boolean compareResult =
            expireField.type() == Types.StringType.get() ? compared <= 0 : compared < 0;
        compareResults.add(compareResult);
      }

      pos++;
    }

    return !compareResults.isEmpty() && compareResults.stream().allMatch(Boolean::booleanValue);
  }

  /** Internal class for file entry with expiration info. */
  public static class FileEntry {
    private final ContentFile<?> file;
    private final Literal<Long> tsBound;

    public FileEntry(ContentFile<?> file, Literal<Long> tsBound) {
      this.file = file;
      this.tsBound = tsBound;
    }

    public ContentFile<?> getFile() {
      return file;
    }

    public Literal<Long> getTsBound() {
      return tsBound;
    }
  }
}
