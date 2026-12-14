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
import static org.apache.amoro.utils.MixedTableUtil.BLOB_TYPE_OPTIMIZED_SEQUENCE_EXIST;

import org.apache.amoro.IcebergFileEntry;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.data.FileNameRules;
import org.apache.amoro.formats.iceberg.controlplane.VersionPinRetentionGuard;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.scan.TableEntriesScan;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.table.BaseTable;
import org.apache.amoro.table.ChangeTable;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.MixedTableUtil;
import org.apache.amoro.utils.TableFileUtil;
import org.apache.amoro.utils.TablePropertyUtil;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.LinkedTransferQueue;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Table maintainer for mixed-iceberg and mixed-hive tables. */
public class MixedTableMaintainer implements TableMaintainer {

  private static final Logger LOG = LoggerFactory.getLogger(MixedTableMaintainer.class);

  private final MixedTable mixedTable;
  private final TableMaintainerContext context;

  private ChangeTableMaintainer changeMaintainer;
  private final BaseTableMaintainer baseMaintainer;

  public MixedTableMaintainer(MixedTable mixedTable, TableMaintainerContext context) {
    this.mixedTable = mixedTable;
    this.context = context;
    if (mixedTable.isKeyedTable()) {
      changeMaintainer =
          new ChangeTableMaintainer(mixedTable.asKeyedTable().changeTable(), context);
      baseMaintainer = new BaseTableMaintainer(mixedTable.asKeyedTable().baseTable(), context);
    } else {
      baseMaintainer = new BaseTableMaintainer(mixedTable.asUnkeyedTable(), context);
    }
  }

  @Override
  public Map<String, String> cleanOrphanFiles() {
    Map<String, String> result = Maps.newLinkedHashMap();
    boolean anyDeferred = false;
    if (changeMaintainer != null) {
      Map<String, String> changeResult = changeMaintainer.cleanOrphanFiles();
      anyDeferred |=
          IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED.equals(
              changeResult.get(IcebergTableMaintainer.OUTCOME_KEY));
      mergeNumericCounts(result, changeResult);
    }
    Map<String, String> baseResult = baseMaintainer.cleanOrphanFiles();
    anyDeferred |=
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED.equals(
            baseResult.get(IcebergTableMaintainer.OUTCOME_KEY));
    mergeNumericCounts(result, baseResult);
    if (anyDeferred) {
      result.put(
          IcebergTableMaintainer.OUTCOME_KEY, IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED);
    }
    return result;
  }

  @Override
  public Map<String, String> cleanDanglingDeleteFiles() {
    // Mixed table doesn't support clean dangling delete files
    return Maps.newHashMap();
  }

  @Override
  public Map<String, String> expireSnapshots() {
    return expireSnapshots(Collections.emptyList());
  }

  /**
   * Expires snapshots across Mixed {@code change} and {@code base} stores while preserving any
   * snapshot or retention boundary protected by active {@link VersionPin}s ({@code TLA-15}).
   */
  public Map<String, String> expireSnapshots(@Nullable Collection<VersionPin> activePins) {
    Map<String, String> result = Maps.newLinkedHashMap();
    boolean anyDeferred = false;
    if (changeMaintainer != null) {
      Map<String, String> changeResult = changeMaintainer.expireSnapshots(activePins);
      anyDeferred |=
          IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED.equals(
              changeResult.get(IcebergTableMaintainer.OUTCOME_KEY));
      mergeNumericCounts(result, changeResult);
    }
    Map<String, String> baseResult = baseMaintainer.expireSnapshots(activePins);
    anyDeferred |=
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED.equals(
            baseResult.get(IcebergTableMaintainer.OUTCOME_KEY));
    mergeNumericCounts(result, baseResult);
    if (anyDeferred) {
      result.put(
          IcebergTableMaintainer.OUTCOME_KEY, IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED);
    }
    return result;
  }

  private static void mergeNumericCounts(Map<String, String> target, Map<String, String> addition) {
    addition.forEach(
        (k, v) -> {
          if (IcebergTableMaintainer.OUTCOME_KEY.equals(k)) {
            return;
          }
          target.merge(k, v, (a, b) -> String.valueOf(Long.parseLong(a) + Long.parseLong(b)));
        });
  }

  @VisibleForTesting
  protected void expireSnapshots(long mustOlderThan, int minCount) {
    expireSnapshots(mustOlderThan, minCount, Collections.emptyList());
  }

  /**
   * Expires snapshots older than {@code mustOlderThan} across Mixed stores after clamping against
   * domain-specific active {@link VersionPin} boundaries.
   */
  @VisibleForTesting
  public void expireSnapshots(
      long mustOlderThan, int minCount, @Nullable Collection<VersionPin> activePins) {
    if (changeMaintainer != null) {
      changeMaintainer.expireSnapshots(mustOlderThan, minCount, activePins);
    }
    baseMaintainer.expireSnapshots(mustOlderThan, minCount, activePins);
  }

  @Override
  public Map<String, String> expireData() {
    DataExpirationConfig expirationConfig = context.getTableConfiguration().getExpiringDataConfig();
    Types.NestedField field = mixedTable.schema().findField(expirationConfig.getExpirationField());
    if (!isValidDataExpirationField(expirationConfig, field, mixedTable.name())) {
      return Maps.newHashMap();
    }

    return expireDataFrom(expirationConfig, expireMixedBaseOnRule(expirationConfig, field));
  }

  public Instant expireMixedBaseOnRule(
      DataExpirationConfig expirationConfig, Types.NestedField field) {
    Instant changeInstant =
        Optional.ofNullable(changeMaintainer).isPresent()
            ? changeMaintainer.expireBaseOnRule(expirationConfig, field)
            : Instant.MIN;
    Instant baseInstant = baseMaintainer.expireBaseOnRule(expirationConfig, field);
    if (changeInstant.compareTo(baseInstant) >= 0) {
      return changeInstant;
    } else {
      return baseInstant;
    }
  }

  @VisibleForTesting
  public Map<String, String> expireDataFrom(
      DataExpirationConfig expirationConfig, Instant instant) {
    if (instant.equals(Instant.MIN)) {
      return Maps.newHashMap();
    }

    long expireTimestamp = instant.minusMillis(expirationConfig.getRetentionTime()).toEpochMilli();
    Types.NestedField field = mixedTable.schema().findField(expirationConfig.getExpirationField());
    LOG.info(
        "Expiring data older than {} in mixed table {} ",
        Instant.ofEpochMilli(expireTimestamp)
            .atZone(IcebergTableMaintainer.getDefaultZoneId(field))
            .toLocalDateTime(),
        mixedTable.name());

    Expression dataFilter =
        IcebergTableMaintainer.getDataExpression(
            mixedTable.schema(), expirationConfig, expireTimestamp);

    Pair<IcebergTableMaintainer.ExpireFiles, IcebergTableMaintainer.ExpireFiles> mixedExpiredFiles =
        mixedExpiredFileScan(expirationConfig, dataFilter, expireTimestamp);

    expireMixedFiles(mixedExpiredFiles.getLeft(), mixedExpiredFiles.getRight(), expireTimestamp);

    IcebergTableMaintainer.ExpireFiles changeFiles = mixedExpiredFiles.getLeft();
    IcebergTableMaintainer.ExpireFiles baseFiles = mixedExpiredFiles.getRight();
    int dataCount = changeFiles.dataFiles.size() + baseFiles.dataFiles.size();
    int deleteCount = changeFiles.deleteFiles.size() + baseFiles.deleteFiles.size();
    long dataSize =
        Stream.concat(changeFiles.dataFiles.stream(), baseFiles.dataFiles.stream())
            .mapToLong(ContentFile::fileSizeInBytes)
            .sum();
    long deleteSize =
        Stream.concat(changeFiles.deleteFiles.stream(), baseFiles.deleteFiles.stream())
            .mapToLong(ContentFile::fileSizeInBytes)
            .sum();

    Map<String, String> summary = Maps.newLinkedHashMap();
    summary.put("expired-data-files-cleaned", String.valueOf(dataCount));
    summary.put("expired-data-files-size-bytes", String.valueOf(dataSize));
    summary.put("expired-delete-files-cleaned", String.valueOf(deleteCount));
    summary.put("expired-delete-files-size-bytes", String.valueOf(deleteSize));
    return summary;
  }

  private Pair<IcebergTableMaintainer.ExpireFiles, IcebergTableMaintainer.ExpireFiles>
      mixedExpiredFileScan(
          DataExpirationConfig expirationConfig, Expression dataFilter, long expireTimestamp) {
    return mixedTable.isKeyedTable()
        ? keyedExpiredFileScan(expirationConfig, dataFilter, expireTimestamp)
        : Pair.of(
            new IcebergTableMaintainer.ExpireFiles(),
            getBaseMaintainer().expiredFileScan(expirationConfig, dataFilter, expireTimestamp));
  }

  private Pair<IcebergTableMaintainer.ExpireFiles, IcebergTableMaintainer.ExpireFiles>
      keyedExpiredFileScan(
          DataExpirationConfig expirationConfig, Expression dataFilter, long expireTimestamp) {
    Map<StructLike, IcebergTableMaintainer.DataFileFreshness> partitionFreshness =
        Maps.newConcurrentMap();

    KeyedTable keyedTable = mixedTable.asKeyedTable();
    ChangeTable changeTable = keyedTable.changeTable();
    BaseTable baseTable = keyedTable.baseTable();

    IcebergTableMaintainer.ExpireFiles changeExpiredFiles =
        new IcebergTableMaintainer.ExpireFiles();
    IcebergTableMaintainer.ExpireFiles baseExpiredFiles = new IcebergTableMaintainer.ExpireFiles();

    try (CloseableIterable<MixedFileEntry> changeEntries =
            CloseableIterable.transform(
                changeMaintainer.fileScan(
                    changeTable, dataFilter, expirationConfig, expireTimestamp),
                e -> new MixedFileEntry(e.getFile(), e.getTsBound(), true));
        CloseableIterable<MixedFileEntry> baseEntries =
            CloseableIterable.transform(
                baseMaintainer.fileScan(baseTable, dataFilter, expirationConfig, expireTimestamp),
                e -> new MixedFileEntry(e.getFile(), e.getTsBound(), false));
        CloseableIterable<MixedFileEntry> entries =
            CloseableIterable.concat(Arrays.asList(changeEntries, baseEntries))) {
      Queue<MixedFileEntry> fileEntries = new LinkedTransferQueue<>();
      entries.forEach(
          e -> {
            if (IcebergTableMaintainer.mayExpired(e, partitionFreshness, expireTimestamp)) {
              fileEntries.add(e);
            }
          });
      fileEntries
          .parallelStream()
          .filter(
              e -> IcebergTableMaintainer.willNotRetain(e, expirationConfig, partitionFreshness))
          .forEach(
              e -> {
                if (e.isChange()) {
                  changeExpiredFiles.addFile(e);
                } else {
                  baseExpiredFiles.addFile(e);
                }
              });
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    return Pair.of(changeExpiredFiles, baseExpiredFiles);
  }

  private void expireMixedFiles(
      IcebergTableMaintainer.ExpireFiles changeFiles,
      IcebergTableMaintainer.ExpireFiles baseFiles,
      long expireTimestamp) {
    Optional.ofNullable(changeMaintainer)
        .ifPresent(c -> c.expireFiles(changeFiles, expireTimestamp));
    Optional.ofNullable(baseMaintainer).ifPresent(c -> c.expireFiles(baseFiles, expireTimestamp));
  }

  @Override
  public void autoCreateTags() {
    throw new UnsupportedOperationException("Mixed table doesn't support auto create tags");
  }

  public void cleanContentFiles(long lastTime, MaintainerMetrics metrics) {
    if (changeMaintainer != null) {
      changeMaintainer.cleanContentFiles(lastTime, metrics);
    }
    baseMaintainer.cleanContentFiles(lastTime, metrics);
  }

  public void cleanMetadata(long lastTime, MaintainerMetrics metrics) {
    if (changeMaintainer != null) {
      changeMaintainer.cleanMetadata(lastTime, metrics);
    }
    baseMaintainer.cleanMetadata(lastTime, metrics);
  }

  public void doCleanDanglingDeleteFiles() {
    if (changeMaintainer != null) {
      changeMaintainer.doCleanDanglingDeleteFiles();
    }
    baseMaintainer.doCleanDanglingDeleteFiles();
  }

  public ChangeTableMaintainer getChangeMaintainer() {
    return changeMaintainer;
  }

  public BaseTableMaintainer getBaseMaintainer() {
    return baseMaintainer;
  }

  /**
   * Check if the given field is valid for data expiration.
   *
   * @param config data expiration config
   * @param field table nested field
   * @param name table name
   * @return true if field is valid
   */
  protected boolean isValidDataExpirationField(
      DataExpirationConfig config, Types.NestedField field, String name) {
    return IcebergTableMaintainer.isValidDataExpirationField(config, field, name);
  }

  /** Inner class for maintaining change table of mixed table. */
  public class ChangeTableMaintainer extends IcebergTableMaintainer {

    private static final int DATA_FILE_LIST_SPLIT = 3000;

    private final UnkeyedTable unkeyedTable;

    public ChangeTableMaintainer(UnkeyedTable unkeyedTable, TableMaintainerContext context) {
      super(unkeyedTable, mixedTable.id(), context);
      this.unkeyedTable = unkeyedTable;
    }

    @Override
    protected String versionDomain() {
      return TableVersionStamp.CHANGE_DOMAIN;
    }

    @Override
    @VisibleForTesting
    public void expireSnapshots(long mustOlderThan, int minCount) {
      expireSnapshots(mustOlderThan, minCount, Collections.emptyList());
    }

    @Override
    @VisibleForTesting
    public void expireSnapshots(
        long mustOlderThan, int minCount, @Nullable Collection<VersionPin> activePins) {
      Collection<VersionPin> effectivePins = resolveActivePins(activePins);
      long protectedOlderThan =
          VersionPinRetentionGuard.effectiveExpireOlderThan(
              table, mustOlderThan, effectivePins, protectedVersionDomains());
      if (!VersionPinRetentionGuard.canSafelyExpireSnapshots(
          table, protectedOlderThan, effectivePins, protectedVersionDomains())) {
        LOG.info(
            "Defer change-table snapshot expiration for table {} because active VersionPins cannot be proven safe against branch/ref retention policies",
            table.name());
        return;
      }
      expireFiles(protectedOlderThan, effectivePins);
      super.expireSnapshots(protectedOlderThan, minCount, effectivePins);
    }

    @Override
    public Map<String, String> expireSnapshots() {
      return expireSnapshots(Collections.emptyList());
    }

    @Override
    public Map<String, String> expireSnapshots(@Nullable Collection<VersionPin> activePins) {
      if (!expireSnapshotEnabled()) {
        return Maps.newHashMap();
      }
      Collection<VersionPin> effectivePins = resolveActivePins(activePins);
      long now = System.currentTimeMillis();
      long unpinnedTtlCutoff = now - getSnapshotsKeepTime();
      long ttlCutoff =
          VersionPinRetentionGuard.effectiveExpireOlderThan(
              table, unpinnedTtlCutoff, effectivePins, protectedVersionDomains());
      long unpinnedMustOlder = getMustOlderThan(now);
      long mustOlderCutoff = mustOlderThan(now, effectivePins);
      long safetyCutoff = Math.min(ttlCutoff, mustOlderCutoff);
      long unpinnedCutoff = Math.min(unpinnedTtlCutoff, unpinnedMustOlder);
      if (!VersionPinRetentionGuard.canSafelyExpireSnapshots(
          table, safetyCutoff, effectivePins, protectedVersionDomains())) {
        LOG.info(
            "Defer change-table snapshot expiration for table {} because active VersionPins cannot be proven safe against branch/ref retention policies",
            table.name());
        Map<String, String> deferred = Maps.newLinkedHashMap();
        deferred.put("snapshot-files-cleaned", "0");
        deferred.put(OUTCOME_KEY, OUTCOME_SKIPPED_DEFERRED);
        return deferred;
      }
      int deletedChangeFiles = expireFilesAndCount(ttlCutoff, effectivePins);
      ExpirationResult result =
          expireSnapshotsWithOutcome(
              unpinnedMustOlder,
              context.getTableConfiguration().getSnapshotMinCount(),
              expireSnapshotNeedToExcludeFiles(),
              effectivePins);
      boolean deferredByPins =
          result.deferredByPins
              || (hasMatchingPins(effectivePins, protectedVersionDomains())
                  && safetyCutoff < unpinnedCutoff
                  && deletedChangeFiles == 0
                  && result.cleanedFiles == 0);
      Map<String, String> summary = Maps.newLinkedHashMap();
      summary.put("snapshot-files-cleaned", String.valueOf(result.cleanedFiles));
      if (deferredByPins) {
        summary.put(OUTCOME_KEY, OUTCOME_SKIPPED_DEFERRED);
      }
      return summary;
    }

    @Override
    public long mustOlderThan(long now, @Nullable Collection<VersionPin> activePins) {
      Collection<VersionPin> effectivePins = resolveActivePins(activePins);
      return VersionPinRetentionGuard.effectiveExpireOlderThan(
          table, getMustOlderThan(now), effectivePins, protectedVersionDomains());
    }

    private long getSnapshotsKeepTime() {
      return context.getTableConfiguration().getChangeDataTTLMinutes() * 60 * 1000;
    }

    private long getMustOlderThan(long now) {
      return min(
          // The change data ttl time
          now - getSnapshotsKeepTime(),
          // The latest flink committed snapshot should not be expired for recovering flink job
          fetchLatestFlinkCommittedSnapshotTime(table));
    }

    public void expireFiles(long ttlPoint) {
      expireFiles(ttlPoint, Collections.emptyList());
    }

    public void expireFiles(long ttlPoint, @Nullable Collection<VersionPin> activePins) {
      expireFilesAndCount(ttlPoint, activePins);
    }

    private int expireFilesAndCount(long ttlPoint, @Nullable Collection<VersionPin> activePins) {
      Collection<VersionPin> effectivePins = resolveActivePins(activePins);
      long protectedTtl =
          VersionPinRetentionGuard.effectiveExpireOlderThan(
              table, ttlPoint, effectivePins, protectedVersionDomains());
      Set<Long> protectedSnapshotIds =
          collectProtectedSnapshotIds(effectivePins, protectedVersionDomains());
      Set<String> protectedFilePaths = collectProtectedFilePaths(protectedSnapshotIds);
      List<IcebergFileEntry> expiredDataFileEntries =
          getExpiredDataFileEntries(protectedTtl, protectedSnapshotIds, protectedFilePaths);
      return deleteChangeFile(expiredDataFileEntries);
    }

    private Set<Long> collectProtectedSnapshotIds(
        @Nullable Collection<VersionPin> pins, Collection<String> domains) {
      if (pins == null || pins.isEmpty() || domains == null || domains.isEmpty()) {
        return Collections.emptySet();
      }
      Set<Long> ids = new HashSet<>();
      for (VersionPin pin : pins) {
        if (pin != null && domains.contains(pin.getVersionDomain())) {
          ids.add(pin.getPinnedVersionId());
        }
      }
      return ids;
    }

    private Set<String> collectProtectedFilePaths(Set<Long> protectedSnapshotIds) {
      if (protectedSnapshotIds.isEmpty()) {
        return Collections.emptySet();
      }
      Set<String> protectedPaths = new HashSet<>();
      for (Long pinnedId : protectedSnapshotIds) {
        Snapshot pinned = findSnapshot(unkeyedTable, pinnedId);
        if (pinned == null) {
          throw new IllegalStateException(
              "Cannot resolve pinned snapshot " + pinnedId + " in " + unkeyedTable.name());
        }
        try (CloseableIterable<FileScanTask> tasks =
            unkeyedTable.newScan().useSnapshot(pinnedId).planFiles()) {
          for (FileScanTask task : tasks) {
            protectedPaths.add(TableFileUtil.getUriPath(task.file().path().toString()));
          }
        } catch (IOException e) {
          throw new UncheckedIOException(
              "Failed to inspect pinned snapshot " + pinnedId + " in " + unkeyedTable.name(), e);
        }
      }
      return protectedPaths;
    }

    private List<IcebergFileEntry> getExpiredDataFileEntries(
        long ttlPoint, Set<Long> protectedSnapshotIds, Set<String> protectedFilePaths) {
      TableEntriesScan entriesScan =
          TableEntriesScan.builder(unkeyedTable).includeFileContent(FileContent.DATA).build();
      List<IcebergFileEntry> changeTTLFileEntries = new ArrayList<>();

      try (CloseableIterable<IcebergFileEntry> entries = entriesScan.entries()) {
        entries.forEach(
            entry -> {
              if (protectedSnapshotIds.contains(entry.getSnapshotId())) {
                return;
              }
              String filePath = TableFileUtil.getUriPath(entry.getFile().path().toString());
              if (protectedFilePaths.contains(filePath)) {
                return;
              }
              Snapshot snapshot = unkeyedTable.snapshot(entry.getSnapshotId());
              if (snapshot == null || snapshot.timestampMillis() < ttlPoint) {
                changeTTLFileEntries.add(entry);
              }
            });
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to close manifest entry scan of " + table.name(), e);
      }
      return changeTTLFileEntries;
    }

    private int deleteChangeFile(List<IcebergFileEntry> expiredDataFileEntries) {
      KeyedTable keyedTable = mixedTable.asKeyedTable();
      if (CollectionUtils.isEmpty(expiredDataFileEntries)) {
        return 0;
      }

      StructLikeMap<Long> optimizedSequences = MixedTableUtil.readOptimizedSequence(keyedTable);
      if (MapUtils.isEmpty(optimizedSequences)) {
        LOG.info("table {} not contains max transaction id", keyedTable.id());
        return 0;
      }

      Map<String, List<IcebergFileEntry>> partitionDataFileMap =
          expiredDataFileEntries.stream()
              .collect(
                  Collectors.groupingBy(
                      entry -> keyedTable.spec().partitionToPath(entry.getFile().partition()),
                      Collectors.toList()));

      List<DataFile> changeDeleteFiles = new ArrayList<>();
      if (keyedTable.spec().isUnpartitioned()) {
        List<IcebergFileEntry> partitionDataFiles =
            partitionDataFileMap.get(
                keyedTable
                    .spec()
                    .partitionToPath(expiredDataFileEntries.get(0).getFile().partition()));

        Long optimizedSequence = optimizedSequences.get(TablePropertyUtil.EMPTY_STRUCT);
        if (optimizedSequence != null && CollectionUtils.isNotEmpty(partitionDataFiles)) {
          changeDeleteFiles.addAll(
              partitionDataFiles.stream()
                  .filter(
                      entry ->
                          FileNameRules.parseChangeTransactionId(
                                  entry.getFile().path().toString(), entry.getSequenceNumber())
                              <= optimizedSequence)
                  .map(entry -> (DataFile) entry.getFile())
                  .collect(Collectors.toList()));
        }
      } else {
        optimizedSequences.forEach(
            (key, value) -> {
              List<IcebergFileEntry> partitionDataFiles =
                  partitionDataFileMap.get(keyedTable.spec().partitionToPath(key));

              if (CollectionUtils.isNotEmpty(partitionDataFiles)) {
                changeDeleteFiles.addAll(
                    partitionDataFiles.stream()
                        .filter(
                            entry ->
                                FileNameRules.parseChangeTransactionId(
                                        entry.getFile().path().toString(),
                                        entry.getSequenceNumber())
                                    <= value)
                        .map(entry -> (DataFile) entry.getFile())
                        .collect(Collectors.toList()));
              }
            });
      }
      return clearChangeFiles(changeDeleteFiles);
    }

    private int clearChangeFiles(List<DataFile> changeFiles) {
      if (CollectionUtils.isEmpty(changeFiles)) {
        return 0;
      }
      for (int startIndex = 0;
          startIndex < changeFiles.size();
          startIndex += DATA_FILE_LIST_SPLIT) {
        int end = Math.min(startIndex + DATA_FILE_LIST_SPLIT, changeFiles.size());
        List<DataFile> tableFiles = changeFiles.subList(startIndex, end);
        LOG.info("{} delete {} change files", unkeyedTable.name(), tableFiles.size());
        if (!tableFiles.isEmpty()) {
          DeleteFiles changeDelete = unkeyedTable.newDelete();
          tableFiles.forEach(changeDelete::deleteFile);
          changeDelete.commit();
        }
        LOG.info(
            "{} change committed, delete {} files, complete {}/{}",
            unkeyedTable.name(),
            tableFiles.size(),
            end,
            changeFiles.size());
      }
      return changeFiles.size();
    }
  }

  /** Inner class for maintaining base table of mixed table. */
  public class BaseTableMaintainer extends IcebergTableMaintainer {
    private final Set<String> hiveFiles;

    public BaseTableMaintainer(UnkeyedTable unkeyedTable, TableMaintainerContext context) {
      super(unkeyedTable, mixedTable.id(), context);
      Set<String> contextHivePaths = context.getHiveLocationPaths();
      Set<String> rawHivePaths =
          (contextHivePaths != null && !contextHivePaths.isEmpty())
              ? contextHivePaths
              : MixedHiveExtensionLoader.getHiveLocations(mixedTable);
      this.hiveFiles = Collections.unmodifiableSet(normalizeExcludePaths(rawHivePaths));
    }

    @Override
    protected String versionDomain() {
      return TableVersionStamp.BASE_DOMAIN;
    }

    @Override
    protected Set<String> protectedVersionDomains() {
      return mixedTable.isUnkeyedTable()
          ? ImmutableSet.of(TableVersionStamp.BASE_DOMAIN, TableVersionStamp.DEFAULT_DOMAIN)
          : Collections.singleton(TableVersionStamp.BASE_DOMAIN);
    }

    @Override
    public Set<String> orphanFileCleanNeedToExcludeFiles() {
      Set<String> baseFiles = super.orphanFileCleanNeedToExcludeFiles();
      return Sets.union(baseFiles, hiveFiles);
    }

    @Override
    public Set<String> expireSnapshotNeedToExcludeFiles() {
      return hiveFiles;
    }

    @Override
    public long mustOlderThan(long now) {
      DataExpirationConfig expiringDataConfig =
          context.getTableConfiguration().getExpiringDataConfig();
      long dataExpiringSnapshotTime =
          expiringDataConfig.isEnabled()
                  && expiringDataConfig.getBaseOnRule()
                      == DataExpirationConfig.BaseOnRule.LAST_COMMIT_TIME
              ? fetchLatestNonOptimizedSnapshotTime(table)
              : Long.MAX_VALUE;

      return min(
          // The snapshots keep time for base store
          now - snapshotsKeepTime(),
          // The snapshot optimizing plan based should not be expired for committing
          fetchOptimizingPlanSnapshotTime(table),
          // The latest non-optimized snapshot should not be expired for data expiring
          dataExpiringSnapshotTime,
          // The latest flink committed snapshot should not be expired for recovering flink job
          fetchLatestFlinkCommittedSnapshotTime(table),
          // The latest snapshot contains the optimized sequence should not be expired for MOR
          fetchLatestOptimizedSequenceSnapshotTime(table));
    }

    /**
     * When committing a snapshot to the base store of mixed format keyed table, it will store the
     * optimized sequence to the snapshot, and will set a flag to the summary of this snapshot.
     *
     * <p>The optimized sequence will affect the correctness of MOR.
     *
     * @param table table
     * @return time of the latest snapshot with the optimized sequence flag in summary
     */
    private long fetchLatestOptimizedSequenceSnapshotTime(Table table) {
      if (mixedTable.isKeyedTable()) {
        Snapshot snapshot =
            findLatestSnapshotContainsKey(table, BLOB_TYPE_OPTIMIZED_SEQUENCE_EXIST);
        return snapshot == null ? Long.MAX_VALUE : snapshot.timestampMillis();
      } else {
        return Long.MAX_VALUE;
      }
    }
  }

  /** Entry wrapper for mixed table files with expiration information. */
  public static class MixedFileEntry extends IcebergTableMaintainer.FileEntry {

    private final boolean isChange;

    MixedFileEntry(ContentFile<?> file, Literal<Long> tsBound, boolean isChange) {
      super(file, tsBound);
      this.isChange = isChange;
    }

    public boolean isChange() {
      return isChange;
    }
  }
}
