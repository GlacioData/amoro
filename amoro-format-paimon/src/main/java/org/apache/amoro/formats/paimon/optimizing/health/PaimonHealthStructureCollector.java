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

package org.apache.amoro.formats.paimon.optimizing.health;

import org.apache.amoro.table.health.TableHealthStructure;
import org.apache.amoro.table.health.TableHealthStructure.Band;
import org.apache.amoro.table.health.TableHealthStructure.Problem;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.FileStorePathFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.TreeMap;

/** Collects only metadata aggregates during the existing fixed-snapshot scan. */
public final class PaimonHealthStructureCollector {
  public static final int MAX_PROBLEMS = 20;

  private static final Comparator<Problem> PROBLEM_ORDER =
      Comparator.comparing((Problem p) -> !"SEVERE".equals(p.getSeverity()))
          .thenComparing(
              Comparator.comparingLong((Problem p) -> Long.parseLong(p.getSortedRuns())).reversed())
          .thenComparing(
              Comparator.comparingLong((Problem p) -> Long.parseLong(p.getFileCount())).reversed())
          .thenComparing(Problem::getPartition)
          .thenComparing(p -> p.getBucket() == null ? -1 : p.getBucket());

  private final FileStoreTable table;
  private final PaimonHealthEvaluationContext context;
  private final boolean primaryKey;
  private final Map<UnitKey, Unit> units = new HashMap<>();
  private final Map<Integer, Counts> bands = new TreeMap<>();
  private final PriorityQueue<Problem> streamedTop =
      new PriorityQueue<>(MAX_PROBLEMS, PROBLEM_ORDER.reversed());
  @Nullable private FileStorePathFactory pathFactory;
  private long streamedUnits;
  private long streamedAffected;
  private long streamedSevere;

  public PaimonHealthStructureCollector(
      FileStoreTable table, PaimonHealthEvaluationContext context) {
    this.table = table;
    this.context = context;
    this.primaryKey = context.tableShape() == PaimonHealthEvaluationContext.TableShape.PRIMARY_KEY;
    int count = primaryKey ? context.numLevels() : 3;
    for (int i = 0; i < count; i++) {
      bands.put(i, new Counts());
    }
  }

  public void validatePrimaryKeyFile(DataFileMeta file) {
    if (file.fileSize() < 0 || file.rowCount() < 0 || file.level() < 0) {
      throw new IllegalArgumentException("Invalid structural file metadata");
    }
  }

  /**
   * Streams one primary-key bucket directly into the bounded 20-element problem heap without
   * retaining per-bucket maps or per-bucket level trees across the whole table.
   */
  public void recordPrimaryKeyBucket(
      BinaryRow partition, int bucket, List<DataFileMeta> files, long dvDeletes) {
    streamedUnits++;
    long bucketFiles = 0L;
    long bucketBytes = 0L;
    long bucketRows = 0L;
    long bucketDeletes = 0L;
    long bucketRuns = 0L;
    boolean deleteKnown = true;
    Map<Integer, Counts> localLevels = new TreeMap<>();

    for (DataFileMeta file : files) {
      validatePrimaryKeyFile(file);
      bucketFiles = Math.addExact(bucketFiles, 1L);
      bucketBytes = Math.addExact(bucketBytes, file.fileSize());
      bucketRows = Math.addExact(bucketRows, file.rowCount());
      Long deleted = file.deleteRowCount().orElse(null);
      if (deleted == null || deleted < 0 || deleted > file.rowCount()) {
        deleteKnown = false;
      } else {
        bucketDeletes = Math.addExact(bucketDeletes, deleted);
      }
      int band = file.level();
      Counts total = bands.computeIfAbsent(band, ignored -> new Counts());
      total.add(file.fileSize());
      // Paimon 1.4.2 Levels.numberOfSortedRuns: each L0 file, each nonempty higher level.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/Levels.java
      Counts level = localLevels.computeIfAbsent(band, ignored -> new Counts());
      if (band == 0 || level.files == 0) {
        total.runs++;
        bucketRuns++;
      }
      level.add(file.fileSize());
      level.runs = band == 0 ? level.files : 1;
    }

    boolean runProblem = bucketRuns >= context.compactionTrigger();
    boolean deleteProblem = (deleteKnown && bucketDeletes > 0) || dvDeletes > 0;
    if (!runProblem && !deleteProblem) {
      return;
    }
    streamedAffected++;
    boolean serious =
        isSeriousPrimaryKeyRuns(bucketRuns)
            || (bucketRows > 0
                && ((deleteKnown && bucketDeletes >= bucketRows - bucketDeletes)
                    || dvDeletes >= bucketRows - dvDeletes));
    if (serious) {
      streamedSevere++;
    }
    if (streamedTop.size() == MAX_PROBLEMS && !mayBeatWorst(serious, bucketRuns, bucketFiles)) {
      return;
    }
    String code = runProblem ? "SORTED_RUN" : "MATERIALIZED_DELETE";
    if (deleteProblem && runProblem) {
      code += "_AND_DELETE";
    }
    String partitionString = resolvePartitionString(partition);
    Problem problem =
        new Problem(
            partitionString,
            bucket < 0 ? null : bucket,
            code,
            serious ? "SEVERE" : "ATTENTION",
            Long.toString(bucketFiles),
            Long.toString(bucketBytes),
            Long.toString(bucketRuns),
            Collections.emptyList());
    if (streamedTop.size() < MAX_PROBLEMS
        || PROBLEM_ORDER.compare(problem, streamedTop.peek()) < 0) {
      problem =
          new Problem(
              partitionString,
              bucket < 0 ? null : bucket,
              code,
              serious ? "SEVERE" : "ATTENTION",
              Long.toString(bucketFiles),
              Long.toString(bucketBytes),
              Long.toString(bucketRuns),
              levelBands(localLevels));
      if (streamedTop.size() == MAX_PROBLEMS) {
        streamedTop.poll();
      }
      streamedTop.add(problem);
    }
  }

  public void addFile(BinaryRow partition, int bucket, DataFileMeta file, Long deleted) {
    if (file.fileSize() < 0 || file.rowCount() < 0 || (primaryKey && file.level() < 0)) {
      throw new IllegalArgumentException("Invalid structural file metadata");
    }
    Unit unit =
        units.computeIfAbsent(new UnitKey(partition, bucket), ignored -> new Unit(primaryKey));
    unit.files = Math.addExact(unit.files, 1);
    unit.bytes = Math.addExact(unit.bytes, file.fileSize());
    unit.rows = Math.addExact(unit.rows, file.rowCount());
    if (deleted == null || deleted < 0 || deleted > file.rowCount()) {
      unit.deleteKnown = false;
    } else {
      unit.deletes = Math.addExact(unit.deletes, deleted);
    }
    int band =
        primaryKey
            ? file.level()
            : file.fileSize() < context.smallFileBoundary()
                ? 0
                : file.fileSize() < context.targetFileSize() ? 1 : 2;
    Counts total = bands.computeIfAbsent(band, ignored -> new Counts());
    total.add(file.fileSize());
    if (primaryKey) {
      Counts level = unit.levels.computeIfAbsent(band, ignored -> new Counts());
      if (band == 0 || level.files == 0) {
        total.runs++;
        unit.runs++;
      }
      level.add(file.fileSize());
      level.runs = band == 0 ? level.files : 1;
    } else if (file.fileSize() < context.targetFileSize()) {
      unit.undersizedFiles++;
      unit.undersizedBytes = Math.addExact(unit.undersizedBytes, file.fileSize());
    }
  }

  public void observeDeletionVector(BinaryRow partition, int bucket, long count) {
    Unit unit = units.get(new UnitKey(partition, bucket));
    if (unit != null) {
      unit.dvDeletes = Math.addExact(unit.dvDeletes, count);
    }
  }

  /** Finish without sorting all units or retaining their file metadata in the published result. */
  public TableHealthStructure finish(boolean complete) {
    PriorityQueue<Problem> top = new PriorityQueue<>(MAX_PROBLEMS, PROBLEM_ORDER.reversed());
    for (Problem existing : streamedTop) {
      offerProblem(top, existing);
    }
    long affected = streamedAffected;
    long severe = streamedSevere;
    for (Map.Entry<UnitKey, Unit> entry : units.entrySet()) {
      Unit unit = entry.getValue();
      boolean runProblem = primaryKey && unit.runs >= context.compactionTrigger();
      long outputs =
          unit.undersizedBytes == 0 ? 0 : 1 + (unit.undersizedBytes - 1) / context.targetFileSize();
      boolean fileProblem = !primaryKey && unit.undersizedFiles > Math.max(1, outputs);
      boolean deleteProblem = (unit.deleteKnown && unit.deletes > 0) || unit.dvDeletes > 0;
      if (!runProblem && !fileProblem && !deleteProblem) {
        continue;
      }
      affected++;
      boolean serious =
          (primaryKey && isSeriousPrimaryKeyRuns(unit.runs))
              || (unit.rows > 0
                  && ((unit.deleteKnown && unit.deletes >= unit.rows - unit.deletes)
                      || unit.dvDeletes >= unit.rows - unit.dvDeletes));
      if (serious) {
        severe++;
      }
      String code =
          runProblem ? "SORTED_RUN" : fileProblem ? "FILE_ORGANIZATION" : "MATERIALIZED_DELETE";
      if (deleteProblem && (runProblem || fileProblem)) {
        code += "_AND_DELETE";
      }
      UnitKey key = entry.getKey();
      String partition = resolvePartitionString(key.partition);
      Problem problem =
          new Problem(
              partition,
              key.bucket < 0 ? null : key.bucket,
              code,
              serious ? "SEVERE" : "ATTENTION",
              Long.toString(unit.files),
              Long.toString(unit.bytes),
              Long.toString(unit.runs),
              Collections.emptyList());
      if (top.size() < MAX_PROBLEMS || PROBLEM_ORDER.compare(problem, top.peek()) < 0) {
        if (primaryKey && unit.levels != null) {
          problem =
              new Problem(
                  partition,
                  key.bucket < 0 ? null : key.bucket,
                  code,
                  serious ? "SEVERE" : "ATTENTION",
                  Long.toString(unit.files),
                  Long.toString(unit.bytes),
                  Long.toString(unit.runs),
                  levelBands(unit.levels));
        }
        offerProblem(top, problem);
      }
    }
    List<Problem> problems = new ArrayList<>(top);
    problems.sort(PROBLEM_ORDER);
    List<Band> distribution;
    if (primaryKey) {
      distribution = levelBands(bands);
    } else {
      distribution = new ArrayList<>();
      String[] lower = {
        "0", Long.toString(context.smallFileBoundary()), Long.toString(context.targetFileSize())
      };
      String[] upper = {
        Long.toString(context.smallFileBoundary()), Long.toString(context.targetFileSize()), null
      };
      for (int i = 0; i < 3; i++) {
        Counts values = bands.get(i);
        distribution.add(
            new Band(
                "SIZE_" + i,
                lower[i],
                upper[i],
                Long.toString(values.files),
                Long.toString(values.bytes),
                null));
      }
    }
    long totalUnits = streamedUnits + units.size();
    return new TableHealthStructure(
        context.tableShape().name(),
        complete ? "COMPLETE" : "PARTIAL",
        System.currentTimeMillis(),
        context.snapshotTimeMillis(),
        Long.toString(totalUnits),
        Long.toString(affected),
        Long.toString(severe),
        distribution,
        problems);
  }

  public int retainedMapUnitCount() {
    return units.size();
  }

  private boolean isSeriousPrimaryKeyRuns(long sortedRunCount) {
    // Align SEVERE problem classification with Paimon 1.4.2 write-stall backpressure and Amoro
    // MAJOR (strictly > stopTrigger), keeping compactionTrigger <= runs <= stopTrigger as
    // ATTENTION (commit ac223f47d916f4c8e9c07fd1745db448e4e7d0d8):
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManager.java#L108-L117
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#L2987-L2993
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/UniversalCompaction.java#L96-L156
    return sortedRunCount > context.stopTrigger();
  }

  private boolean mayBeatWorst(boolean serious, long bucketRuns, long bucketFiles) {
    Problem worst = streamedTop.peek();
    if (worst == null) {
      return true;
    }
    boolean worstSerious = "SEVERE".equals(worst.getSeverity());
    if (serious != worstSerious) {
      return serious;
    }
    long worstRuns = Long.parseLong(worst.getSortedRuns());
    if (bucketRuns != worstRuns) {
      return bucketRuns > worstRuns;
    }
    long worstFiles = Long.parseLong(worst.getFileCount());
    if (bucketFiles != worstFiles) {
      return bucketFiles > worstFiles;
    }
    return true;
  }

  private static void offerProblem(PriorityQueue<Problem> top, Problem problem) {
    if (top.size() < MAX_PROBLEMS) {
      top.add(problem);
    } else if (PROBLEM_ORDER.compare(problem, top.peek()) < 0) {
      top.poll();
      top.add(problem);
    }
  }

  private String resolvePartitionString(BinaryRow partition) {
    if (pathFactory == null) {
      // Paimon creates a new factory (including a UUID) on every pathFactory() call.
      // Reuse it within this result without changing native partition encoding or ordering:
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L126-L145
      pathFactory = table.store().pathFactory();
    }
    return pathFactory.getPartitionString(partition);
  }

  private List<Band> levelBands(Map<Integer, Counts> values) {
    List<Band> result = new ArrayList<>();
    int count =
        Math.max(context.numLevels(), values.isEmpty() ? 0 : Collections.max(values.keySet()) + 1);
    for (int i = 0; i < count; i++) {
      Counts value = values.getOrDefault(i, new Counts());
      result.add(
          new Band(
              "L" + i,
              null,
              null,
              Long.toString(value.files),
              Long.toString(value.bytes),
              Long.toString(value.runs)));
    }
    return result;
  }

  private static final class Counts {
    private long files;
    private long bytes;
    private long runs;

    private void add(long size) {
      files = Math.addExact(files, 1);
      bytes = Math.addExact(bytes, size);
    }
  }

  private static final class Unit {
    private long files;
    private long bytes;
    private long rows;
    private long deletes;
    private long dvDeletes;
    private long runs;
    private long undersizedFiles;
    private long undersizedBytes;
    private boolean deleteKnown = true;
    @Nullable private final Map<Integer, Counts> levels;

    private Unit(boolean primaryKey) {
      this.levels = primaryKey ? new TreeMap<>() : null;
    }
  }

  private static final class UnitKey {
    private final BinaryRow partition;
    private final int bucket;

    private UnitKey(BinaryRow partition, int bucket) {
      this.partition = partition.copy();
      this.bucket = bucket;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof UnitKey)) {
        return false;
      }
      UnitKey that = (UnitKey) other;
      return bucket == that.bucket && partition.equals(that.partition);
    }

    @Override
    public int hashCode() {
      return Objects.hash(partition, bucket);
    }
  }
}
