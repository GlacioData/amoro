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

package org.apache.amoro.formats.paimon.optimizing.plan;

import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.PlannerFile;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry.Identifier;
import org.apache.paimon.table.source.DeletionFile;

import javax.annotation.Nullable;

import java.util.Objects;

final class PaimonFileCandidate {

  private final BinaryRow partition;
  @Nullable private final DataFileMeta file;
  private final String fileName;
  @Nullable private final Identifier hydrationIdentifier;
  private final long fileSize;
  private final long rowCount;
  private final String dvGroupKey;
  private final boolean hasDeletionVector;
  private final boolean smallFile;
  private final boolean undersizedFile;
  private final boolean highDeleteRatio;

  private PaimonFileCandidate(
      BinaryRow partition,
      @Nullable DataFileMeta file,
      String fileName,
      @Nullable Identifier hydrationIdentifier,
      long fileSize,
      long rowCount,
      String dvGroupKey,
      boolean hasDeletionVector,
      boolean smallFile,
      boolean undersizedFile,
      boolean highDeleteRatio) {
    this.partition = partition;
    this.file = file;
    this.fileName = Objects.requireNonNull(fileName, "fileName");
    this.hydrationIdentifier = hydrationIdentifier;
    this.fileSize = fileSize;
    this.rowCount = rowCount;
    this.dvGroupKey = dvGroupKey;
    this.hasDeletionVector = hasDeletionVector;
    this.smallFile = smallFile;
    this.undersizedFile = undersizedFile;
    this.highDeleteRatio = highDeleteRatio;
  }

  static PaimonFileCandidate from(
      BinaryRow partition,
      DataFileMeta file,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    return create(
        partition,
        file,
        file.fileName(),
        null,
        file.fileSize(),
        file.rowCount(),
        file.deleteRowCount().orElse(null),
        context,
        deletionFile,
        dvGroupKey);
  }

  static PaimonFileCandidate fromScalar(
      BinaryRow partition,
      DataFileMeta file,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    return create(
        partition,
        null,
        file.fileName(),
        null,
        file.fileSize(),
        file.rowCount(),
        file.deleteRowCount().orElse(null),
        context,
        deletionFile,
        dvGroupKey);
  }

  static PaimonFileCandidate fromFact(
      BinaryRow partition, PlannerFile fact, PaimonPlanContext context) {
    return create(
        partition,
        fact.file(),
        fact.fileName(),
        fact.hydrationIdentifier(),
        fact.fileSize(),
        fact.rowCount(),
        fact.deleteRowCount(),
        context,
        fact.deletionFile(),
        fact.dvGroupKey());
  }

  private static PaimonFileCandidate create(
      BinaryRow partition,
      @Nullable DataFileMeta file,
      String fileName,
      @Nullable Identifier hydrationIdentifier,
      long fileSize,
      long rowCount,
      @Nullable Long deleteRowCount,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    boolean small = fileSize < context.smallFileBoundary();
    boolean undersized = fileSize >= context.smallFileBoundary() && fileSize < context.targetSize();
    boolean highDelete = isHighDeleteRatio(rowCount, deleteRowCount, deletionFile, context);
    String groupKey =
        deletionFile == null ? null : dvGroupKey == null ? deletionFile.path() : dvGroupKey;
    return new PaimonFileCandidate(
        partition,
        file,
        fileName,
        hydrationIdentifier,
        fileSize,
        rowCount,
        groupKey,
        deletionFile != null,
        small,
        undersized,
        highDelete);
  }

  static boolean isProblemFile(
      DataFileMeta file, PaimonPlanContext context, @Nullable DeletionFile deletionFile) {
    long size = file.fileSize();
    if (size < context.smallFileBoundary() || size < context.targetSize()) {
      return true;
    }
    return isHighDeleteRatio(
        file.rowCount(), file.deleteRowCount().orElse(null), deletionFile, context);
  }

  private static boolean isHighDeleteRatio(
      long rowCount,
      @Nullable Long deleteRowCount,
      @Nullable DeletionFile deletionFile,
      PaimonPlanContext context) {
    if (deletionFile != null) {
      Long cardinality = deletionFile.cardinality();
      return cardinality == null || cardinality > rowCount * context.deleteRatioThreshold();
    }
    return deleteRowCount != null && deleteRowCount > rowCount * context.deleteRatioThreshold();
  }

  PaimonFileCandidate withFile(DataFileMeta hydratedFile) {
    Objects.requireNonNull(hydratedFile, "hydratedFile");
    return new PaimonFileCandidate(
        partition,
        hydratedFile,
        hydratedFile.fileName(),
        null,
        hydratedFile.fileSize(),
        hydratedFile.rowCount(),
        dvGroupKey,
        hasDeletionVector,
        smallFile,
        undersizedFile,
        highDeleteRatio);
  }

  BinaryRow partition() {
    return partition.copy();
  }

  @Nullable
  DataFileMeta file() {
    return file;
  }

  String fileName() {
    return fileName;
  }

  Identifier hydrationIdentifier() {
    return Objects.requireNonNull(hydrationIdentifier, "Missing identity for scalar planner fact");
  }

  long fileSize() {
    return fileSize;
  }

  long rowCount() {
    return rowCount;
  }

  @Nullable
  String dvGroupKey() {
    return dvGroupKey;
  }

  boolean hasDeletionVector() {
    return hasDeletionVector;
  }

  boolean isSmallFile() {
    return smallFile;
  }

  boolean isUndersizedFile() {
    return undersizedFile;
  }

  boolean isHighDeleteRatio() {
    return highDeleteRatio;
  }

  boolean isProblemFile() {
    return smallFile || undersizedFile || highDeleteRatio;
  }
}
