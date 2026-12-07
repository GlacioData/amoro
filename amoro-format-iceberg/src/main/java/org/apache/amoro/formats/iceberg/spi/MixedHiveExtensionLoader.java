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

package org.apache.amoro.formats.iceberg.spi;

import org.apache.amoro.TableRuntime;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.table.MixedTable;
import org.apache.iceberg.DataFile;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.function.BiConsumer;

/** Discovers and dispatches to the registered {@link MixedHiveExtension}, if present. */
public final class MixedHiveExtensionLoader {

  private MixedHiveExtensionLoader() {}

  /** Returns the registered {@link MixedHiveExtension}, or empty if Mixed-Hive is absent. */
  public static Optional<MixedHiveExtension> find() {
    ServiceLoader<MixedHiveExtension> loader = ServiceLoader.load(MixedHiveExtension.class);
    Iterator<MixedHiveExtension> iterator = loader.iterator();
    if (!iterator.hasNext()) {
      return Optional.empty();
    }
    MixedHiveExtension extension = iterator.next();
    if (iterator.hasNext()) {
      throw new IllegalStateException("Multiple MixedHiveExtension implementations registered");
    }
    return Optional.of(extension);
  }

  /** Returns the registered {@link MixedHiveExtension}, failing fast if absent. */
  public static MixedHiveExtension require() {
    return find()
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Mixed-Hive operation requested without MixedHiveExtension on classpath"));
  }

  public static Set<String> getHiveLocations(MixedTable table) {
    return find().map(ext -> ext.getHiveLocations(table)).orElse(Collections.emptySet());
  }

  @Nullable
  public static List<DataFile> moveFilesToHiveIfNeeded(
      MixedTable table, Collection<RewriteStageTask> tasks, boolean moveFileToHive) {
    if (!moveFileToHive) {
      return null;
    }
    return require().moveFilesToHiveIfNeeded(table, tasks, true);
  }

  public static void configureHiveCommitProperties(
      MixedTable table, boolean moveFileToHive, BiConsumer<String, String> propertySetter) {
    find()
        .ifPresent(ext -> ext.configureHiveCommitProperties(table, moveFileToHive, propertySetter));
  }

  public static Optional<TableProcess> triggerHiveCommitSync(
      TableRuntime tableRuntime, ExecuteEngine localEngine) {
    return find().flatMap(ext -> ext.triggerHiveCommitSync(tableRuntime, localEngine));
  }

  public static TableProcess recoverHiveCommitSync(
      TableRuntime tableRuntime, ExecuteEngine localEngine) {
    return require().recoverHiveCommitSync(tableRuntime, localEngine);
  }

  public static boolean isHiveTable(MixedTable table) {
    return table != null && find().map(ext -> ext.isHiveTable(table)).orElse(false);
  }

  public static void syncHiveMetadataIdempotently(MixedTable table) {
    find().ifPresent(ext -> ext.syncHiveMetadataIdempotently(table));
  }
}
