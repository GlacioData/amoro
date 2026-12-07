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

package org.apache.amoro.formats.lance;

import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.OptimizingExecutor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Pure Java {@link OptimizingExecutor} handling {@link TableActionClass#REWRITE_DATA} fragment
 * compaction and {@link TableActionClass#BUILD_INDEX} vector-index materialization for Lance.
 */
public final class LanceCompactionExecutor implements OptimizingExecutor<LanceCompactionOutput> {

  private static final long serialVersionUID = 1L;

  private final LanceCompactionInput input;

  public LanceCompactionExecutor(LanceCompactionInput input) {
    this.input = Objects.requireNonNull(input, "input must not be null");
  }

  @Override
  public LanceCompactionOutput execute() {
    TableActionClass actionClass = input.getActionClass();
    try {
      if (actionClass == TableActionClass.REWRITE_DATA) {
        return executeRewrite();
      }
      if (actionClass == TableActionClass.BUILD_INDEX) {
        return executeBuildIndex();
      }
      return new LanceCompactionOutput(
          input.getVersion(), actionClass, Collections.emptyList(), null, 0, 0L, 0L);
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed executing Lance action " + actionClass + " at version " + input.getVersion(), e);
    }
  }

  private LanceCompactionOutput executeRewrite() throws IOException {
    List<Path> sourceFragments = LanceTable.toPaths(input.getFragmentPaths());
    List<String> rows = LanceTable.readRows(sourceFragments);
    Path target =
        Paths.get(Objects.requireNonNull(input.getOutputTargetPath(), "outputTargetPath"));
    if (target.getParent() != null) {
      Files.createDirectories(target.getParent());
    }
    Files.write(target, rows, StandardCharsets.UTF_8);
    long bytes = Files.size(target);
    return new LanceCompactionOutput(
        input.getVersion(),
        TableActionClass.REWRITE_DATA,
        Collections.singletonList(target.toString()),
        null,
        1,
        bytes,
        rows.size());
  }

  private LanceCompactionOutput executeBuildIndex() throws IOException {
    List<Path> sourceFragments = LanceTable.toPaths(input.getFragmentPaths());
    List<String> rows = LanceTable.readRows(sourceFragments);
    rows.replaceAll(row -> row.substring(0, row.indexOf(',')));
    rows.add(0, "IVF_PQ@" + input.getVersion());
    Path target =
        Paths.get(Objects.requireNonNull(input.getOutputTargetPath(), "outputTargetPath"));
    if (target.getParent() != null) {
      Files.createDirectories(target.getParent());
    }
    Files.write(target, rows, StandardCharsets.UTF_8);
    long bytes = Files.size(target);
    return new LanceCompactionOutput(
        input.getVersion(),
        TableActionClass.BUILD_INDEX,
        input.getFragmentPaths(),
        target.toString(),
        1,
        bytes,
        rows.size());
  }
}
