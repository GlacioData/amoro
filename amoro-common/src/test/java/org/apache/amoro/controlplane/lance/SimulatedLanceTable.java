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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.table.TableIdentifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Test dataset with file-backed vector fragments and versioned manifest history. */
public final class SimulatedLanceTable implements AmoroTable<SimulatedLanceTable> {
  private final TableIdentifier id;
  private final Path directory;
  private final Map<Long, Manifest> history = new LinkedHashMap<>();
  private Manifest current;

  public SimulatedLanceTable(TableIdentifier id, Path directory, int... rowsPerFragment)
      throws IOException {
    this.id = id;
    this.directory = Files.createDirectories(directory);
    List<Path> fragments = new ArrayList<>();
    int rowId = 0;
    for (int count : rowsPerFragment) {
      List<String> rows = new ArrayList<>();
      for (int row = 0; row < count; row++) {
        rows.add(rowId + "," + (rowId % 31) + "," + (-rowId % 17));
        rowId++;
      }
      fragments.add(
          Files.write(directory.resolve("f" + fragments.size()), rows, StandardCharsets.UTF_8));
    }
    publish(0, fragments, null, null);
  }

  public synchronized Manifest manifest() {
    return current;
  }

  public synchronized TableVersionStamp version() {
    return TableVersionStamp.singleDomain(current.version, current.commitTime());
  }

  public synchronized void publish(
      long baseVersion, List<Path> fragments, Path index, UUID transaction) throws IOException {
    if (current != null && current.version != baseVersion) {
      throw new IllegalStateException("Stale manifest " + baseVersion);
    }
    long version = baseVersion + 1;
    Path manifestFile = directory.resolve("manifest-" + version);
    List<String> contents = new ArrayList<>();
    contents.add(transaction == null ? "-" : transaction.toString());
    fragments.forEach(fragment -> contents.add(fragment.toString()));
    if (index != null) {
      contents.add(index.toString());
    }
    Files.write(manifestFile, contents, StandardCharsets.UTF_8);
    current = new Manifest(version, fragments, index, manifestFile);
    history.put(version, current);
  }

  public synchronized boolean hasTransaction(UUID transaction) throws IOException {
    for (Manifest manifest : history.values()) {
      List<String> contents = Files.readAllLines(manifest.file, StandardCharsets.UTF_8);
      if (contents.isEmpty()) {
        throw new IOException("Empty manifest " + manifest.file);
      }
      if (transaction.toString().equals(contents.get(0))) {
        return true;
      }
    }
    return false;
  }

  public synchronized boolean hasHistory() {
    return history.size() > 1;
  }

  public synchronized void expireBefore(long pinnedFloor) throws IOException {
    java.util.Iterator<Manifest> manifests = history.values().iterator();
    while (manifests.hasNext()) {
      Manifest manifest = manifests.next();
      if (manifest != current && manifest.commitTime() < pinnedFloor) {
        Files.delete(manifest.file);
        manifests.remove();
      }
    }
  }

  public synchronized void reclaimUnreferencedFragments() throws IOException {
    try (java.nio.file.DirectoryStream<Path> files = Files.newDirectoryStream(directory, "f*")) {
      for (Path file : files) {
        if (history.values().stream().noneMatch(manifest -> manifest.fragments.contains(file))) {
          Files.delete(file);
        }
      }
    }
  }

  public static List<String> readRows(List<Path> fragments) throws IOException {
    List<String> rows = new ArrayList<>();
    for (Path fragment : fragments) {
      rows.addAll(Files.readAllLines(fragment, StandardCharsets.UTF_8));
    }
    return rows;
  }

  @Override
  public TableIdentifier id() {
    return id;
  }

  @Override
  public TableFormat format() {
    return TableFormat.register(FormatLifecyclePlugin.LANCE_FORMAT_NAME);
  }

  @Override
  public Map<String, String> properties() {
    return Collections.emptyMap();
  }

  @Override
  public SimulatedLanceTable originalTable() {
    return this;
  }

  @Override
  public TableSnapshot currentSnapshot() {
    return manifest();
  }

  public static final class Manifest implements TableSnapshot {
    public final long version;
    public final List<Path> fragments;
    public final Path index;
    public final Path file;

    private Manifest(long version, List<Path> fragments, Path index, Path file) {
      this.version = version;
      this.fragments = Collections.unmodifiableList(new ArrayList<>(fragments));
      this.index = index;
      this.file = file;
    }

    @Override
    public long watermark() {
      return -1;
    }

    @Override
    public long commitTime() {
      return version;
    }

    @Override
    public String id() {
      return Long.toString(version);
    }

    @Override
    public String operation() {
      return index != null ? "INDEX" : version == 1 ? "APPEND" : "COMPACT";
    }

    @Override
    public long schemaId() {
      return 1;
    }
  }
}
