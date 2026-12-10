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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.table.TableIdentifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * File-backed {@link AmoroTable} representation of a Lance dataset with immutable data fragments,
 * versioned manifests, vector index attachment, and transaction-UUID publication tracking.
 *
 * <p>Deliberately free of heavyweight native/JNI binaries so control-plane plugins compile and
 * validate Lance lifecycle semantics across all platforms.
 */
public final class LanceTable implements AmoroTable<LanceTable> {

  private static final String MANIFEST_PREFIX = "manifest-";
  private static final String INDEX_LINE_PREFIX = "INDEX:";
  private static final String COMMITS_DIR = ".commits";

  public static final TableFormat LANCE_FORMAT =
      TableFormat.register(FormatLifecyclePlugin.LANCE_FORMAT_NAME);

  private final TableIdentifier id;
  private final Path directory;
  private final Map<Long, Manifest> history = new LinkedHashMap<>();
  private Manifest current;

  /**
   * Opens an existing persisted Lance dataset under {@code directory}, reloading all retained
   * manifests and durable commit receipts, or initializes an empty dataset if none exist.
   */
  public LanceTable(TableIdentifier id, Path directory) throws IOException {
    this.id = Objects.requireNonNull(id, "tableIdentifier must not be null");
    this.directory = Files.createDirectories(normalizeDirectory(directory));
    if (!reloadExistingManifests()) {
      publish(0L, Collections.emptyList(), null, null);
    }
  }

  /** Creates a Lance dataset initialized with one fragment per entry in {@code rowsPerFragment}. */
  public LanceTable(TableIdentifier id, Path directory, int... rowsPerFragment) throws IOException {
    this.id = Objects.requireNonNull(id, "tableIdentifier must not be null");
    this.directory = Files.createDirectories(normalizeDirectory(directory));
    List<Path> fragments = new ArrayList<>();
    int rowId = 0;
    for (int count : rowsPerFragment) {
      List<String> rows = new ArrayList<>(Math.max(0, count));
      for (int row = 0; row < count; row++) {
        rows.add(rowId + "," + (rowId % 31) + "," + (-rowId % 17));
        rowId++;
      }
      fragments.add(
          Files.write(
              this.directory.resolve("f" + fragments.size()).toAbsolutePath().normalize(),
              rows,
              StandardCharsets.UTF_8));
    }
    publish(0L, fragments, null, null);
  }

  /** Reopens a previously persisted Lance dataset from {@code directory}, failing if absent. */
  public static LanceTable open(TableIdentifier id, Path directory) throws IOException {
    Objects.requireNonNull(id, "tableIdentifier must not be null");
    Path normalizedDir = normalizeDirectory(directory);
    if (!Files.isDirectory(normalizedDir)) {
      throw new IOException("Lance dataset directory does not exist: " + normalizedDir);
    }
    LanceTable reopened = new LanceTable(id, normalizedDir, false);
    if (!reopened.reloadExistingManifests()) {
      throw new IOException("No persisted manifests found in Lance directory: " + normalizedDir);
    }
    return reopened;
  }

  private LanceTable(TableIdentifier id, Path directory, boolean unusedMarker) {
    this.id = id;
    this.directory = normalizeDirectory(directory);
  }

  private synchronized boolean reloadExistingManifests() throws IOException {
    history.clear();
    current = null;
    List<Manifest> discovered = new ArrayList<>();
    try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, MANIFEST_PREFIX + "*")) {
      for (Path manifestFile : files) {
        Path normalizedManifest = manifestFile.toAbsolutePath().normalize();
        String fileName = normalizedManifest.getFileName().toString();
        if (fileName.endsWith(".tmp")) {
          continue;
        }
        long version;
        try {
          version = Long.parseLong(fileName.substring(MANIFEST_PREFIX.length()));
        } catch (NumberFormatException ignored) {
          continue;
        }
        List<String> contents = Files.readAllLines(normalizedManifest, StandardCharsets.UTF_8);
        if (contents.isEmpty()) {
          throw new IOException("Empty manifest " + normalizedManifest);
        }
        List<Path> fragments = new ArrayList<>();
        Path indexPath = null;
        for (int i = 1; i < contents.size(); i++) {
          String line = contents.get(i);
          if (line.startsWith(INDEX_LINE_PREFIX)) {
            indexPath = resolveManifestEntry(line.substring(INDEX_LINE_PREFIX.length()));
          } else if (!line.isEmpty()) {
            fragments.add(resolveManifestEntry(line));
          }
        }
        discovered.add(new Manifest(version, fragments, indexPath, normalizedManifest));
      }
    }
    if (discovered.isEmpty()) {
      return false;
    }
    discovered.sort(Comparator.comparingLong(Manifest::version));
    for (Manifest manifest : discovered) {
      history.put(manifest.version(), manifest);
      current = manifest;
    }
    return true;
  }

  public Path directory() {
    return directory;
  }

  public synchronized Manifest manifest() {
    return current;
  }

  public synchronized TableVersionStamp version() {
    return TableVersionStamp.singleDomain(current.version(), current.commitTime());
  }

  public synchronized boolean hasHistory() {
    return history.size() > 1;
  }

  public synchronized boolean hasUnreferencedFragments() throws IOException {
    return !listUnreferencedFragments().isEmpty();
  }

  /** Atomically publishes a new manifest version fenced on {@code baseVersion}. */
  public synchronized Manifest publish(
      long baseVersion, List<Path> fragments, Path indexPath, UUID transactionId)
      throws IOException {
    try {
      return publishForOptimizing(baseVersion, fragments, indexPath, transactionId);
    } catch (ManifestPreparationException rejected) {
      throw (RuntimeException) rejected.getCause();
    }
  }

  synchronized Manifest publishForOptimizing(
      long baseVersion, List<Path> fragments, Path indexPath, UUID transactionId)
      throws IOException {
    long version = baseVersion + 1L;
    Path manifestFile;
    List<Path> normalizedFragments;
    Path normalizedIndex;
    List<String> contents = new ArrayList<>();
    try {
      if (current != null && current.version() != baseVersion) {
        throw new IllegalStateException(
            "Stale manifest base version " + baseVersion + ", current is " + current.version());
      }
      manifestFile = directory.resolve(MANIFEST_PREFIX + version).toAbsolutePath().normalize();
      normalizedFragments = resolveInputPaths(fragments);
      normalizedIndex = resolveInputPath(indexPath);
      contents.add(transactionId == null ? "-" : transactionId.toString());
      for (Path fragment : normalizedFragments) {
        contents.add(encodeManifestPath(fragment));
      }
      if (normalizedIndex != null) {
        contents.add(INDEX_LINE_PREFIX + encodeManifestPath(normalizedIndex));
      }
    } catch (IllegalStateException | IllegalArgumentException rejected) {
      throw new ManifestPreparationException(rejected);
    }
    writeAtomically(manifestFile, contents);
    if (transactionId != null) {
      TableActionClass publishAction =
          normalizedIndex != null ? TableActionClass.BUILD_INDEX : TableActionClass.REWRITE_DATA;
      recordCommitTransaction(transactionId, publishAction, version);
    }
    current = new Manifest(version, normalizedFragments, normalizedIndex, manifestFile);
    history.put(version, current);
    return current;
  }

  /** Carries validation failures from before the first manifest write. */
  static final class ManifestPreparationException extends IllegalStateException {
    private ManifestPreparationException(RuntimeException cause) {
      super(cause.getMessage(), cause);
    }
  }

  /** Checks persisted manifest files and durable commit receipts for {@code transactionId}. */
  public synchronized boolean hasTransaction(UUID transactionId) throws IOException {
    Objects.requireNonNull(transactionId, "transactionId must not be null");
    boolean matchedInHistory = false;
    for (Manifest manifest : history.values()) {
      List<String> contents = Files.readAllLines(manifest.manifestFile(), StandardCharsets.UTF_8);
      if (contents.isEmpty()) {
        throw new IOException("Empty manifest " + manifest.manifestFile());
      }
      if (transactionId.toString().equals(contents.get(0))) {
        matchedInHistory = true;
      }
    }
    Path commitMarker =
        directory
            .resolve(COMMITS_DIR)
            .resolve(transactionId.toString())
            .toAbsolutePath()
            .normalize();
    if (Files.exists(commitMarker)) {
      validateCommitReceipt(commitMarker, transactionId);
      return true;
    }
    return matchedInHistory;
  }

  /** Expires historical manifests strictly below {@code pinnedFloor} while preserving current. */
  public synchronized int expireBefore(long pinnedFloor) throws IOException {
    return expireBefore(pinnedFloor, null);
  }

  /**
   * Expires historical manifests strictly below {@code pinnedFloor}, durably persisting commit
   * receipts for both this expiration and any pruned historical manifests BEFORE deleting manifest
   * files so crashes never lose publication evidence.
   */
  public synchronized int expireBefore(long pinnedFloor, UUID transactionId) throws IOException {
    List<Manifest> toExpire = new ArrayList<>();
    for (Manifest manifest : history.values()) {
      if (manifest != current && manifest.commitTime() < pinnedFloor) {
        toExpire.add(manifest);
      }
    }
    // Preserve transaction receipts of historical manifests and this expiration BEFORE deletion.
    for (Manifest expiredManifest : toExpire) {
      UUID manifestTxId = readManifestTransactionId(expiredManifest);
      if (manifestTxId != null) {
        TableActionClass actionClass =
            expiredManifest.indexPath() != null
                ? TableActionClass.BUILD_INDEX
                : TableActionClass.REWRITE_DATA;
        recordCommitTransaction(manifestTxId, actionClass, expiredManifest.version());
      }
    }
    recordCommitTransaction(transactionId, TableActionClass.EXPIRE_VERSIONS, toExpire.size());
    for (Manifest expiredManifest : toExpire) {
      Files.deleteIfExists(expiredManifest.manifestFile());
      history.remove(expiredManifest.version());
    }
    return toExpire.size();
  }

  /** Deletes fragment files unreferenced by any retained manifest version. */
  public synchronized int reclaimUnreferencedFragments() throws IOException {
    return reclaimUnreferencedFragments(null);
  }

  /**
   * Deletes fragment files unreferenced by any retained manifest version, durably persisting the
   * commit receipt BEFORE deleting unreferenced files.
   */
  public synchronized int reclaimUnreferencedFragments(UUID transactionId) throws IOException {
    List<Path> unreferenced = listUnreferencedFragments();
    // Write-before-delete: fragment deletion is idempotent, receipt must survive crashes.
    recordCommitTransaction(transactionId, TableActionClass.RECLAIM_STORAGE, unreferenced.size());
    int deleted = 0;
    for (Path file : unreferenced) {
      if (Files.deleteIfExists(file)) {
        deleted++;
      }
    }
    return deleted;
  }

  private List<Path> listUnreferencedFragments() throws IOException {
    List<Path> unreferenced = new ArrayList<>();
    try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "f*")) {
      for (Path file : files) {
        Path normalized = file.toAbsolutePath().normalize();
        if (history.values().stream()
            .noneMatch(manifest -> manifest.fragments().contains(normalized))) {
          unreferenced.add(normalized);
        }
      }
    }
    return unreferenced;
  }

  private UUID readManifestTransactionId(Manifest manifest) throws IOException {
    if (!Files.exists(manifest.manifestFile())) {
      return null;
    }
    List<String> contents = Files.readAllLines(manifest.manifestFile(), StandardCharsets.UTF_8);
    if (contents.isEmpty()) {
      throw new IOException("Empty manifest " + manifest.manifestFile());
    }
    String rawTx = contents.get(0);
    if ("-".equals(rawTx) || rawTx.trim().isEmpty()) {
      return null;
    }
    try {
      return UUID.fromString(rawTx.trim());
    } catch (IllegalArgumentException invalid) {
      throw new IOException("Corrupt manifest transaction header in " + manifest.manifestFile());
    }
  }

  private void recordCommitTransaction(UUID transactionId, TableActionClass actionClass, long value)
      throws IOException {
    if (transactionId == null) {
      return;
    }
    Path commitsDir =
        Files.createDirectories(directory.resolve(COMMITS_DIR).toAbsolutePath().normalize());
    Path marker = commitsDir.resolve(transactionId.toString());
    writeAtomically(
        marker, Collections.singletonList(transactionId + ":" + actionClass.name() + ":" + value));
  }

  private void validateCommitReceipt(Path commitMarker, UUID transactionId) throws IOException {
    List<String> lines = Files.readAllLines(commitMarker, StandardCharsets.UTF_8);
    if (lines.isEmpty()) {
      throw new IOException("Empty commit receipt " + commitMarker);
    }
    String[] parts = lines.get(0).split(":", -1);
    if (parts.length != 3 || !transactionId.toString().equals(parts[0])) {
      throw new IOException("Corrupt commit receipt " + commitMarker);
    }
    TableActionClass actionClass;
    long recordedValue;
    try {
      actionClass = TableActionClass.valueOf(parts[1]);
      recordedValue = Long.parseLong(parts[2]);
    } catch (IllegalArgumentException e) {
      throw new IOException("Malformed commit receipt metadata in " + commitMarker, e);
    }
    if (recordedValue < 0L) {
      throw new IOException("Negative commit receipt counter in " + commitMarker);
    }
    if ((actionClass == TableActionClass.REWRITE_DATA
            || actionClass == TableActionClass.BUILD_INDEX)
        && (current == null || recordedValue > current.version())) {
      throw new IOException(
          "Commit receipt version "
              + recordedValue
              + " exceeds current dataset version "
              + (current == null ? "none" : Long.toString(current.version())));
    }
  }

  private static Path normalizeDirectory(Path directory) {
    return Objects.requireNonNull(directory, "dir must not be null").toAbsolutePath().normalize();
  }

  private Path resolveManifestEntry(String rawPath) {
    Path parsed = Paths.get(rawPath);
    return parsed.isAbsolute()
        ? parsed.normalize()
        : directory.resolve(parsed).toAbsolutePath().normalize();
  }

  private List<Path> resolveInputPaths(List<Path> paths) {
    if (paths == null || paths.isEmpty()) {
      return Collections.emptyList();
    }
    List<Path> normalized = new ArrayList<>(paths.size());
    for (Path path : paths) {
      normalized.add(resolveInputPath(path));
    }
    return normalized;
  }

  private Path resolveInputPath(Path path) {
    if (path == null) {
      return null;
    }
    if (path.isAbsolute()) {
      return path.normalize();
    }
    Path fromDir = directory.resolve(path).toAbsolutePath().normalize();
    Path fromCwd = path.toAbsolutePath().normalize();
    if (fromCwd.startsWith(directory) && !fromDir.equals(fromCwd)) {
      return fromCwd;
    }
    if (!Files.exists(fromDir) && Files.exists(fromCwd)) {
      return fromCwd;
    }
    return fromDir;
  }

  private String encodeManifestPath(Path normalizedPath) {
    if (normalizedPath.startsWith(directory)) {
      return directory.relativize(normalizedPath).toString();
    }
    return normalizedPath.toString();
  }

  private static void writeAtomically(Path target, List<String> lines) throws IOException {
    Path parent = target.getParent();
    Path temp = Files.createTempFile(parent, target.getFileName().toString() + ".", ".tmp");
    try {
      Files.write(temp, lines, StandardCharsets.UTF_8);
      try {
        Files.move(
            temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (AtomicMoveNotSupportedException fallback) {
        Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
      }
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  public static List<String> readRows(List<Path> fragments) throws IOException {
    List<String> rows = new ArrayList<>();
    for (Path fragment : fragments) {
      rows.addAll(Files.readAllLines(fragment, StandardCharsets.UTF_8));
    }
    return rows;
  }

  public static long totalBytes(List<Path> fragments) throws IOException {
    long total = 0L;
    for (Path fragment : fragments) {
      if (Files.exists(fragment)) {
        total += Files.size(fragment);
      }
    }
    return total;
  }

  public static List<Path> toPaths(List<String> paths) {
    List<Path> resolved = new ArrayList<>(paths.size());
    for (String path : paths) {
      resolved.add(Paths.get(path));
    }
    return resolved;
  }

  @Override
  public TableIdentifier id() {
    return id;
  }

  @Override
  public TableFormat format() {
    return LANCE_FORMAT;
  }

  @Override
  public Map<String, String> properties() {
    return Collections.emptyMap();
  }

  @Override
  public LanceTable originalTable() {
    return this;
  }

  @Override
  public TableSnapshot currentSnapshot() {
    return manifest();
  }

  /** Immutable snapshot descriptor corresponding to a single Lance manifest version. */
  public static final class Manifest implements TableSnapshot {

    private final long version;
    private final List<Path> fragments;
    private final Path indexPath;
    private final Path manifestFile;

    private Manifest(long version, List<Path> fragments, Path indexPath, Path manifestFile) {
      this.version = version;
      this.fragments = Collections.unmodifiableList(new ArrayList<>(fragments));
      this.indexPath = indexPath;
      this.manifestFile = manifestFile;
    }

    public long version() {
      return version;
    }

    public List<Path> fragments() {
      return fragments;
    }

    public Path indexPath() {
      return indexPath;
    }

    public Path manifestFile() {
      return manifestFile;
    }

    @Override
    public long watermark() {
      return -1L;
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
      if (indexPath != null) {
        return "INDEX";
      }
      return version == 1L ? "APPEND" : "COMPACT";
    }

    @Override
    public long schemaId() {
      return 1L;
    }
  }
}
