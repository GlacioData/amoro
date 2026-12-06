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

package org.apache.amoro.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.TableSnapshot;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.DomainVersionedSnapshot;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.utils.JacksonUtil;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

/**
 * Unit tests for {@link CommitReceipt}, {@link VersionPin}, {@link TableVersionStamp}, and {@link
 * TableActionClass}.
 */
public class TestCommitReceiptAndVersionPin {

  @Test
  void publicMixedGettersWorkWhenAccessChecksCannotBeSuppressed() {
    TableSnapshot snapshot = new PublicMixedSnapshotStub();
    SecurityManager previous = System.getSecurityManager();
    SecurityManager restricted =
        new SecurityManager() {
          @Override
          public void checkPermission(java.security.Permission permission) {
            if (permission instanceof java.lang.reflect.ReflectPermission
                && "suppressAccessChecks".equals(permission.getName())) {
              for (Class<?> caller : getClassContext()) {
                if (caller
                    .getName()
                    .equals(TableVersionStamp.class.getName() + "$MixedSnapshotAccessor")) {
                  throw new SecurityException("Snapshot access must use public getters");
                }
              }
            }
            if (previous != null) {
              previous.checkPermission(permission);
            }
          }
        };
    TableVersionStamp stamp;
    System.setSecurityManager(restricted);
    try {
      stamp = TableVersionStamp.fromSnapshot(snapshot);
    } finally {
      System.setSecurityManager(previous);
    }
    assertEquals(51L, stamp.versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(123L, stamp.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
  }

  @Test
  public void testRejectsDuplicateNormalizedVersionDomains() {
    java.util.Map<String, Long> domains = new java.util.LinkedHashMap<>();
    domains.put("change", 10L);
    domains.put(" change ", 11L);
    assertThrows(IllegalArgumentException.class, () -> new TableVersionStamp(domains, 20L, null));
  }

  @Test
  public void testCommitReceiptBindingOwnershipAndStateTransitions() {
    CommitReceipt unbound = CommitReceipt.unbound();
    assertEquals(0L, unbound.getProcessId());
    assertEquals(0L, unbound.getShardEpoch());
    assertEquals(CommitReceipt.State.EMPTY, unbound.getState());
    assertNull(unbound.getCommitToken());
    assertFalse(unbound.isBound());
    assertFalse(unbound.isInFlight());
    assertFalse(unbound.isTerminal());

    // Unbound sentinel cannot skip explicit processId + shardEpoch + token binding
    assertThrows(IllegalStateException.class, () -> unbound.markInFlight("amoro-1", 100L));
    assertThrows(IllegalStateException.class, () -> unbound.markSealed(100L));
    assertThrows(IllegalStateException.class, () -> unbound.markSealed(101L, 7L, 100L));
    assertThrows(IllegalStateException.class, () -> unbound.markCommitted(100L));

    // Bound receipt rejects mismatched ownership or mismatched commitToken tampering
    CommitReceipt boundEmpty = CommitReceipt.empty(101L, 7L, 100L);
    assertTrue(boundEmpty.isBound());
    assertThrows(IllegalStateException.class, () -> boundEmpty.markInFlight("replacement", 200L));
    assertThrows(
        IllegalStateException.class, () -> boundEmpty.markInFlight(101L, 7L, "replacement", 200L));
    assertThrows(IllegalStateException.class, () -> boundEmpty.markSealed(102L, 8L, 200L));
    assertThrows(
        IllegalStateException.class, () -> boundEmpty.markSealed(102L, 7L, "amoro-102", 200L));
    assertThrows(
        IllegalStateException.class, () -> boundEmpty.markSealed(101L, 7L, "wrong-token", 200L));
    assertThrows(
        IllegalStateException.class, () -> boundEmpty.markInFlight(102L, 7L, "amoro-102", 200L));
    assertThrows(
        IllegalStateException.class, () -> boundEmpty.markInFlight(101L, 8L, "amoro-101", 200L));
    assertThrows(IllegalStateException.class, () -> boundEmpty.markCommitted(200L));

    // Valid: unbound -> IN_FLIGHT with shardEpoch == 0 allowed explicitly
    CommitReceipt inFlightEpoch0 = unbound.markInFlight(101L, 0L, "amoro-101", 1000L);
    assertEquals(CommitReceipt.State.IN_FLIGHT, inFlightEpoch0.getState());
    assertEquals(0L, inFlightEpoch0.getShardEpoch());
    assertEquals("amoro-101", inFlightEpoch0.getCommitToken());
    assertTrue(inFlightEpoch0.isInFlight());
    assertFalse(inFlightEpoch0.isTerminal());

    // Valid: bound EMPTY -> IN_FLIGHT (single-receipt overload)
    CommitReceipt inFlightBound = boundEmpty.markInFlight("amoro-101", 200L);
    assertEquals(CommitReceipt.State.IN_FLIGHT, inFlightBound.getState());
    assertEquals(101L, inFlightBound.getProcessId());
    assertEquals(7L, inFlightBound.getShardEpoch());

    // Valid: unbound -> SEALED requires explicit processId, shardEpoch, and non-blank token
    CommitReceipt sealedFromUnbound = unbound.markSealed(103L, 9L, "amoro-103", 300L);
    assertEquals(CommitReceipt.State.SEALED, sealedFromUnbound.getState());
    assertEquals("amoro-103", sealedFromUnbound.getCommitToken());
    assertTrue(sealedFromUnbound.isTerminal());

    // Valid: IN_FLIGHT -> COMMITTED (with ownership verification) and IN_FLIGHT -> SEALED
    assertThrows(IllegalStateException.class, () -> inFlightBound.markCommitted(102L, 7L, 500L));
    CommitReceipt committed = inFlightBound.markCommitted(101L, 7L, 2000L);
    assertEquals(CommitReceipt.State.COMMITTED, committed.getState());
    assertEquals(2000L, committed.getUpdatedAt());
    assertTrue(committed.isTerminal());

    CommitReceipt sealedFromInFlight = inFlightEpoch0.markSealed(101L, 0L, 2500L);
    assertEquals(CommitReceipt.State.SEALED, sealedFromInFlight.getState());
    assertTrue(sealedFromInFlight.isTerminal());

    // Invalid: terminal COMMITTED and SEALED reject all further transitions
    assertThrows(IllegalStateException.class, () -> committed.markInFlight("tok", 3000L));
    assertThrows(IllegalStateException.class, () -> committed.markInFlight(101L, 7L, "tok", 3000L));
    assertThrows(IllegalStateException.class, () -> committed.markCommitted(3000L));
    assertThrows(IllegalStateException.class, () -> committed.markSealed(3000L));
    assertThrows(
        IllegalStateException.class, () -> committed.markSealed(101L, 7L, "amoro-101", 3000L));

    assertThrows(IllegalStateException.class, () -> sealedFromInFlight.markInFlight("tok", 3000L));
    assertThrows(IllegalStateException.class, () -> sealedFromInFlight.markCommitted(3000L));
    assertThrows(IllegalStateException.class, () -> sealedFromInFlight.markSealed(3000L));

    // Constructor invariants: processId == 0 allowed ONLY for unbound EMPTY with null token
    assertThrows(
        IllegalArgumentException.class,
        () -> CommitReceipt.of(0L, 0L, CommitReceipt.State.IN_FLIGHT, "tok", 1L));
    assertThrows(
        IllegalArgumentException.class,
        () -> CommitReceipt.of(0L, 1L, CommitReceipt.State.EMPTY, null, 1L));
    assertThrows(
        IllegalArgumentException.class,
        () -> CommitReceipt.of(0L, 0L, CommitReceipt.State.EMPTY, "tok", 1L));
    assertThrows(
        IllegalArgumentException.class,
        () -> CommitReceipt.of(101L, 0L, CommitReceipt.State.IN_FLIGHT, "  ", 1L));
  }

  @Test
  public void testCommitReceiptAndVersionPinCanonicalJsonAndStrictValidation() throws Exception {
    CommitReceipt receipt =
        CommitReceipt.unbound().markInFlight(101L, 7L, "amoro-101", 1700000001234L);
    VersionPin pin =
        VersionPin.of(
            101L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.BASE_DOMAIN,
            882194123491234L,
            1700000000500L,
            1700000000999L);

    ObjectMapper mapper = new ObjectMapper();

    // Canonical field names match data-model.md (`updatedAt` / `pinnedAt`), string enum encoding
    String receiptJson = JacksonUtil.toJSONString(receipt);
    JsonNode receiptTree = mapper.readTree(receiptJson);
    assertEquals(101L, receiptTree.get("processId").asLong());
    assertEquals(7L, receiptTree.get("shardEpoch").asLong());
    assertEquals("IN_FLIGHT", receiptTree.get("state").asText());
    assertEquals("amoro-101", receiptTree.get("commitToken").asText());
    assertEquals(1700000001234L, receiptTree.get("updatedAt").asLong());
    assertFalse(receiptTree.has("updatedAtMillis"));
    assertFalse(receiptTree.has("terminal"));
    assertFalse(receiptTree.has("inFlight"));
    assertFalse(receiptTree.has("bound"));
    assertEquals(receipt, JacksonUtil.parseObject(receiptJson, CommitReceipt.class));

    // Unbound sentinel round-trip with commitToken: null
    String unboundJson = JacksonUtil.toJSONString(CommitReceipt.unbound());
    assertEquals(CommitReceipt.unbound(), mapper.readValue(unboundJson, CommitReceipt.class));

    String pinJson = JacksonUtil.toJSONString(pin);
    JsonNode pinTree = mapper.readTree(pinJson);
    assertEquals(101L, pinTree.get("processId").asLong());
    assertEquals("REWRITE_DATA", pinTree.get("actionClass").asText());
    assertEquals("base", pinTree.get("versionDomain").asText());
    assertEquals(882194123491234L, pinTree.get("pinnedVersionId").asLong());
    assertEquals(1700000000500L, pinTree.get("retentionOrderMillis").asLong());
    assertEquals(1700000000999L, pinTree.get("pinnedAt").asLong());
    assertFalse(pinTree.has("pinnedAtMillis"));
    assertEquals(pin, JacksonUtil.parseObject(pinJson, VersionPin.class));

    // StateKey round-trip
    StateKey<CommitReceipt> receiptKey =
        StateKey.stateKey("commit_receipt")
            .jsonType(CommitReceipt.class)
            .defaultValue(CommitReceipt.unbound())
            .withOptimisticConcurrency();
    assertEquals(receipt, receiptKey.deserialize(receiptKey.serialize(receipt)));

    StateKey<VersionPin> pinKey =
        StateKey.stateKey("version_pin")
            .jsonType(VersionPin.class)
            .defaultValue(VersionPin.of(1L, TableActionClass.REWRITE_DATA, 0L, 0L, 0L))
            .withOptimisticConcurrency();
    assertEquals(pin, pinKey.deserialize(pinKey.serialize(pin)));

    // Legacy field aliases (`updatedAtMillis`, `pinnedAtMillis`) & shardEpoch: 0 accepted
    CommitReceipt aliasedReceipt =
        mapper.readValue(
            "{\"processId\":5,\"shardEpoch\":0,\"state\":\"COMMITTED\","
                + "\"commitToken\":\"amoro-5\",\"updatedAtMillis\":777,\"extra\":\"ignored\"}",
            CommitReceipt.class);
    assertEquals(0L, aliasedReceipt.getShardEpoch());
    assertEquals(777L, aliasedReceipt.getUpdatedAt());

    VersionPin aliasedPin =
        mapper.readValue(
            "{\"processId\":5,\"actionClass\":\"BUILD_INDEX\",\"versionDomain\":\"default\","
                + "\"pinnedVersionId\":12,\"retentionOrderMillis\":1000,"
                + "\"pinnedAtMillis\":888}",
            VersionPin.class);
    assertEquals(888L, aliasedPin.getPinnedAt());

    // Strict rejection of corrupt / missing / null / blank / numeric-enum payloads
    String[] invalidReceiptPayloads = {
      // Missing processId / shardEpoch / updatedAt / commitToken
      "{\"shardEpoch\":0,\"state\":\"EMPTY\",\"commitToken\":null,\"updatedAt\":0}",
      "{\"processId\":1,\"state\":\"IN_FLIGHT\",\"commitToken\":\"amoro-1\",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":\"amoro-1\"}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"updatedAt\":1}",
      // Explicit nulls
      "{\"processId\":null,\"shardEpoch\":0,\"state\":\"EMPTY\",\"commitToken\":null,\"updatedAt\":0}",
      "{\"processId\":1,\"shardEpoch\":null,\"state\":\"IN_FLIGHT\",\"commitToken\":\"t\",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":null,\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":\"t\",\"updatedAt\":null}",
      // Numeric enum / lowercase enum / blank token / coerced string or decimal numbers
      "{\"processId\":1,\"shardEpoch\":0,\"state\":2,\"commitToken\":\"amoro-1\",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"in_flight\",\"commitToken\":\"amoro-1\",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":\"  \",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":123,\"updatedAt\":1}",
      "{\"processId\":\"1\",\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":\"amoro-1\",\"updatedAt\":1}",
      "{\"processId\":1,\"shardEpoch\":0,\"state\":\"IN_FLIGHT\",\"commitToken\":\"amoro-1\",\"updatedAt\":1.5}"
    };
    for (String badJson : invalidReceiptPayloads) {
      assertThrows(
          Exception.class,
          () -> mapper.readValue(badJson, CommitReceipt.class),
          "Expected rejection for CommitReceipt JSON: " + badJson);
    }

    String[] invalidPinPayloads = {
      // Missing fields / explicit nulls / numeric enum / invalid domain / coerced string or float
      "{\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":0,\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\" \","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":null,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":null,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":null}",
      "{\"processId\":0,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":\"1\",\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1,\"pinnedAt\":1}",
      "{\"processId\":1,\"actionClass\":\"REWRITE_DATA\",\"versionDomain\":\"default\","
          + "\"pinnedVersionId\":1,\"retentionOrderMillis\":1.5,\"pinnedAt\":1}"
    };
    for (String badJson : invalidPinPayloads) {
      assertThrows(
          Exception.class,
          () -> mapper.readValue(badJson, VersionPin.class),
          "Expected rejection for VersionPin JSON: " + badJson);
    }
  }

  @Test
  public void testTableVersionStampForIcebergRandomUuidsAndMixedCompositeSnapshots() {
    // Non-monotonic Iceberg snapshot chain 900 -> 100 -> 990 tracked via retentionOrderMillis
    TableVersionStamp s1 = TableVersionStamp.singleDomain(900L, 1000L);
    TableVersionStamp s2 = TableVersionStamp.singleDomain(100L, 2000L);
    assertEquals(900L, s1.versionOf(TableVersionStamp.DEFAULT_DOMAIN).get().longValue());
    assertEquals(100L, s2.versionOf(TableVersionStamp.DEFAULT_DOMAIN).get().longValue());
    assertFalse(s1.agreesWith(s2));

    // Dual-domain Mixed table tracks base and change domains independently
    TableVersionStamp mixed1 = TableVersionStamp.dualDomain(50L, 120L, 5000L);
    TableVersionStamp mixed2 = TableVersionStamp.dualDomain(50L, 121L, 6000L);
    assertEquals(50L, mixed1.versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(120L, mixed1.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
    assertFalse(mixed1.agreesWith(mixed2));

    // Composite MixedSnapshot.id() parses without NumberFormatException and detects change advance
    TableSnapshot composite1 = stubSnapshot("change_120_base_50", 5000L);
    TableSnapshot composite2 = stubSnapshot("change_121_base_50", 6000L);
    TableVersionStamp stamp1 = TableVersionStamp.fromSnapshot(composite1);
    TableVersionStamp stamp2 = TableVersionStamp.fromSnapshot(composite2);
    assertFalse(stamp1.isEmpty());
    assertEquals("change_120_base_50", stamp1.getVersionFingerprint());
    assertFalse(stamp1.agreesWith(stamp2));
    assertFalse(stamp1.equals(stamp2));

    // Fail-closed TableVersionStamp.agreesWith() algebra across heterogeneous or empty views
    TableVersionStamp single100 = TableVersionStamp.singleDomain(100L, 5000L);
    TableVersionStamp dual100And120 = TableVersionStamp.dualDomain(100L, 120L, 5000L);
    TableVersionStamp baseOnly100 = TableVersionStamp.dualDomain(100L, -1L, 5000L);
    TableVersionStamp fpOnly = TableVersionStamp.fingerprintOnly(5000L, "change_120_base_100");
    assertTrue(single100.agreesWith(baseOnly100));
    assertTrue(baseOnly100.agreesWith(single100));
    assertFalse(dual100And120.agreesWith(single100));
    assertFalse(single100.agreesWith(dual100And120));
    assertFalse(dual100And120.agreesWith(baseOnly100));
    assertFalse(fpOnly.agreesWith(dual100And120));
    assertFalse(dual100And120.agreesWith(fpOnly));
    assertFalse(dual100And120.agreesWith(TableVersionStamp.empty()));
    assertFalse(TableVersionStamp.empty().agreesWith(dual100And120));
    assertTrue(TableVersionStamp.empty().agreesWith(TableVersionStamp.empty()));

    // DomainVersionedSnapshot SPI & legacy MixedSnapshot-style getters unify dual-domain extraction
    DomainVersionedSnapshot explicitDual =
        new DomainVersionedSnapshot() {
          @Override
          public java.util.Map<String, Long> domainVersions() {
            java.util.Map<String, Long> map = new java.util.LinkedHashMap<>();
            map.put(TableVersionStamp.BASE_DOMAIN, 50L);
            map.put(TableVersionStamp.CHANGE_DOMAIN, 120L);
            return map;
          }

          @Override
          public long watermark() {
            return -1L;
          }

          @Override
          public long commitTime() {
            return 5000L;
          }

          @Override
          public String id() {
            return "120_50";
          }

          @Override
          public String operation() {
            return "append";
          }

          @Override
          public long schemaId() {
            return 1L;
          }
        };
    TableVersionStamp fromSpi = TableVersionStamp.fromSnapshot(explicitDual);
    assertEquals(50L, fromSpi.versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(120L, fromSpi.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
    assertEquals("120_50", fromSpi.getVersionFingerprint());

    TableSnapshot legacyMixed = stubMixedSnapshot("snap120_snap50", 5000L, 50L, 120L);
    TableVersionStamp fromMixed = TableVersionStamp.fromSnapshot(legacyMixed);
    assertEquals(50L, fromMixed.versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(120L, fromMixed.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
    assertEquals("snap120_snap50", fromMixed.getVersionFingerprint());
    assertTrue(fromMixed.agreesWith(TableVersionStamp.dualDomain(50L, 120L, 9999L)));
    assertFalse(fromMixed.agreesWith(TableVersionStamp.dualDomain(50L, 121L, 9999L)));

    TableSnapshot mixedChangeOnly = stubMixedSnapshot("snap120_null", 5000L, -1L, 120L);
    TableVersionStamp fromChangeOnly = TableVersionStamp.fromSnapshot(mixedChangeOnly);
    assertFalse(fromChangeOnly.versionOf(TableVersionStamp.BASE_DOMAIN).isPresent());
    assertEquals(120L, fromChangeOnly.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
  }

  @Test
  public void testTableActionClassBitMasksAndLaneSeparation() {
    Set<Integer> seenMasks = new HashSet<>();
    int combinedMask = 0;
    for (TableActionClass actionClass : TableActionClass.values()) {
      int mask = actionClass.bitMask();
      assertEquals(1, Integer.bitCount(mask), "Expected single-bit mask for " + actionClass);
      assertTrue(seenMasks.add(mask), "Duplicate bitMask for " + actionClass);
      assertEquals(0, combinedMask & mask, "Overlapping bitMask for " + actionClass);
      combinedMask |= mask;
      assertTrue(actionClass.matchesMask(mask));
      assertFalse(actionClass.matchesMask(0));
    }
    assertEquals(5, seenMasks.size());
    assertEquals(0b11111, combinedMask);

    assertTrue(TableActionClass.REWRITE_DATA.isOptimizingLane());
    assertTrue(TableActionClass.BUILD_INDEX.isOptimizingLane());
    assertFalse(TableActionClass.EXPIRE_VERSIONS.isOptimizingLane());
    assertFalse(TableActionClass.RECLAIM_STORAGE.isOptimizingLane());
    assertFalse(TableActionClass.SYNC_METADATA.isOptimizingLane());
  }

  @Test
  public void testCommitPublicationProbeUnsupportedDefault() {
    CommitPublicationProbe probe = CommitPublicationProbe.unsupported();
    assertSame(CommitPublicationProbe.UNSUPPORTED, probe);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.INDETERMINATE,
        probe.probe(null, CommitReceipt.unbound()));
  }

  private static TableSnapshot stubSnapshot(String id, long commitTime) {
    return new TableSnapshot() {
      @Override
      public long watermark() {
        return -1L;
      }

      @Override
      public long commitTime() {
        return commitTime;
      }

      @Override
      public String id() {
        return id;
      }

      @Override
      public String operation() {
        return "append";
      }

      @Override
      public long schemaId() {
        return 1L;
      }
    };
  }

  private static TableSnapshot stubMixedSnapshot(
      String id, long commitTime, long baseSnapshotId, long changeSnapshotId) {
    return new LegacyMixedSnapshotStub(id, commitTime, baseSnapshotId, changeSnapshotId);
  }

  public static final class PublicMixedSnapshotStub extends LegacyMixedSnapshotStub {
    public PublicMixedSnapshotStub() {
      super("snap123_snap51", 6000L, 51L, 123L);
    }

    @Override
    public long getBaseSnapshotId() {
      return super.getBaseSnapshotId();
    }

    @Override
    public long getChangeSnapshotId() {
      return super.getChangeSnapshotId();
    }
  }

  private static class LegacyMixedSnapshotStub implements TableSnapshot {
    private final String id;
    private final long commitTime;
    private final long baseSnapshotId;
    private final long changeSnapshotId;

    private LegacyMixedSnapshotStub(
        String id, long commitTime, long baseSnapshotId, long changeSnapshotId) {
      this.id = id;
      this.commitTime = commitTime;
      this.baseSnapshotId = baseSnapshotId;
      this.changeSnapshotId = changeSnapshotId;
    }

    @SuppressWarnings("unused")
    public long getBaseSnapshotId() {
      return baseSnapshotId;
    }

    @SuppressWarnings("unused")
    public long getChangeSnapshotId() {
      return changeSnapshotId;
    }

    @Override
    public long watermark() {
      return -1L;
    }

    @Override
    public long commitTime() {
      return commitTime;
    }

    @Override
    public String id() {
      return id;
    }

    @Override
    public String operation() {
      return "append";
    }

    @Override
    public long schemaId() {
      return 1L;
    }
  }
}
