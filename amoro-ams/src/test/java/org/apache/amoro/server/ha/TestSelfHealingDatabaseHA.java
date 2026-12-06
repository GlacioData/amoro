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

package org.apache.amoro.server.ha;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.BucketAssignMapper;
import org.apache.amoro.server.persistence.mapper.HaLeaseMapper;
import org.apache.amoro.server.table.DerbyPersistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

class TestSelfHealingDatabaseHA extends PersistentBase {
  private final Database database = new Database();

  @AfterEach
  void clearDatabase() {
    database.clear();
  }

  @Test
  void reacquiresAfterExpiryAndFencesLeadershipOnlyWrites() {
    DataBaseHighAvailabilityContainer first = container("first");
    DataBaseHighAvailabilityContainer second = container("second");
    try {
      first.heartbeat();
      assertTrue(first.hasLeadership());
      expireLease();
      AtomicBoolean ran = new AtomicBoolean();
      first.runIfLeaseOwned(() -> ran.set(true));
      assertFalse(ran.get());

      first.heartbeat();
      assertFalse(first.hasLeadership());
      first.heartbeat();
      assertTrue(first.hasLeadership());

      second.heartbeat();
      assertFalse(second.hasLeadership());
      first.runIfLeaseOwned(() -> ran.set(true));
      assertTrue(ran.get());
    } finally {
      first.close();
      second.close();
    }
  }

  @Test
  void demotedNodeStillRefreshesHeartbeatAndDisappearsOnClose() {
    DataBaseHighAvailabilityContainer first = container("first");
    DataBaseHighAvailabilityContainer second = container("second");
    try {
      first.heartbeat();
      expireLease();
      second.heartbeat();
      assertTrue(second.hasLeadership());

      first.heartbeat();
      assertFalse(first.hasLeadership());
      for (int i = 0; i < 2; i++) {
        doAs(
            BucketAssignMapper.class,
            mapper -> mapper.updateNodeHeartbeat("pr05-ha", nodeKey(first), 0L));
        first.heartbeat();
        assertTrue(second.getAliveNodes().contains(first.getOptimizingServiceServerInfo()));
      }
      first.close();
      first.heartbeat();
      assertNull(
          getAs(
              BucketAssignMapper.class, mapper -> mapper.selectByNode("pr05-ha", nodeKey(first))));
      assertEquals(1, second.getAliveNodes().size());
    } finally {
      first.close();
      second.close();
    }
  }

  private void expireLease() {
    doAs(
        HaLeaseMapper.class,
        mapper -> {
          String owner = mapper.selectLease("pr05-ha", "AMS").getNodeId();
          mapper.releaseLease("pr05-ha", "AMS", owner, 0L);
        });
  }

  private String nodeKey(DataBaseHighAvailabilityContainer container) {
    return container.getOptimizingServiceServerInfo().getHost()
        + ":"
        + container.getOptimizingServiceServerInfo().getThriftBindPort();
  }

  private DataBaseHighAvailabilityContainer container(String host) {
    Configurations configuration = new Configurations();
    configuration.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    configuration.set(AmoroManagementConf.HA_CLUSTER_NAME, "pr05-ha");
    configuration.set(AmoroManagementConf.SERVER_EXPOSE_HOST, host);
    configuration.set(AmoroManagementConf.HA_LEASE_TTL, Duration.ofSeconds(60));
    return new DataBaseHighAvailabilityContainer(
        configuration, mock(ScheduledExecutorService.class));
  }

  private static class Database extends DerbyPersistence {
    void clear() {
      after();
    }
  }
}
