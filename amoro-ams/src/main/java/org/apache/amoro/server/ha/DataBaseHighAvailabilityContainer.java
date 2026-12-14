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

import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.DBBucketAssignStore;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.persistence.BucketAssignmentMeta;
import org.apache.amoro.server.persistence.HaLeaseMeta;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.BucketAssignMapper;
import org.apache.amoro.server.persistence.mapper.HaLeaseMapper;
import org.apache.amoro.utils.JacksonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * High availability (HA) container backed by a Database lease (RDBMS lock).
 *
 * <p>Each heartbeat registers node liveness and acquires or renews a versioned lease using the
 * database clock. A node that loses its lease can compete again on the next tick.
 */
public class DataBaseHighAvailabilityContainer extends PersistentBase
    implements HighAvailabilityContainer {
  private static final Logger LOG =
      LoggerFactory.getLogger(DataBaseHighAvailabilityContainer.class);
  private static final String AMS_SERVICE = "AMS";
  private static final String TABLE_SERVICE = "TABLE_SERVICE";
  private static final String OPTIMIZING_SERVICE = "OPTIMIZING_SERVICE";

  private final Configurations serviceConfig;
  private final ScheduledExecutorService executor;
  private final AtomicBoolean isLeader = new AtomicBoolean(false);
  private boolean closed;

  private volatile CountDownLatch followerLatch;
  private final ThreadLocal<CountDownLatch> awaitedLeadership = new ThreadLocal<>();

  private final Lock leaderLock = new ReentrantLock();
  private final Condition leaderCondition = leaderLock.newCondition();

  private final String clusterName;
  private final long heartbeatIntervalSeconds;
  private final long ttlSeconds;

  private final String nodeId;
  private final String nodeIp;
  private final AmsServerInfo tableServiceServerInfo;
  private final AmsServerInfo optimizingServiceServerInfo;

  /** Local lease version (optimistic lock). Null means not acquired yet. */
  private volatile Integer leaseVersion = null;

  public DataBaseHighAvailabilityContainer(Configurations serviceConfig) {
    this(serviceConfig, Executors.newSingleThreadScheduledExecutor());
  }

  DataBaseHighAvailabilityContainer(
      Configurations serviceConfig, ScheduledExecutorService executor) {
    this.serviceConfig = serviceConfig;
    this.clusterName = serviceConfig.getString(AmoroManagementConf.HA_CLUSTER_NAME);

    // Read heartbeat interval and lease TTL from common settings (Duration), expressed in seconds
    this.heartbeatIntervalSeconds =
        serviceConfig.get(AmoroManagementConf.HA_HEARTBEAT_INTERVAL).getSeconds();
    this.ttlSeconds = serviceConfig.get(AmoroManagementConf.HA_LEASE_TTL).getSeconds();

    this.nodeIp = serviceConfig.getString(AmoroManagementConf.SERVER_EXPOSE_HOST);
    int tableThriftPort =
        serviceConfig.getInteger(AmoroManagementConf.TABLE_SERVICE_THRIFT_BIND_PORT);
    int optimizingThriftPort =
        serviceConfig.getInteger(AmoroManagementConf.OPTIMIZING_SERVICE_THRIFT_BIND_PORT);
    int restPort = serviceConfig.getInteger(AmoroManagementConf.HTTP_SERVER_PORT);

    // Build a unique node ID (IP + optimizing port + random suffix) to distinguish multi-instance
    // on the same host
    this.nodeId = nodeIp + ":" + optimizingThriftPort + ":" + UUID.randomUUID();

    this.tableServiceServerInfo = buildServerInfo(nodeIp, tableThriftPort, restPort);
    this.optimizingServiceServerInfo = buildServerInfo(nodeIp, optimizingThriftPort, restPort);

    this.executor = executor;
    // Heartbeat similar to AnalogousZkClient: fixed-rate renewal with initial acquire attempt
    this.executor.scheduleAtFixedRate(
        this::heartbeat, 5, Math.max(1, heartbeatIntervalSeconds), TimeUnit.SECONDS);
  }

  /** Blocks until leadership is acquired and server info is written for both services. */
  @Override
  public void waitLeaderShip() throws InterruptedException {
    LOG.info("Waiting to become the leader of AMS (Database lease)");
    leaderLock.lock();
    try {
      while (!isLeader.get()) {
        leaderCondition.await();
      }
      awaitedLeadership.set(followerLatch);
    } finally {
      leaderLock.unlock();
    }
    LOG.info("Became the leader of AMS (Database lease)");
  }

  /** Blocks until the follower latch is counted down (leadership lost or demoted). */
  @Override
  public void waitFollowerShip() throws InterruptedException {
    LOG.info("Waiting to become the follower of AMS (Database lease)");
    CountDownLatch latch = awaitedLeadership.get();
    awaitedLeadership.remove();
    if (latch == null) {
      latch = followerLatch;
    }
    if (latch != null) {
      latch.await();
    }
    LOG.info("Became the follower of AMS (Database lease)");
  }

  @Override
  public synchronized void registerAndElect() throws Exception {
    boolean isMasterSlaveMode =
        serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE);
    if (closed || !isMasterSlaveMode) {
      LOG.debug("Master-slave mode is not enabled, skip node registration");
      return;
    }
    // Register this node in bucket_assignments so that all nodes can be discovered via
    // getAliveNodes(). ha_lease has PK (cluster_name, service_name) and cannot store multiple
    // nodes for the same service, so we use the per-node bucket_assignments table instead.
    upsertNodeHeartbeat();
    LOG.info(
        "Registered AMS node to bucket_assignments: nodeKey={}, optimizingService={}",
        getNodeKey(),
        optimizingServiceServerInfo);
  }

  /** Returns nodeKey used as the bucket_assignments row identifier: host:optimizingPort. */
  private String getNodeKey() {
    return optimizingServiceServerInfo.getHost()
        + ":"
        + optimizingServiceServerInfo.getThriftBindPort();
  }

  /**
   * Upsert this node's heartbeat row into bucket_assignments. Only updates node_heartbeat_ts (and
   * server_info_json on first insert); never touches assignments_json so the leader's assignments
   * are preserved.
   */
  private void upsertNodeHeartbeat() {
    long now = dbNow();
    String nodeKey = getNodeKey();
    String serverInfoJson = JacksonUtil.toJSONString(optimizingServiceServerInfo);
    try {
      int updated =
          updateAs(
                  BucketAssignMapper.class,
                  mapper -> mapper.updateNodeHeartbeat(clusterName, nodeKey, now))
              .intValue();
      if (updated == 0) {
        // First registration: insert a new row with empty assignments
        doAsIgnoreError(
            BucketAssignMapper.class,
            mapper ->
                mapper.insert(
                    new BucketAssignmentMeta(
                        clusterName, nodeKey, serverInfoJson, "[]", now, now)));
      }
    } catch (Exception e) {
      LOG.error("Failed to upsert node heartbeat for nodeKey={}", nodeKey, e);
      throw new RuntimeException("Failed to register node in bucket_assignments", e);
    }
  }

  @Override
  public boolean hasLeadership() {
    return isLeader.get();
  }

  @Override
  public AmsServerInfo getTableServiceServerInfo() {
    return tableServiceServerInfo;
  }

  @Override
  public AmsServerInfo getOptimizingServiceServerInfo() {
    return optimizingServiceServerInfo;
  }

  public long getLeaseTtlMillis() {
    return TimeUnit.SECONDS.toMillis(ttlSeconds);
  }

  /** The leadership lease is shared. Only the owning node refreshes this heartbeat. */
  public OwnerLivenessProbe ownerLivenessProbe() {
    return new DBBucketAssignStore(clusterName, getLeaseTtlMillis(), getNodeKey());
  }

  /** Closes the heartbeat executor safely and removes this node's registration row. */
  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    closed = true;
    executor.shutdown();
    onLeaderLost();
    // Every open container heartbeats, including in single-leader mode.
    try {
      String nodeKey = getNodeKey();
      doAs(BucketAssignMapper.class, mapper -> mapper.deleteByNode(clusterName, nodeKey));
      LOG.info("Unregistered AMS node from bucket_assignments: nodeKey={}", nodeKey);
    } catch (Exception e) {
      LOG.warn("Failed to unregister node from bucket_assignments on close", e);
    }
  }

  /** Serializes a leadership-only write with lease acquisition on other nodes. */
  public void runIfLeaseOwned(Runnable operation) {
    if (!hasLeadership()) {
      return;
    }
    doAs(
        HaLeaseMapper.class,
        mapper -> {
          HaLeaseMeta lease = mapper.lockLease(clusterName, AMS_SERVICE);
          if (lease != null
              && nodeId.equals(lease.getNodeId())
              && lease.getLeaseExpireTs() > mapper.selectCurrentDbTimeMillis()) {
            operation.run();
          }
        });
  }

  private long dbNow() {
    return getAs(HaLeaseMapper.class, HaLeaseMapper::selectCurrentDbTimeMillis);
  }

  synchronized void heartbeat() {
    if (closed) {
      return;
    }
    try {
      try {
        upsertNodeHeartbeat();
      } catch (Exception e) {
        LOG.warn("Failed to refresh node heartbeat in bucket_assignments", e);
      }

      if (isLeader.get()) {
        if (!tryRenewLease()) {
          onLeaderLost();
        }
      } else if (tryAcquireLease()) {
        onLeaderGained(dbNow());
      }
    } catch (Exception e) {
      if (isLeader.get()) {
        onLeaderLost();
      }
      LOG.warn("Database HA heartbeat failed", e);
    }
  }

  private boolean tryAcquireLease() {
    HaLeaseMeta previous =
        getAs(HaLeaseMapper.class, mapper -> mapper.selectLease(clusterName, AMS_SERVICE));
    if (previous == null) {
      long now = dbNow();
      // Another candidate can create the expired placeholder first.
      doAsIgnoreError(
          HaLeaseMapper.class,
          mapper ->
              mapper.insertIfAbsent(
                  new HaLeaseMeta(clusterName, AMS_SERVICE, nodeId, nodeIp, "", 0L, 0, now)));
    }

    long version =
        updateAs(
            HaLeaseMapper.class,
            mapper -> {
              HaLeaseMeta lease = mapper.lockLease(clusterName, AMS_SERVICE);
              if (lease == null) {
                return -1;
              }
              long now = mapper.selectCurrentDbTimeMillis();
              int updated =
                  mapper.acquireLease(
                      clusterName,
                      AMS_SERVICE,
                      nodeId,
                      nodeIp,
                      JacksonUtil.toJSONString(tableServiceServerInfo),
                      now + getLeaseTtlMillis(),
                      now);
              return updated == 1 ? lease.getVersion() + 1 : -1;
            });
    if (version < 0) {
      return false;
    }
    leaseVersion = Math.toIntExact(version);
    return true;
  }

  private boolean tryRenewLease() {
    long affected =
        updateAs(
            HaLeaseMapper.class,
            mapper -> {
              mapper.lockLease(clusterName, AMS_SERVICE);
              long now = mapper.selectCurrentDbTimeMillis();
              return mapper.renewLease(
                  clusterName, AMS_SERVICE, nodeId, leaseVersion, now + getLeaseTtlMillis(), now);
            });
    if (affected == 1) {
      leaseVersion++;
      return true;
    }
    return false;
  }

  private void onLeaderGained(long now) {
    followerLatch = new CountDownLatch(1);
    isLeader.set(true);

    // Equivalent to AnalogousZkClient.signalAll()
    leaderLock.lock();
    try {
      leaderCondition.signalAll();
    } finally {
      leaderLock.unlock();
    }

    // Persist server info for TABLE_SERVICE and OPTIMIZING_SERVICE on leadership
    String tableInfoJson = JacksonUtil.toJSONString(tableServiceServerInfo);
    String optimizingInfoJson = JacksonUtil.toJSONString(optimizingServiceServerInfo);

    doAsIgnoreError(
        HaLeaseMapper.class,
        mapper -> {
          int u1 =
              mapper.updateServerInfo(
                  clusterName, TABLE_SERVICE, nodeId, nodeIp, tableInfoJson, now);
          if (u1 == 0) {
            mapper.insertServerInfoIfAbsent(
                clusterName, TABLE_SERVICE, nodeId, nodeIp, tableInfoJson, now);
          }
        });
    doAsIgnoreError(
        HaLeaseMapper.class,
        mapper -> {
          int u2 =
              mapper.updateServerInfo(
                  clusterName, OPTIMIZING_SERVICE, nodeId, nodeIp, optimizingInfoJson, now);
          if (u2 == 0) {
            mapper.insertServerInfoIfAbsent(
                clusterName, OPTIMIZING_SERVICE, nodeId, nodeIp, optimizingInfoJson, now);
          }
        });

    LOG.info(
        "Current node become leader, tableService={}, optimizingService={}",
        tableServiceServerInfo,
        optimizingServiceServerInfo);
  }

  private void onLeaderLost() {
    LOG.info(
        "Current node as leader is disconnected or lost the lease, cluster={}, nodeId={}",
        clusterName,
        nodeId);
    isLeader.set(false);
    leaseVersion = null;
    if (followerLatch != null) {
      followerLatch.countDown();
    }
  }

  @Override
  public List<AmsServerInfo> getAliveNodes() {
    List<AmsServerInfo> aliveNodes = new ArrayList<>();
    if (!isLeader.get()) {
      LOG.warn("Only leader node can get alive nodes list");
      return aliveNodes;
    }
    // Read alive nodes from bucket_assignments keyed by node_heartbeat_ts. ha_lease has
    // PK (cluster_name, service_name) which only allows one row per service and cannot
    // represent multiple AMS nodes. bucket_assignments has PK (cluster_name, node_key) and
    // stores one row per node; node_heartbeat_ts is updated exclusively by the owning node
    // so the leader's refreshLastUpdateTime calls cannot mask a dead node's staleness.
    try {
      long cutoff = dbNow() - getLeaseTtlMillis();
      List<BucketAssignmentMeta> rows =
          getAs(BucketAssignMapper.class, mapper -> mapper.selectAllByCluster(clusterName));
      for (BucketAssignmentMeta meta : rows) {
        Long heartbeatTs = meta.getNodeHeartbeatTs();
        if (heartbeatTs == null || heartbeatTs < cutoff) {
          LOG.debug(
              "Skipping stale node key={}, node_heartbeat_ts={}", meta.getNodeKey(), heartbeatTs);
          continue;
        }
        if (meta.getServerInfoJson() != null && !meta.getServerInfoJson().isEmpty()) {
          try {
            AmsServerInfo nodeInfo =
                JacksonUtil.parseObject(meta.getServerInfoJson(), AmsServerInfo.class);
            aliveNodes.add(nodeInfo);
          } catch (Exception e) {
            LOG.warn("Failed to parse server_info_json for node {}", meta.getNodeKey(), e);
          }
        }
      }
    } catch (Exception e) {
      LOG.error("Failed to get alive nodes from bucket_assignments", e);
      throw new RuntimeException("Failed to get alive nodes", e);
    }
    return aliveNodes;
  }

  private AmsServerInfo buildServerInfo(String host, int thriftBindPort, int restBindPort) {
    AmsServerInfo amsServerInfo = new AmsServerInfo();
    amsServerInfo.setHost(host);
    amsServerInfo.setRestBindPort(restBindPort);
    amsServerInfo.setThriftBindPort(thriftBindPort);
    return amsServerInfo;
  }
}
