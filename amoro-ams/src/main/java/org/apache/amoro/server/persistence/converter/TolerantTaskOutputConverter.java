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

package org.apache.amoro.server.persistence.converter;

import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Capability-driven task output converter that tolerates missing or corrupted task outputs as
 * {@code null} when the task executor's {@link TaskRecoveryCodec#isTolerantReadOnlyOutput()}
 * permits read-only reconciliation without per-task payload evidence.
 */
public class TolerantTaskOutputConverter extends Object2ByteArrayConvert<Object> {

  private static final Logger LOG = LoggerFactory.getLogger(TolerantTaskOutputConverter.class);

  private final TaskRecoveryRegistry registry;

  public TolerantTaskOutputConverter() {
    this(TaskRecoveryRegistry.instance());
  }

  TolerantTaskOutputConverter(TaskRecoveryRegistry registry) {
    this.registry = registry;
  }

  @Override
  public Object getResult(ResultSet rs, String columnName) throws SQLException {
    return readWithTolerance(rs, () -> super.getResult(rs, columnName));
  }

  @Override
  public Object getResult(ResultSet rs, int columnIndex) throws SQLException {
    return readWithTolerance(rs, () -> super.getResult(rs, columnIndex));
  }

  private Object readWithTolerance(ResultSet rs, ResultSupplier reader) throws SQLException {
    String factory = TaskRecoveryRegistry.readFactoryImpl(rs);
    TaskRecoveryCodec codec = registry.findCodec(factory).orElse(null);
    if (codec == null || !codec.isTolerantReadOnlyOutput()) {
      return reader.read();
    }
    if (!TaskRuntime.Status.SUCCESS.name().equals(rs.getString("status"))) {
      return null;
    }
    String issue;
    try {
      Object output = reader.read();
      if (output == null || codec.outputClass().isInstance(output)) {
        return output;
      }
      issue = "unexpected output type " + output.getClass().getName();
    } catch (OptimizingPayloadException failure) {
      issue = failure.getReason().name();
    }
    LOG.warn(
        "Task output unavailable for tolerant read-only reconciliation: factory={} processId={} taskId={} reason={}",
        factory,
        rs.getLong("process_id"),
        rs.getInt("task_id"),
        issue);
    return null;
  }

  @FunctionalInterface
  private interface ResultSupplier {
    Object read() throws SQLException;
  }
}
