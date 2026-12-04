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

import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.ResultSet;
import java.sql.SQLException;

/** Restores any available PK task output for sealed, read-only FULL reconciliation. */
public class PaimonFullReconciliationOutputConverter extends Object2ByteArrayConvert<Object> {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonFullReconciliationOutputConverter.class);

  @Override
  public Object getResult(ResultSet rs, String columnName) throws SQLException {
    String factory = TaskDescriptorRecoveryTypes.readFactoryImpl(rs);
    if (!PaimonPrimaryKeyCompactionExecutorFactory.class.getName().equals(factory)) {
      return super.getResult(rs, columnName);
    }
    if (!TaskRuntime.Status.SUCCESS.name().equals(rs.getString("status"))) {
      return null;
    }
    String issue;
    try {
      Object output = super.getResult(rs, columnName);
      if (output == null || output instanceof PaimonPrimaryKeyCompactionOutput) {
        return output;
      }
      issue = "unexpected output type " + output.getClass().getName();
    } catch (OptimizingPayloadException failure) {
      issue = failure.getReason().name();
    }
    LOG.warn(
        "Paimon FULL output unavailable for read-only reconciliation: processId={} taskId={} reason={}",
        rs.getLong("process_id"),
        rs.getInt("task_id"),
        issue);
    return null;
  }
}
