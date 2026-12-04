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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;

class TestPaimonFullReconciliationOutputConverter {
  private static final String COLUMN = "reconciliation_output";
  private final PaimonFullReconciliationOutputConverter converter =
      new PaimonFullReconciliationOutputConverter();

  @Test
  void preservesReadableEvidenceAlongsideUnreadablePkOutput() throws SQLException {
    ResultSet corrupt = successRow(PaimonPrimaryKeyCompactionExecutorFactory.class);
    when(corrupt.getBytes(COLUMN)).thenReturn(new byte[] {1, 2, 3});
    assertNull(converter.getResult(corrupt, COLUMN));

    ResultSet valid = successRow(PaimonPrimaryKeyCompactionExecutorFactory.class);
    when(valid.getBytes(COLUMN))
        .thenReturn(OptimizingPayloadCodec.encode(PaimonPrimaryKeyCompactionOutput.staleFull()));
    PaimonPrimaryKeyCompactionOutput output =
        (PaimonPrimaryKeyCompactionOutput) converter.getResult(valid, COLUMN);
    assertEquals(
        PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE, output.getSkipReason());
  }

  @Test
  void databaseReadFailurePropagatesForRecoveryRetry() throws SQLException {
    ResultSet row = successRow(PaimonPrimaryKeyCompactionExecutorFactory.class);
    SQLException unavailable =
        new SQLException("connection interrupted while reading output", "08006");
    when(row.getBytes(COLUMN)).thenThrow(unavailable);
    assertSame(
        unavailable, assertThrows(SQLException.class, () -> converter.getResult(row, COLUMN)));
  }

  @Test
  void otherTaskTypesRetainStrictOutputDecoding() throws SQLException {
    ResultSet row = successRow(PaimonCompactionExecutorFactory.class);
    when(row.getBytes(COLUMN)).thenReturn(new byte[] {1, 2, 3});
    assertThrows(OptimizingPayloadException.class, () -> converter.getResult(row, COLUMN));
  }

  private static ResultSet successRow(Class<?> factory) throws SQLException {
    ResultSet row = mock(ResultSet.class);
    when(row.getString("status")).thenReturn("SUCCESS");
    when(row.getString("properties"))
        .thenReturn(
            "{\""
                + TaskProperties.TASK_EXECUTOR_FACTORY_IMPL
                + "\":\""
                + factory.getName()
                + "\"}");
    return row;
  }
}
