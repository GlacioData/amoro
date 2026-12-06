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

package org.apache.amoro.server.controlplane;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DerbyPersistence;

import java.util.Collections;
import java.util.function.Consumer;
import java.util.function.Function;

public final class ControlPlaneDerbyFixture extends PersistentBase {
  private static final Database DATABASE = new Database();

  public static void clearAll() {
    DATABASE.clear();
  }

  public ServerTableIdentifier createTable(String name, long epoch) {
    return createTable(name, TableFormat.ICEBERG, epoch);
  }

  public ServerTableIdentifier createTable(String name, TableFormat format, long epoch) {
    ServerTableIdentifier id = ServerTableIdentifier.of("catalog", "database", name, format);
    write(TableMetaMapper.class, mapper -> mapper.insertTable(id));
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id.getId());
    meta.setGroupName("group");
    meta.setStatusCode(700);
    meta.setShardEpoch(epoch);
    write(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
    return id;
  }

  public AmoroTable<?> table(ServerTableIdentifier id) {
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.id()).thenReturn(id.getIdentifier());
    return table;
  }

  public void createRunningProcess(long tableId, long processId) {
    write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcessWithActionClass(
                tableId,
                processId,
                "",
                ProcessStatus.RUNNING,
                "MAJOR",
                "committing",
                "AMORO",
                0,
                System.currentTimeMillis(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                "REWRITE_DATA"));
  }

  public TableProcessMeta process(long processId) {
    return read(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
  }

  public void transaction(Runnable action) {
    doAsTransaction(action);
  }

  public <M> void write(Class<M> mapper, Consumer<M> write) {
    doAs(mapper, write);
  }

  public <M, T> T read(Class<M> mapper, Function<M, T> read) {
    return getAs(mapper, read);
  }

  private static final class Database extends DerbyPersistence {
    void clear() {
      after();
    }
  }
}
