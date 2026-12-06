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

package org.apache.amoro.server.persistence;

import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.session.TransactionIsolationLevel;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;

import java.sql.SQLException;

/** Independent one-connection pool against the test suite's Derby database. */
public final class SingleConnectionDerby extends PersistentBase implements AutoCloseable {
  private final BasicDataSource pool = new BasicDataSource();
  private final SqlSessionFactory sessions;

  public SingleConnectionDerby() {
    new DerbyPersistence();
    BasicDataSource existing =
        (BasicDataSource)
            SqlSessionFactoryProvider.getInstance()
                .get()
                .getConfiguration()
                .getEnvironment()
                .getDataSource();
    pool.setDriverClassName(existing.getDriverClassName());
    pool.setUrl(existing.getUrl());
    pool.setMaxTotal(1);
    pool.setMaxWaitMillis(300);
    Configuration configuration =
        new Configuration(new Environment("single", new JdbcTransactionFactory(), pool));
    configuration.setDatabaseId("derby");
    configuration.addMapper(TableRuntimeMapper.class);
    sessions = new SqlSessionFactoryBuilder().build(configuration);
  }

  @Override
  public NestedSqlSession beginSession() {
    return NestedSqlSession.openSession(
        () -> sessions.openSession(TransactionIsolationLevel.READ_COMMITTED));
  }

  public int runtimeCount() {
    return getAs(TableRuntimeMapper.class, mapper -> mapper.selectAllRuntimes().size());
  }

  public void transaction(Runnable action) {
    doAsTransaction(action);
  }

  @Override
  public void close() throws SQLException {
    pool.close();
  }
}
