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

import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.commons.pool2.impl.BaseObjectPoolConfig;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;

import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

/** Factory to help create data source */
public class DataSourceFactory {
  private static final Logger LOG = LoggerFactory.getLogger(DataSourceFactory.class);
  private static final String DERBY_INIT_SQL_SCRIPT = "derby/ams-derby-init.sql";
  private static final String MYSQL_INIT_SQL_SCRIPT = "mysql/ams-mysql-init.sql";
  private static final String POSTGRES_INIT_SQL_SCRIPT = "postgres/ams-postgres-init.sql";

  public static DataSource createDataSource(Configurations config) {
    AmsDataSource dataSource = new AmsDataSource();
    dataSource.setUrl(config.getString(AmoroManagementConf.DB_CONNECTION_URL));
    dataSource.setDriverClassName(config.getString(AmoroManagementConf.DB_DRIVER_CLASS_NAME));
    String dbType = config.getString(AmoroManagementConf.DB_TYPE);
    if (AmoroManagementConf.DB_TYPE_MYSQL.equals(dbType)
        || AmoroManagementConf.DB_TYPE_POSTGRES.equals(dbType)) {
      dataSource.setUsername(config.getString(AmoroManagementConf.DB_USER_NAME));
      dataSource.setPassword(config.getString(AmoroManagementConf.DB_PASSWORD));
    }
    if (AmoroManagementConf.DB_TYPE_MYSQL.equals(dbType)) {
      MySqlConnectionPolicy.validate(
          dataSource.getUrl(), dataSource.getUsername(), dataSource.getPassword());
    }
    dataSource.setDefaultAutoCommit(false);
    dataSource.setAutoCommitOnReturn(false);
    dataSource.setRollbackOnReturn(true);
    dataSource.setValidationQueryTimeout(2);
    dataSource.setFastFailValidation(true);
    int maxIdle = config.getInteger(AmoroManagementConf.DB_CONNECT_MAX_IDLE);
    dataSource.setMaxTotal(config.getInteger(AmoroManagementConf.DB_CONNECT_MAX_TOTAL));
    dataSource.setMaxIdle(maxIdle);
    dataSource.setMinIdle(0);
    dataSource.setMaxWaitMillis(config.getLong(AmoroManagementConf.DB_CONNECT_MAX_WAIT_MILLIS));
    dataSource.setLogAbandoned(true);
    dataSource.setRemoveAbandonedOnBorrow(true);
    dataSource.setRemoveAbandonedTimeout(60);
    // Per Apache Commons DBCP2 BasicDataSource configuration docs
    // (https://commons.apache.org/proper/commons-dbcp/configuration.html), validate idle
    // connections asynchronously via JDBC Connection.isValid(validationQueryTimeout) instead of
    // paying a synchronous round-trip on every borrow.
    dataSource.setTestOnBorrow(false);
    dataSource.setTestWhileIdle(true);
    dataSource.setTimeBetweenEvictionRunsMillis(30_000L);
    dataSource.setMinEvictableIdleTimeMillis(60_000L);
    dataSource.setNumTestsPerEvictionRun(Math.max(3, maxIdle));
    dataSource.setTestOnReturn(BaseObjectPoolConfig.DEFAULT_TEST_ON_RETURN);
    dataSource.setSoftMinEvictableIdleTimeMillis(
        BaseObjectPoolConfig.DEFAULT_SOFT_MIN_EVICTABLE_IDLE_TIME.toMillis());
    dataSource.setLifo(BaseObjectPoolConfig.DEFAULT_LIFO);
    createTablesIfNeed(dataSource, config);
    return dataSource;
  }

  /** create tables for database */
  private static void createTablesIfNeed(DataSource ds, Configurations config) {
    boolean initSchema = config.getBoolean(AmoroManagementConf.DB_AUTO_CREATE_TABLES);
    if (!initSchema) {
      LOG.info("Skip auto create tables due to configuration");
      return;
    }
    String dbTypeConfig = config.getString(AmoroManagementConf.DB_TYPE);
    String query = "";
    LOG.info("Start create tables, database type:{}", dbTypeConfig);

    try (Connection connection = ds.getConnection();
        Statement statement = connection.createStatement()) {
      if (AmoroManagementConf.DB_TYPE_DERBY.equals(dbTypeConfig)) {
        query = "SELECT 1 FROM SYS.SYSTABLES WHERE TABLENAME = 'CATALOG_METADATA'";
      } else if (AmoroManagementConf.DB_TYPE_MYSQL.equals(dbTypeConfig)) {
        query =
            String.format(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = '%s' AND table_name = '%s'",
                connection.getCatalog(), "catalog_metadata");
      } else if (AmoroManagementConf.DB_TYPE_POSTGRES.equals(dbTypeConfig)) {
        query =
            String.format(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = '%s'",
                "current_schema()", "catalog_metadata");
      }
      LOG.info("Start check table creation, using query: {}", query);
      try (ResultSet rs = statement.executeQuery(query)) {
        if (!rs.next()) {
          Path script = Paths.get(getInitSqlScriptPath(dbTypeConfig));
          LOG.info("Table not exists, start run create tables script file:{}", script);
          ScriptRunner runner = new ScriptRunner(connection);
          runner.runScript(
              new InputStreamReader(Files.newInputStream(script), StandardCharsets.UTF_8));
          LOG.info("Tables are created successfully");
        } else {
          LOG.info("Tables are created, skip auto create tables.");
        }
      }
    } catch (Exception e) {
      throw new IllegalStateException("Create tables failed", e);
    }
  }

  private static URI getInitSqlScriptPath(String type) throws URISyntaxException {
    String scriptPath = null;
    if (type.equals(AmoroManagementConf.DB_TYPE_MYSQL)) {
      scriptPath = MYSQL_INIT_SQL_SCRIPT;
    } else if (type.equals(AmoroManagementConf.DB_TYPE_DERBY)) {
      scriptPath = DERBY_INIT_SQL_SCRIPT;
    } else if (type.equals(AmoroManagementConf.DB_TYPE_POSTGRES)) {
      scriptPath = POSTGRES_INIT_SQL_SCRIPT;
    }
    URL scriptUrl = ClassLoader.getSystemResource(scriptPath);
    if (scriptUrl == null) {
      throw new IllegalStateException("Cannot find init sql script:" + scriptPath);
    }
    return scriptUrl.toURI();
  }
}
