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

package org.apache.amoro.server.dashboard.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.javalin.Javalin;
import io.javalin.http.HttpStatus;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.dashboard.DashboardServer;
import org.apache.amoro.server.dashboard.JavalinJsonMapper;
import org.apache.amoro.server.dashboard.ServerTableDescriptor;
import org.apache.amoro.server.dashboard.response.PageResult;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.table.descriptor.SnapshotDetailPage;
import org.apache.amoro.table.descriptor.SnapshotReadException;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.stream.Collectors;

class TestSnapshotHttpErrors {
  @Test
  void realHttpStatusesSurviveUgiAndWrappedCause() throws Exception {
    ServerTableDescriptor descriptor = mock(ServerTableDescriptor.class);
    TableController controller =
        new TableController(
            mock(CatalogManager.class), mock(TableManager.class), descriptor, new Configurations());
    String route = "/catalogs/{catalog}/dbs/{db}/tables/{table}/snapshots/{snapshotId}/detail";
    Javalin app =
        Javalin.create(c -> c.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper()))
            .get(route, controller::getSnapshotDetail)
            .start(0);
    try {
      SnapshotReadException.Reason[] reasons = SnapshotReadException.Reason.values();
      int[] statuses = {400, 404, 429, 503, 504, 500};
      for (int i = 0; i < reasons.length; i++) {
        SnapshotReadException.Reason reason = reasons[i];
        doAnswer(
                call ->
                    UserGroupInformation.createRemoteUser("snapshot-test")
                        .doAs(
                            (PrivilegedExceptionAction<Object>)
                                () -> {
                                  throw new RuntimeException(
                                      "Run with ugi request failed.",
                                      new SnapshotReadException(reason, "typed snapshot failure"));
                                }))
            .when(descriptor)
            .getSnapshotDetailResponse(
                any(), any(), any(), any(), any(), any(), anyBoolean(), any(), any());
        HttpURLConnection connection = request(app.port(), "?pageSize=25");
        assertEquals(statuses[i], connection.getResponseCode());
        try (BufferedReader body =
            new BufferedReader(
                new InputStreamReader(connection.getErrorStream(), StandardCharsets.UTF_8))) {
          assertTrue(body.lines().collect(Collectors.joining()).contains("typed snapshot failure"));
        } finally {
          connection.disconnect();
        }
      }
      HttpURLConnection bad = request(app.port(), "?pageSize=bad");
      assertEquals(400, bad.getResponseCode());
      bad.disconnect();
    } finally {
      app.stop();
    }
  }

  @Test
  void partitionAndFileRequestsMapOnlyAvailabilityErrorsToHttpStatuses() throws Exception {
    ServerTableDescriptor descriptor = mock(ServerTableDescriptor.class);
    TableController controller =
        new TableController(
            mock(CatalogManager.class), mock(TableManager.class), descriptor, new Configurations());
    DashboardServer dashboard = mock(DashboardServer.class, CALLS_REAL_METHODS);
    String path = "/catalogs/{catalog}/dbs/{db}/tables/{table}/partitions";
    Javalin app =
        Javalin.create(c -> c.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper()))
            .get(path, controller::getTablePartitions)
            .get(path + "/{partition}/files", controller::getPartitionFileListInfo)
            .exception(Exception.class, dashboard::handleException)
            .error(
                500,
                ctx ->
                    DashboardServer.handleHttpError(
                        ctx, HttpStatus.INTERNAL_SERVER_ERROR, "internal error!"))
            .start(0);
    try {
      assertBoundedResponses(
          app.port(),
          descriptor,
          new SnapshotReadException(SnapshotReadException.Reason.TIMEOUT, "budget exceeded"),
          504,
          504);
      assertBoundedResponses(
          app.port(),
          descriptor,
          new SnapshotReadException(SnapshotReadException.Reason.UNAVAILABLE, "scan interrupted"),
          503,
          503);
      assertBoundedResponses(
          app.port(), descriptor, new IllegalStateException("storage error"), 200, 500);
    } finally {
      app.stop();
    }
  }

  private static void assertBoundedResponses(
      int port, ServerTableDescriptor descriptor, RuntimeException failure, int status, int code)
      throws Exception {
    RuntimeException wrapped = new RuntimeException("outer storage failure", failure);
    doAnswer(
            call -> {
              throw wrapped;
            })
        .when(descriptor)
        .getTablePartition(any());
    doAnswer(
            call -> {
              throw wrapped;
            })
        .when(descriptor)
        .getTableFile(any(), any(), any());
    for (String suffix : new String[] {"", "/dt=1/files"}) {
      HttpURLConnection connection = open(port, "/catalogs/c/dbs/d/tables/t/partitions" + suffix);
      try {
        assertEquals(status, connection.getResponseCode());
        InputStream body =
            status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        try (BufferedReader reader =
            new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
          String json = reader.lines().collect(Collectors.joining());
          assertTrue(json.contains("\"code\":" + code), json);
          assertTrue(
              json.contains(status >= 400 ? failure.getMessage() : wrapped.getMessage()), json);
        }
      } finally {
        connection.disconnect();
      }
    }
  }

  @Test
  void jsonKeepsLongTotalAndDoesNotInventDetailTotal() {
    JavalinJsonMapper mapper = JavalinJsonMapper.createDefaultJsonMapper();
    assertTrue(
        mapper
            .toJsonString(PageResult.of(Collections.emptyList(), 3_000_000_000L), PageResult.class)
            .contains("3000000000"));
    String page =
        mapper.toJsonString(
            new SnapshotDetailPage(Collections.emptyList(), null), SnapshotDetailPage.class);
    assertTrue(page.contains("nextCursor"));
    assertTrue(!page.contains("total"));
  }

  private static HttpURLConnection request(int port, String query) throws Exception {
    return open(port, "/catalogs/c/dbs/d/tables/t/snapshots/1/detail" + query);
  }

  private static HttpURLConnection open(int port, String path) throws Exception {
    HttpURLConnection connection =
        (HttpURLConnection) new URL("http://localhost:" + port + path).openConnection();
    connection.setConnectTimeout(5000);
    connection.setReadTimeout(5000);
    return connection;
  }
}
