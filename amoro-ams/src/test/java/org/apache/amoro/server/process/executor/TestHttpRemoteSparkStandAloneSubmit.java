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

package org.apache.amoro.server.process.executor;

import com.sun.net.httpserver.HttpServer;
import org.apache.amoro.Action;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.process.EngineType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.RemoteSubmitRejectedBeforeDispatchException;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.table.StateKey;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.NoRouteToHostException;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class TestHttpRemoteSparkStandAloneSubmit {

  private HttpServer mockServer;
  private int port;
  private HttpRemoteSparkStandAloneSubmit engine;

  @Before
  public void setUp() throws IOException {
    mockServer = HttpServer.create(new InetSocketAddress(0), 0);
    port = mockServer.getAddress().getPort();
    mockServer.start();

    engine = new HttpRemoteSparkStandAloneSubmit();
    Map<String, String> props = new HashMap<>();
    props.put("base-url", "http://localhost:" + port);
    props.put("execute.user", "test-user");
    props.put("source-tag", "schedule");
    props.put("default-spark-version", "321");
    engine.open(props);
  }

  @After
  public void tearDown() {
    engine.close();
    mockServer.stop(0);
  }

  @Test
  public void testEngineNameAndType() {
    Assert.assertEquals("sl-spark-http", engine.name());
    Assert.assertEquals(EngineType.of("sl-spark-http"), engine.engineType());
  }

  @Test
  public void testOpenWithoutBaseUrlUsesDefault() {
    HttpRemoteSparkStandAloneSubmit eng = new HttpRemoteSparkStandAloneSubmit();
    eng.open(Collections.emptyMap());
    eng.close();
  }

  @Test
  public void testMapRemoteStateAll() {
    Assert.assertEquals(ProcessStatus.PENDING, engine.mapRemoteState("WAITING"));
    Assert.assertEquals(ProcessStatus.SUBMITTED, engine.mapRemoteState("SUBMITTING"));
    Assert.assertEquals(ProcessStatus.SUBMITTED, engine.mapRemoteState("PENDING"));
    Assert.assertEquals(ProcessStatus.RUNNING, engine.mapRemoteState("RUNNING"));
    Assert.assertEquals(ProcessStatus.SUCCESS, engine.mapRemoteState("SUCCEEDED"));
    Assert.assertEquals(ProcessStatus.FAILED, engine.mapRemoteState("FAILED"));
    Assert.assertEquals(ProcessStatus.FAILED, engine.mapRemoteState("SUBMIT_TIMEOUT"));
    Assert.assertEquals(ProcessStatus.KILLED, engine.mapRemoteState("KILLED"));
    Assert.assertEquals(ProcessStatus.UNKNOWN, engine.mapRemoteState("SOMETHING_ELSE"));
    Assert.assertEquals(ProcessStatus.UNKNOWN, engine.mapRemoteState(null));
    Assert.assertEquals(ProcessStatus.UNKNOWN, engine.mapRemoteState(""));
  }

  @Test
  public void testSubmitTableProcess() {
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123456789\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");

    String qid = engine.submitTableProcess(createTestProcess(params));
    Assert.assertEquals("123456789", qid);
  }

  @Test(expected = RuntimeException.class)
  public void testSubmitTableProcessFailure() {
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          String response = "{\"code\":1,\"msg\":\"服务内部错误\",\"data\":null}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    engine.submitTableProcess(createTestProcess(params));
  }

  @Test
  public void testGetStatus() {
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"RUNNING\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatus status = engine.getStatus("123");
    Assert.assertEquals(ProcessStatus.RUNNING, status);
  }

  @Test
  public void testGetStatusWithSucceeded() {
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"SUCCEEDED\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Assert.assertEquals(ProcessStatus.SUCCESS, engine.getStatus("123"));
  }

  @Test
  public void testGetStatusInfoWithSucceededWebUi() {
    String webUi = "http://spark.example.com/proxy/application_001/";
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              String.format(
                  "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"SUCCEEDED\",\"webUi\":\"%s\"}}",
                  webUi);
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatusInfo statusInfo = engine.getStatusInfo("123");

    Assert.assertEquals(ProcessStatus.SUCCESS, statusInfo.getStatus());
    Assert.assertEquals(webUi, statusInfo.getTrackUri());
  }

  @Test
  public void testGetStatusInfoWithFailedErrMsg() {
    String errMsg = "org.apache.spark.sql.catalyst.parser.ParseException: mismatched input 'CALL'";
    String webUi = "https://spark.example.com/proxy/application_002/";
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              String.format(
                  "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"FAILED\",\"errMsg\":\"%s\",\"webUi\":\"%s\"}}",
                  errMsg.replace("\\", "\\\\").replace("\"", "\\\""), webUi);
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatusInfo statusInfo = engine.getStatusInfo("123");

    Assert.assertEquals(ProcessStatus.FAILED, statusInfo.getStatus());
    Assert.assertEquals(errMsg, statusInfo.getMessage());
    Assert.assertEquals(webUi, statusInfo.getTrackUri());
  }

  @Test
  public void testGetStatusInfoWithoutWebUiReturnsEmptyTrackUri() {
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"RUNNING\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatusInfo statusInfo = engine.getStatusInfo("123");

    Assert.assertEquals("", statusInfo.getTrackUri());
  }

  @Test
  public void testGetStatusInfoWithNullWebUiReturnsEmptyTrackUri() {
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"RUNNING\",\"webUi\":null}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatusInfo statusInfo = engine.getStatusInfo("123");

    Assert.assertEquals("", statusInfo.getTrackUri());
  }

  @Test
  public void testGetStatusInfoWithNonStringWebUiReturnsEmptyTrackUri() {
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String response =
              "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"123\",\"status\":\"RUNNING\",\"webUi\":123}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatusInfo statusInfo = engine.getStatusInfo("123");

    Assert.assertEquals("", statusInfo.getTrackUri());
  }

  @Test
  public void testGetStatusNullIdentifier() {
    Assert.assertEquals(ProcessStatus.UNKNOWN, engine.getStatus(null));
    Assert.assertEquals(ProcessStatus.UNKNOWN, engine.getStatus(""));
  }

  @Test
  public void testTryCancelTableProcess() {
    mockServer.createContext(
        "/spark/job/kill",
        exchange -> {
          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":null}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatus status =
        engine.tryCancelTableProcess(createTestProcess(Collections.emptyMap()), "123");
    Assert.assertEquals(ProcessStatus.CANCELING, status);
  }

  @Test
  public void testTryCancelTableProcessFailure() {
    mockServer.createContext(
        "/spark/job/kill",
        exchange -> {
          String response = "{\"code\":1,\"msg\":\"作业不存在\",\"data\":null}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatus status =
        engine.tryCancelTableProcess(createTestProcess(Collections.emptyMap()), "999");
    Assert.assertEquals(ProcessStatus.UNKNOWN, status);
  }

  @Test
  public void testBuildSubmitRequestJsonWithFullParams() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    params.put("curUser", "sl_hiido_developer");
    params.put("logUser", "sl_hiido_developer");
    params.put("group", "sl_hiido_developer");
    params.put("userId", "470");
    params.put("sparkVersion", "321");
    params.put("sourceTag", "SCHEDULE");
    params.put("conf", "{\"sparkVersion\":\"321\"}");

    String json = engine.buildSubmitRequestJson(createTestProcess(params));

    // Parse and verify each field matches expected curl request body
    com.fasterxml.jackson.databind.ObjectMapper om =
        new com.fasterxml.jackson.databind.ObjectMapper();
    com.fasterxml.jackson.databind.JsonNode root = om.readTree(json);

    Assert.assertEquals("sql", root.get("jobType").asText());
    Assert.assertEquals(
        "SET spark.syntax.extension=true; SET spark.custom.paimon.version=1.3; "
            + "SET spark.dynamicAllocation.enabled=true; SET spark.dynamicAllocation.minExecutors=0; "
            + "SET spark.dynamicAllocation.initialExecutors=0; SET spark.dynamicAllocation.maxExecutors=2; "
            + "SET spark.executor.instances=0;\nSELECT 1",
        root.get("hql").asText());
    Assert.assertEquals("sl_hiido_developer", root.get("curUser").asText());
    Assert.assertEquals("sl_hiido_developer", root.get("logUser").asText());
    Assert.assertEquals("sl_hiido_developer", root.get("group").asText());
    Assert.assertEquals(470, root.get("userId").asInt());
    Assert.assertEquals(321, root.get("sparkVersion").asInt());
    Assert.assertEquals("SCHEDULE", root.get("sourceTag").asText());
    Assert.assertEquals("{\"sparkVersion\":\"321\"}", root.get("conf").asText());
  }

  @Test
  public void testBuildSubmitRequestJsonSpark354AddsSpark354Switch() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    params.put("sparkVersion", "354");

    String json = engine.buildSubmitRequestJson(createTestProcess(params));

    com.fasterxml.jackson.databind.ObjectMapper om =
        new com.fasterxml.jackson.databind.ObjectMapper();
    com.fasterxml.jackson.databind.JsonNode root = om.readTree(json);

    Assert.assertEquals(354, root.get("sparkVersion").asInt());
    Assert.assertEquals(
        "SET spark.syntax.extension=true; SET spark.custom.spark354.enable=true; "
            + "SET spark.custom.paimon.version=1.3; SET spark.dynamicAllocation.enabled=true; "
            + "SET spark.dynamicAllocation.minExecutors=0; "
            + "SET spark.dynamicAllocation.initialExecutors=0; "
            + "SET spark.dynamicAllocation.maxExecutors=2; SET spark.executor.instances=0;\nSELECT 1",
        root.get("hql").asText());
  }

  @Test
  public void testBuildSubmitRequestJsonDefaultSpark354AddsSpark354Switch() throws Exception {
    HttpRemoteSparkStandAloneSubmit default354Engine = new HttpRemoteSparkStandAloneSubmit();
    default354Engine.open(Collections.singletonMap("default-spark-version", "354"));
    try {
      String json =
          default354Engine.buildSubmitRequestJson(
              createTestProcess(Collections.singletonMap("hql", "SELECT 1")));

      com.fasterxml.jackson.databind.ObjectMapper om =
          new com.fasterxml.jackson.databind.ObjectMapper();
      com.fasterxml.jackson.databind.JsonNode root = om.readTree(json);

      Assert.assertEquals(354, root.get("sparkVersion").asInt());
      Assert.assertEquals(
          "SET spark.syntax.extension=true; SET spark.custom.spark354.enable=true; "
              + "SET spark.custom.paimon.version=1.3; SET spark.dynamicAllocation.enabled=true; "
              + "SET spark.dynamicAllocation.minExecutors=0; "
              + "SET spark.dynamicAllocation.initialExecutors=0; "
              + "SET spark.dynamicAllocation.maxExecutors=2; SET spark.executor.instances=0;\nSELECT 1",
          root.get("hql").asText());
    } finally {
      default354Engine.close();
    }
  }

  @Test
  public void testBuildSubmitRequestJsonDefaultValues() throws Exception {
    // Only hql provided, other fields should use engine defaults
    Map<String, String> params = new HashMap<>();
    params.put("hql", "SHOW TABLES");

    String json = engine.buildSubmitRequestJson(createTestProcess(params));

    com.fasterxml.jackson.databind.ObjectMapper om =
        new com.fasterxml.jackson.databind.ObjectMapper();
    com.fasterxml.jackson.databind.JsonNode root = om.readTree(json);

    Assert.assertEquals("sql", root.get("jobType").asText());
    Assert.assertEquals(
        "SET spark.syntax.extension=true; SET spark.custom.paimon.version=1.3; "
            + "SET spark.dynamicAllocation.enabled=true; SET spark.dynamicAllocation.minExecutors=0; "
            + "SET spark.dynamicAllocation.initialExecutors=0; SET spark.dynamicAllocation.maxExecutors=2; "
            + "SET spark.executor.instances=0;\nSHOW TABLES",
        root.get("hql").asText());
    // Defaults from engine.open() config
    Assert.assertEquals("test-user", root.get("curUser").asText());
    Assert.assertEquals("schedule", root.get("sourceTag").asText());
    Assert.assertEquals(321, root.get("sparkVersion").asInt());
    // Optional fields should not be present
    Assert.assertNull(root.get("logUser"));
    Assert.assertNull(root.get("group"));
    Assert.assertNull(root.get("userId"));
  }

  @Test
  public void testSubmitWithFullParamsAndMockServer() {
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          // Read and verify the request body contains expected fields
          String body = readBody(exchange.getRequestBody());
          com.fasterxml.jackson.databind.JsonNode root =
              new com.fasterxml.jackson.databind.ObjectMapper().readTree(body);
          Assert.assertEquals(
              "SET spark.syntax.extension=true; SET spark.custom.paimon.version=1.3; "
                  + "SET spark.dynamicAllocation.enabled=true; SET spark.dynamicAllocation.minExecutors=0; "
                  + "SET spark.dynamicAllocation.initialExecutors=0; "
                  + "SET spark.dynamicAllocation.maxExecutors=2; SET spark.executor.instances=0;\nSELECT 1",
              root.get("hql").asText());
          Assert.assertEquals("{\"sparkVersion\":\"321\"}", root.get("conf").asText());
          Assert.assertTrue(
              "Request should contain curUser",
              body.contains("\"curUser\":\"sl_hiido_developer\""));
          Assert.assertTrue("Request should contain userId", body.contains("\"userId\":470"));

          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"987654321\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    params.put("curUser", "sl_hiido_developer");
    params.put("logUser", "sl_hiido_developer");
    params.put("group", "sl_hiido_developer");
    params.put("userId", "470");
    params.put("sparkVersion", "321");
    params.put("sourceTag", "SCHEDULE");
    params.put("conf", "{\"sparkVersion\":\"321\"}");

    String qid = engine.submitTableProcess(createTestProcess(params));
    Assert.assertEquals("987654321", qid);
  }

  @Test
  public void testFullLifecycleSubmitPollSuccess() {
    // Step 1: Submit returns qid
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"lifecycle-001\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    params.put("curUser", "sl_hiido_developer");
    params.put("logUser", "sl_hiido_developer");
    params.put("group", "sl_hiido_developer");
    params.put("userId", "470");
    params.put("sparkVersion", "321");
    params.put("sourceTag", "SCHEDULE");
    params.put("conf", "{\"sparkVersion\":\"321\"}");

    String qid = engine.submitTableProcess(createTestProcess(params));
    Assert.assertEquals("lifecycle-001", qid);

    // Step 2: Simulate polling through WAITING -> SUBMITTING -> RUNNING -> SUCCEEDED
    final int[] pollCount = {0};
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String[] statusSequence = {"WAITING", "SUBMITTING", "RUNNING", "SUCCEEDED"};
          int idx = Math.min(pollCount[0], statusSequence.length - 1);
          pollCount[0]++;

          String response =
              String.format(
                  "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"%s\",\"status\":\"%s\"}}",
                  qid, statusSequence[idx]);
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    // Verify status transitions match the mapping table
    Assert.assertEquals(ProcessStatus.PENDING, engine.getStatus(qid)); // WAITING -> PENDING
    Assert.assertEquals(ProcessStatus.SUBMITTED, engine.getStatus(qid)); // SUBMITTING -> SUBMITTED
    Assert.assertEquals(ProcessStatus.RUNNING, engine.getStatus(qid)); // RUNNING -> RUNNING
    Assert.assertEquals(ProcessStatus.SUCCESS, engine.getStatus(qid)); // SUCCEEDED -> SUCCESS
  }

  @Test
  public void testFullLifecycleSubmitPollKill() {
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"kill-001\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    String qid = engine.submitTableProcess(createTestProcess(params));

    // Simulate RUNNING state
    final boolean[] killed = {false};
    mockServer.createContext(
        "/spark/job/state",
        exchange -> {
          String status = killed[0] ? "KILLED" : "RUNNING";
          String response =
              String.format(
                  "{\"code\":0,\"msg\":\"操作成功\",\"data\":{\"qid\":\"%s\",\"status\":\"%s\"}}",
                  qid, status);
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    // Verify RUNNING
    Assert.assertEquals(ProcessStatus.RUNNING, engine.getStatus(qid));

    // Kill the job
    mockServer.createContext(
        "/spark/job/kill",
        exchange -> {
          killed[0] = true;
          String response = "{\"code\":0,\"msg\":\"操作成功\",\"data\":null}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    ProcessStatus cancelStatus =
        engine.tryCancelTableProcess(createTestProcess(Collections.emptyMap()), qid);
    Assert.assertEquals(ProcessStatus.CANCELING, cancelStatus);

    // After kill, polling should return KILLED
    Assert.assertEquals(ProcessStatus.KILLED, engine.getStatus(qid));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testSubmitWithoutHqlThrows() {
    engine.buildSubmitRequestJson(createTestProcess(Collections.emptyMap()));
  }

  @Test
  public void testSubmitIntentKeyPropagatesAsScheduleId() throws Exception {
    AtomicReference<String> capturedBody = new AtomicReference<>();
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          capturedBody.set(readBody(exchange.getRequestBody()));
          String response = "{\"code\":0,\"msg\":\"ok\",\"data\":{\"qid\":\"intent-qid-1\"}}";
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    Map<String, String> params = new HashMap<>();
    params.put("hql", "SELECT 1");
    String qid = engine.submitTableProcess(createTestProcess(params), "intent-key-001");
    Assert.assertEquals("intent-qid-1", qid);

    com.fasterxml.jackson.databind.JsonNode root =
        new com.fasterxml.jackson.databind.ObjectMapper().readTree(capturedBody.get());
    Assert.assertEquals("intent-key-001", root.get("scheduleId").asText());

    // Explicit scheduleId in processParameters takes precedence
    Map<String, String> explicitParams = new HashMap<>();
    explicitParams.put("hql", "SELECT 1");
    explicitParams.put("scheduleId", "explicit-sched-99");
    engine.submitTableProcess(createTestProcess(explicitParams), "intent-key-002");
    com.fasterxml.jackson.databind.JsonNode explicitRoot =
        new com.fasterxml.jackson.databind.ObjectMapper().readTree(capturedBody.get());
    Assert.assertEquals("explicit-sched-99", explicitRoot.get("scheduleId").asText());

    // Blank submitIntentKey does not populate scheduleId
    engine.submitTableProcess(createTestProcess(params), "   ");
    com.fasterxml.jackson.databind.JsonNode blankRoot =
        new com.fasterxml.jackson.databind.ObjectMapper().readTree(capturedBody.get());
    Assert.assertNull(blankRoot.get("scheduleId"));
  }

  @Test
  public void testLocalPreparationFailureIsNonRetryableBeforeDispatch() {
    RemoteSubmitRejectedBeforeDispatchException missingHql =
        Assert.assertThrows(
            RemoteSubmitRejectedBeforeDispatchException.class,
            () ->
                engine.submitTableProcess(
                    createTestProcess(Collections.emptyMap()), "intent-prepare-err"));
    Assert.assertFalse(missingHql.isRetryable());

    HttpRemoteSparkStandAloneSubmit badUrlEngine = new HttpRemoteSparkStandAloneSubmit();
    Map<String, String> badProps = new HashMap<>();
    badProps.put("base-url", "ftp://invalid-scheme");
    badUrlEngine.open(badProps);
    try {
      RemoteSubmitRejectedBeforeDispatchException invalidUrl =
          Assert.assertThrows(
              RemoteSubmitRejectedBeforeDispatchException.class,
              () ->
                  badUrlEngine.submitTableProcess(
                      createTestProcess(Collections.singletonMap("hql", "SELECT 1")),
                      "intent-url-err"));
      Assert.assertFalse(invalidUrl.isRetryable());
    } finally {
      badUrlEngine.close();
    }
  }

  @Test
  public void testSubmitHttpClientErrorsClassifyBeforeDispatch() {
    AtomicInteger statusCode = new AtomicInteger(400);
    AtomicReference<String> responseBody = new AtomicReference<>("{\"error\":\"bad request\"}");
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          readBody(exchange.getRequestBody());
          byte[] bytes = responseBody.get().getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(statusCode.get(), bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    TableProcess process = createTestProcess(Collections.singletonMap("hql", "SELECT 1"));

    // Non-retryable 4xx (excluding 408 and 429)
    for (int code : new int[] {400, 401, 403, 404, 422}) {
      statusCode.set(code);
      responseBody.set("client error " + code);
      RemoteSubmitRejectedBeforeDispatchException ex =
          Assert.assertThrows(
              "Expected RemoteSubmitRejectedBeforeDispatchException for HTTP " + code,
              RemoteSubmitRejectedBeforeDispatchException.class,
              () -> engine.submitTableProcess(process, "intent-" + code));
      Assert.assertFalse("HTTP " + code + " should be non-retryable", ex.isRetryable());
    }

    // Retryable 429
    statusCode.set(429);
    responseBody.set("too many requests");
    RemoteSubmitRejectedBeforeDispatchException tooMany =
        Assert.assertThrows(
            RemoteSubmitRejectedBeforeDispatchException.class,
            () -> engine.submitTableProcess(process, "intent-429"));
    Assert.assertTrue(tooMany.isRetryable());

    // Retryable HTTP 200 business rejection (code != 0)
    statusCode.set(200);
    responseBody.set("{\"code\":1,\"msg\":\"rejected\",\"data\":null}");
    RemoteSubmitRejectedBeforeDispatchException bizReject =
        Assert.assertThrows(
            RemoteSubmitRejectedBeforeDispatchException.class,
            () -> engine.submitTableProcess(process, "intent-code1"));
    Assert.assertTrue(bizReject.isRetryable());
  }

  @Test
  public void testSubmitIndeterminateHttpAndPayloadErrorsStayPlainRuntimeException() {
    AtomicInteger statusCode = new AtomicInteger(500);
    AtomicReference<String> responseBody = new AtomicReference<>("internal error");
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          readBody(exchange.getRequestBody());
          byte[] bytes = responseBody.get().getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(statusCode.get(), bytes.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
          }
        });

    TableProcess process = createTestProcess(Collections.singletonMap("hql", "SELECT 1"));

    for (int code : new int[] {408, 500, 502, 504}) {
      statusCode.set(code);
      responseBody.set("server error " + code);
      RuntimeException ex =
          Assert.assertThrows(
              RuntimeException.class, () -> engine.submitTableProcess(process, "intent-" + code));
      Assert.assertFalse(
          "HTTP " + code + " must remain indeterminate RuntimeException",
          ex instanceof RemoteSubmitRejectedBeforeDispatchException);
    }

    // HTTP 200 malformed JSON
    statusCode.set(200);
    responseBody.set("{not-valid-json");
    RuntimeException malformed =
        Assert.assertThrows(
            RuntimeException.class, () -> engine.submitTableProcess(process, "intent-bad-json"));
    Assert.assertFalse(malformed instanceof RemoteSubmitRejectedBeforeDispatchException);

    // HTTP 200 empty body
    responseBody.set("");
    RuntimeException emptyBody =
        Assert.assertThrows(
            RuntimeException.class, () -> engine.submitTableProcess(process, "intent-empty"));
    Assert.assertFalse(emptyBody instanceof RemoteSubmitRejectedBeforeDispatchException);

    // HTTP 200 code == 0 but missing/blank data.qid
    responseBody.set("{\"code\":0,\"msg\":\"ok\",\"data\":{}}");
    RuntimeException missingQid =
        Assert.assertThrows(
            RuntimeException.class, () -> engine.submitTableProcess(process, "intent-no-qid"));
    Assert.assertFalse(missingQid instanceof RemoteSubmitRejectedBeforeDispatchException);

    responseBody.set("{\"code\":0,\"msg\":\"ok\",\"data\":{\"qid\":\"   \"}}");
    RuntimeException blankQid =
        Assert.assertThrows(
            RuntimeException.class, () -> engine.submitTableProcess(process, "intent-blank-qid"));
    Assert.assertFalse(blankQid instanceof RemoteSubmitRejectedBeforeDispatchException);
  }

  @Test
  public void testSubmitTcpConnectRefusedIsRetryableBeforeDispatch() throws IOException {
    int unusedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      unusedPort = socket.getLocalPort();
    }

    HttpRemoteSparkStandAloneSubmit refusedEngine = new HttpRemoteSparkStandAloneSubmit();
    Map<String, String> props = new HashMap<>();
    props.put("base-url", "http://127.0.0.1:" + unusedPort);
    props.put("connect-timeout-ms", "1000");
    props.put("read-timeout-ms", "1000");
    refusedEngine.open(props);
    try {
      RemoteSubmitRejectedBeforeDispatchException ex =
          Assert.assertThrows(
              RemoteSubmitRejectedBeforeDispatchException.class,
              () ->
                  refusedEngine.submitTableProcess(
                      createTestProcess(Collections.singletonMap("hql", "SELECT 1")),
                      "intent-refused"));
      Assert.assertTrue(ex.isRetryable());
    } finally {
      refusedEngine.close();
    }
  }

  @Test
  public void testSubmitReadTimeoutAfterDispatchIsIndeterminate() {
    mockServer.createContext(
        "/spark/job/submit",
        exchange -> {
          readBody(exchange.getRequestBody());
          try {
            Thread.sleep(400L);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] bytes =
              "{\"code\":0,\"data\":{\"qid\":\"late\"}}".getBytes(StandardCharsets.UTF_8);
          try {
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
              os.write(bytes);
            }
          } catch (IOException ignored) {
            // Client already timed out and closed socket
          }
        });

    HttpRemoteSparkStandAloneSubmit shortReadEngine = new HttpRemoteSparkStandAloneSubmit();
    Map<String, String> props = new HashMap<>();
    props.put("base-url", "http://localhost:" + port);
    props.put("connect-timeout-ms", "1000");
    props.put("read-timeout-ms", "100");
    shortReadEngine.open(props);
    try {
      RuntimeException ex =
          Assert.assertThrows(
              RuntimeException.class,
              () ->
                  shortReadEngine.submitTableProcess(
                      createTestProcess(Collections.singletonMap("hql", "SELECT 1")),
                      "intent-read-timeout"));
      Assert.assertFalse(ex instanceof RemoteSubmitRejectedBeforeDispatchException);
    } finally {
      shortReadEngine.close();
    }
  }

  @Test
  public void testSubmitPreConnectVsPostDispatchTransportErrors() {
    TableProcess process = createTestProcess(Collections.singletonMap("hql", "SELECT 1"));

    // Pre-connect UnknownHostException, NoRouteToHostException, SocketTimeoutException
    for (IOException connectFailure :
        new IOException[] {
          new UnknownHostException("no-such-host"),
          new NoRouteToHostException("no route"),
          new SocketTimeoutException("connect timed out")
        }) {
      HttpRemoteSparkStandAloneSubmit preConnectFailEngine =
          new StubConnectionSubmitEngine(
              (url, method) ->
                  new StubHttpURLConnection(url) {
                    @Override
                    public void connect() throws IOException {
                      throw connectFailure;
                    }
                  });
      preConnectFailEngine.open(Collections.singletonMap("base-url", "http://localhost:" + port));
      try {
        RemoteSubmitRejectedBeforeDispatchException ex =
            Assert.assertThrows(
                RemoteSubmitRejectedBeforeDispatchException.class,
                () -> preConnectFailEngine.submitTableProcess(process, "intent-preconnect"));
        Assert.assertTrue(ex.isRetryable());
      } finally {
        preConnectFailEngine.close();
      }
    }

    // Post-dispatch SocketTimeoutException and EOFException must remain indeterminate
    for (IOException postDispatchFailure :
        new IOException[] {
          new SocketTimeoutException("read timed out"), new EOFException("unexpected EOF")
        }) {
      HttpRemoteSparkStandAloneSubmit postDispatchFailEngine =
          new StubConnectionSubmitEngine(
              (url, method) ->
                  new StubHttpURLConnection(url) {
                    @Override
                    public void connect() {}

                    @Override
                    public OutputStream getOutputStream() {
                      return new ByteArrayOutputStream();
                    }

                    @Override
                    public int getResponseCode() throws IOException {
                      throw postDispatchFailure;
                    }
                  });
      postDispatchFailEngine.open(Collections.singletonMap("base-url", "http://localhost:" + port));
      try {
        RuntimeException ex =
            Assert.assertThrows(
                RuntimeException.class,
                () -> postDispatchFailEngine.submitTableProcess(process, "intent-postdispatch"));
        Assert.assertFalse(ex instanceof RemoteSubmitRejectedBeforeDispatchException);
      } finally {
        postDispatchFailEngine.close();
      }
    }
  }

  @Test
  public void testRemoteSubmitRejectedBeforeDispatchExceptionRetryableSemantics() {
    RemoteSubmitRejectedBeforeDispatchException oneArg =
        new RemoteSubmitRejectedBeforeDispatchException("msg");
    Assert.assertTrue(oneArg.isRetryable());

    RemoteSubmitRejectedBeforeDispatchException twoArg =
        new RemoteSubmitRejectedBeforeDispatchException("msg", new RuntimeException("cause"));
    Assert.assertTrue(twoArg.isRetryable());

    RemoteSubmitRejectedBeforeDispatchException nonRetryable =
        RemoteSubmitRejectedBeforeDispatchException.nonRetryable("bad");
    Assert.assertFalse(nonRetryable.isRetryable());

    RemoteSubmitRejectedBeforeDispatchException nonRetryableWithCause =
        RemoteSubmitRejectedBeforeDispatchException.nonRetryable(
            "bad", new IllegalArgumentException("x"));
    Assert.assertFalse(nonRetryableWithCause.isRetryable());
    Assert.assertTrue(nonRetryableWithCause.getCause() instanceof IllegalArgumentException);
  }

  @Test
  public void testSubmitProbeResultStatusInfo() {
    SubmitProbeResult legacyFound = SubmitProbeResult.found("ext-1");
    Assert.assertTrue(legacyFound.isFound());
    Assert.assertEquals("ext-1", legacyFound.getExternalProcessId());
    Assert.assertEquals(Optional.empty(), legacyFound.getStatusInfo());

    ProcessStatusInfo statusInfo =
        ProcessStatusInfo.of(ProcessStatus.RUNNING, "running", "http://ui/1");
    SubmitProbeResult richFound = SubmitProbeResult.found("ext-1", statusInfo);
    SubmitProbeResult richFoundSame = SubmitProbeResult.found("ext-1", statusInfo);
    Assert.assertTrue(richFound.isFound());
    Assert.assertEquals("ext-1", richFound.getExternalProcessId());
    Assert.assertTrue(richFound.getStatusInfo().isPresent());
    Assert.assertSame(statusInfo, richFound.getStatusInfo().get());
    Assert.assertEquals(richFound, richFoundSame);
    Assert.assertEquals(richFound.hashCode(), richFoundSame.hashCode());
    Assert.assertNotEquals(legacyFound, richFound);
    Assert.assertTrue(richFound.toString().contains("statusInfo="));

    Assert.assertEquals(
        Optional.empty(), SubmitProbeResult.definitelyNotSubmitted().getStatusInfo());
    Assert.assertEquals(Optional.empty(), SubmitProbeResult.unknown().getStatusInfo());
  }

  @FunctionalInterface
  private interface ConnectionSupplier {
    HttpURLConnection open(URL url, String method) throws IOException;
  }

  private static class StubConnectionSubmitEngine extends HttpRemoteSparkStandAloneSubmit {
    private final ConnectionSupplier supplier;

    StubConnectionSubmitEngine(ConnectionSupplier supplier) {
      this.supplier = supplier;
    }

    @Override
    protected HttpURLConnection openConnection(String path, String method) throws IOException {
      return supplier.open(new URL(getBaseUrl() + path), method);
    }
  }

  private static class StubHttpURLConnection extends HttpURLConnection {
    StubHttpURLConnection(URL u) {
      super(u);
    }

    @Override
    public void disconnect() {}

    @Override
    public boolean usingProxy() {
      return false;
    }

    @Override
    public void connect() throws IOException {}

    @Override
    public InputStream getInputStream() {
      return new ByteArrayInputStream(new byte[0]);
    }
  }

  private TableProcess createTestProcess(Map<String, String> params) {
    return new TestingTableProcess(params);
  }

  private static String readBody(InputStream inputStream) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    byte[] data = new byte[1024];
    int read;
    while ((read = inputStream.read(data)) != -1) {
      buffer.write(data, 0, read);
    }
    return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
  }

  private static class TestingTableProcess extends TableProcess {

    private final Map<String, String> params;

    TestingTableProcess(Map<String, String> params) {
      super(new TestingTableRuntime(), new NoopExecuteEngine());
      this.params = params;
    }

    @Override
    public Action getAction() {
      return Action.register("spark-test");
    }

    @Override
    public Map<String, String> getProcessParameters() {
      return params;
    }

    @Override
    public Map<String, String> getSummary() {
      return Collections.emptyMap();
    }
  }

  private static class TestingTableRuntime implements TableRuntime {

    @Override
    public List<? extends TableProcessStore> getProcessStates() {
      return Collections.emptyList();
    }

    @Override
    public List<? extends TableProcessStore> getProcessStates(Action action) {
      return Collections.emptyList();
    }

    @Override
    public String getGroupName() {
      return "default";
    }

    @Override
    public ServerTableIdentifier getTableIdentifier() {
      return ServerTableIdentifier.of("catalog", "db", "table", TableFormat.PAIMON);
    }

    @Override
    public org.apache.amoro.AmoroTable<?> loadTable() {
      throw new UnsupportedOperationException();
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return new TableConfiguration();
    }

    @Override
    public Map<String, String> getTableConfig() {
      return Collections.emptyMap();
    }

    @Override
    public <T> T getState(StateKey<T> key) {
      return key.getDefaultValue();
    }

    @Override
    public <T> void updateState(StateKey<T> key, Function<T, T> updater) {}

    @Override
    public void registerMetric(MetricRegistry metricRegistry) {}

    @Override
    public void unregisterMetric() {}
  }

  private static class NoopExecuteEngine implements ExecuteEngine {

    @Override
    public EngineType engineType() {
      return EngineType.of("noop");
    }

    @Override
    public ProcessStatus getStatus(String processIdentifier) {
      return ProcessStatus.SUCCESS;
    }

    @Override
    public String submitTableProcess(TableProcess tableProcess) {
      return "noop";
    }

    @Override
    public ProcessStatus tryCancelTableProcess(
        TableProcess tableProcess, String processIdentifier) {
      return ProcessStatus.CANCELED;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "noop";
    }
  }
}
