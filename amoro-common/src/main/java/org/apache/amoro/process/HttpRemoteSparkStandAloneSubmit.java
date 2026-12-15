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

package org.apache.amoro.process;

import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.CharMatcher;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URL;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * HTTP-based execution engine that submits Spark SQL jobs to a remote Spark StandAlone cluster via
 * REST APIs provided by dremel-httpserver.
 */
public class HttpRemoteSparkStandAloneSubmit implements ExecuteEngine {

  private static final Logger LOG = LoggerFactory.getLogger(HttpRemoteSparkStandAloneSubmit.class);

  public static final String ENGINE_NAME = "sl-spark-http";
  public static final String SUMMARY_KEY_QIDS = "qids";

  private static final String PROP_BASE_URL = "base-url";
  private static final String PROP_CONNECT_TIMEOUT = "connect-timeout-ms";
  private static final String PROP_READ_TIMEOUT = "read-timeout-ms";
  private static final String PROP_DEFAULT_SPARK_VERSION = "default-spark-version";
  private static final String PROP_SOURCE_TAG = "source-tag";
  private static final String PROP_EXECUTE_USER = "execute.user";

  private static final int DEFAULT_CONNECT_TIMEOUT_MS = 5000;
  private static final int DEFAULT_READ_TIMEOUT_MS = 30000;
  private static final String DEFAULT_SPARK_VERSION = "321";
  private static final String DEFAULT_BASE_URL = "http://spark-server-api-pre.eclytics.com";
  private static final String DEFAULT_SOURCE_TAG = "schedule";
  private static final String DEFAULT_EXECUTE_USER = "amoro";

  private static final String SUBMIT_PATH = "/spark/job/submit";
  private static final String STATE_PATH = "/spark/job/state";
  private static final String KILL_PATH = "/spark/job/kill";

  private static final String PARAM_HQL = "hql";
  private static final String PARAM_JOB_TYPE = "jobType";
  private static final String PARAM_CUR_USER = "curUser";
  private static final String PARAM_LOG_USER = "logUser";
  private static final String PARAM_USER_NAME = "userName";
  private static final String PARAM_GROUP = "group";
  private static final String PARAM_USER_ID = "userId";
  private static final String PARAM_SPARK_VERSION = "sparkVersion";
  private static final String PARAM_SOURCE_TAG = "sourceTag";
  private static final String PARAM_SCHEDULE_ID = "scheduleId";
  private static final String PARAM_CONF = "conf";
  private static final String PARAM_CLIENT_IP = "clientIp";

  private static final String SPARK_SYNTAX_SESSION_SQL_PREFIX = "SET spark.syntax.extension=true;";
  private static final String SPARK_354_SESSION_SQL_PREFIX =
      "SET spark.custom.spark354.enable=true;";
  private static final String SPARK_PAIMON_SESSION_SQL_PREFIX =
      "SET spark.custom.paimon.version=1.3;";
  private static final String SPARK_DYNAMIC_ALLOCATION_SQL_PREFIX =
      "SET spark.dynamicAllocation.enabled=true; SET spark.dynamicAllocation.minExecutors=0; "
          + "SET spark.dynamicAllocation.initialExecutors=0; "
          + "SET spark.dynamicAllocation.maxExecutors=2; SET spark.executor.instances=0;";
  private static final int SPARK_VERSION_354 = 354;
  private static final Pattern SQL_STATEMENT =
      Pattern.compile("(?i)\\s*(SET|CALL|SELECT|SHOW)\\s+(?=[^;\\s])");

  private final ObjectMapper objectMapper = new ObjectMapper();

  private String baseUrl;
  private int connectTimeoutMs;
  private int readTimeoutMs;
  private String defaultSparkVersion;
  private String sourceTag;
  private String executeUser;

  public String configuredExecuteUser() {
    return executeUser;
  }

  protected String getBaseUrl() {
    return baseUrl;
  }

  @Override
  public String name() {
    return ENGINE_NAME;
  }

  @Override
  public EngineType engineType() {
    return EngineType.of(ENGINE_NAME);
  }

  @Override
  public void open(Map<String, String> properties) {
    Map<String, String> engineProperties = properties == null ? Collections.emptyMap() : properties;
    this.baseUrl = engineProperties.getOrDefault(PROP_BASE_URL, DEFAULT_BASE_URL);
    if (baseUrl != null && baseUrl.endsWith("/")) {
      baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
    }

    this.connectTimeoutMs =
        parseInt(engineProperties.get(PROP_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT_MS);
    this.readTimeoutMs = parseInt(engineProperties.get(PROP_READ_TIMEOUT), DEFAULT_READ_TIMEOUT_MS);
    this.defaultSparkVersion =
        engineProperties.getOrDefault(PROP_DEFAULT_SPARK_VERSION, DEFAULT_SPARK_VERSION);
    this.sourceTag = engineProperties.getOrDefault(PROP_SOURCE_TAG, DEFAULT_SOURCE_TAG);
    this.executeUser = engineProperties.getOrDefault(PROP_EXECUTE_USER, DEFAULT_EXECUTE_USER);

    LOG.info(
        "HttpRemoteSparkStandAloneSubmit engine opened with connectTimeout={}ms, readTimeout={}ms",
        connectTimeoutMs,
        readTimeoutMs);
  }

  @Override
  public void close() {
    LOG.info("HttpRemoteSparkStandAloneSubmit engine closed");
  }

  @Override
  public SubmitRecoveryCapability submitRecoveryCapability() {
    return SubmitRecoveryCapability.NONE;
  }

  @Override
  public String submitTableProcess(TableProcess tableProcess) {
    return submitTableProcess(tableProcess, null);
  }

  @Override
  public String submitTableProcess(TableProcess tableProcess, @Nullable String submitIntentKey) {
    byte[] requestBody;
    try {
      validateSubmitEndpoint();
      requestBody =
          buildSubmitRequestJson(tableProcess, submitIntentKey).getBytes(StandardCharsets.UTF_8);
    } catch (RuntimeException e) {
      throw RemoteSubmitRejectedBeforeDispatchException.nonRetryable(
          "Failed to prepare Spark submission: " + e.getMessage(), e);
    }

    // From here on the remote engine may have accepted the request, even without a usable qid.
    LOG.info("Submitting spark job to {}{}", baseUrl, SUBMIT_PATH);
    String responseBody = doSubmitPost(requestBody);
    JsonNode response = parseResponse(responseBody);
    if (response == null || !response.isObject() || !response.path("code").isIntegralNumber()) {
      throw new RuntimeException("Invalid submit response: missing integer 'code' field");
    }

    int code = response.get("code").asInt();
    if (code != 0) {
      String msg = response.has("msg") ? response.get("msg").asText() : "unknown error";
      throw new RemoteSubmitRejectedBeforeDispatchException(
          String.format("Failed to submit spark job: code=%d, msg=%s", code, msg), true);
    }

    JsonNode id = response.path("data").path("qid");
    String qid =
        id.isTextual() || id.isIntegralNumber() ? ExternalProcessIds.normalize(id.asText()) : null;
    if (qid == null) {
      throw new RuntimeException("Submit response missing a valid 'data.qid' field");
    }

    LOG.info("Spark job submitted successfully, qid={}", qid);
    return qid;
  }

  private void validateSubmitEndpoint() {
    URI endpoint = URI.create(requireNonBlank(PROP_BASE_URL, baseUrl));
    Preconditions.checkArgument(
        ("http".equalsIgnoreCase(endpoint.getScheme())
                || "https".equalsIgnoreCase(endpoint.getScheme()))
            && endpoint.getHost() != null
            && endpoint.getPort() != 0
            && endpoint.getPort() <= 65535
            && endpoint.getUserInfo() == null
            && endpoint.getQuery() == null
            && endpoint.getFragment() == null,
        "Invalid Spark HTTP(S) base URL");
    Preconditions.checkArgument(
        connectTimeoutMs >= 0 && readTimeoutMs >= 0, "Spark HTTP timeouts must be non-negative");
  }

  @Override
  public ProcessStatus getStatus(String processIdentifier) {
    return getStatusInfo(processIdentifier).getStatus();
  }

  @Override
  public ProcessStatusInfo getStatusInfo(String processIdentifier) {
    String qid = ExternalProcessIds.normalize(processIdentifier);
    if (qid == null) {
      return ProcessStatusInfo.of(ProcessStatus.UNKNOWN);
    }

    try {
      String responseBody =
          doGet(STATE_PATH + "?qid=" + URLEncoder.encode(qid, StandardCharsets.UTF_8.name()));
      JsonNode response = parseResponse(responseBody);

      int code = response.get("code").asInt(-1);
      if (code != 0) {
        LOG.warn(
            "Failed to query spark job state for qid={}, code={}, msg={}",
            qid,
            code,
            response.has("msg") ? response.get("msg").asText() : "unknown");
        return ProcessStatusInfo.of(
            ProcessStatus.UNKNOWN,
            response.has("msg") ? response.get("msg").asText() : "unknown error");
      }

      JsonNode data = response.get("data");
      if (data == null || data.isNull() || !data.has("status")) {
        LOG.warn("State response missing 'data.status' for qid={}", qid);
        return ProcessStatusInfo.of(ProcessStatus.UNKNOWN, "Missing data.status");
      }

      String remoteStatus = data.get("status").asText();
      String errMsg = data.hasNonNull("errMsg") ? data.get("errMsg").asText() : "";
      JsonNode webUi = data.get("webUi");
      String trackUri = webUi != null && webUi.isTextual() ? webUi.textValue() : "";
      return ProcessStatusInfo.of(mapRemoteState(remoteStatus), errMsg, trackUri);
    } catch (Exception e) {
      LOG.warn("Error querying spark job state for qid={}", qid, e);
      return ProcessStatusInfo.of(ProcessStatus.UNKNOWN, e.getMessage());
    }
  }

  @Override
  public ProcessStatus tryCancelTableProcess(TableProcess tableProcess, String processIdentifier) {
    String qid = ExternalProcessIds.normalize(processIdentifier);
    if (qid == null) {
      return ProcessStatus.UNKNOWN;
    }
    try {
      ObjectNode killRequest = objectMapper.createObjectNode();
      killRequest.put("qid", qid);
      byte[] requestBody = objectMapper.writeValueAsBytes(killRequest);

      LOG.info("Killing spark job qid={}", qid);
      String responseBody = doPost(KILL_PATH, requestBody);
      JsonNode response = parseResponse(responseBody);

      int code = response.get("code").asInt(-1);
      if (code == 0) {
        LOG.info("Kill request sent successfully for qid={}", qid);
        return ProcessStatus.CANCELING;
      } else {
        String msg = response.has("msg") ? response.get("msg").asText() : "unknown error";
        LOG.warn("Failed to kill spark job qid={}, code={}, msg={}", qid, code, msg);
        return ProcessStatus.UNKNOWN;
      }
    } catch (Exception e) {
      LOG.warn("Error killing spark job qid={}", qid, e);
      return ProcessStatus.UNKNOWN;
    }
  }

  @Override
  public Map<String, String> buildRetrySummary(
      String currentIdentifier, Map<String, String> currentSummary) {
    Map<String, String> result =
        currentSummary != null ? new HashMap<>(currentSummary) : new HashMap<>();

    String qid = ExternalProcessIds.normalize(currentIdentifier);
    if (qid == null) {
      return result;
    }

    try {
      List<String> qids;
      String existingQids = result.get(SUMMARY_KEY_QIDS);
      if (existingQids != null && !existingQids.isEmpty()) {
        qids = objectMapper.readValue(existingQids, new TypeReference<List<String>>() {});
      } else {
        qids = new ArrayList<>();
      }
      qids.add(qid);
      result.put(SUMMARY_KEY_QIDS, objectMapper.writeValueAsString(qids));
    } catch (Exception e) {
      LOG.warn("Failed to archive qid {} into summary", qid, e);
    }
    return result;
  }

  @VisibleForTesting
  public ProcessStatus mapRemoteState(String remoteState) {
    if (remoteState == null || remoteState.isEmpty()) {
      return ProcessStatus.UNKNOWN;
    }
    switch (remoteState.toUpperCase()) {
      case "WAITING":
        return ProcessStatus.PENDING;
      case "SUBMITTING":
      case "PENDING":
        return ProcessStatus.SUBMITTED;
      case "RUNNING":
        return ProcessStatus.RUNNING;
      case "SUCCEEDED":
        return ProcessStatus.SUCCESS;
      case "FAILED":
      case "SUBMIT_TIMEOUT":
        return ProcessStatus.FAILED;
      case "KILLED":
        return ProcessStatus.KILLED;
      default:
        LOG.warn("Unknown remote spark job state: {}", remoteState);
        return ProcessStatus.UNKNOWN;
    }
  }

  @VisibleForTesting
  public String buildSubmitRequestJson(TableProcess tableProcess) {
    return buildSubmitRequestJson(tableProcess, null);
  }

  protected String buildSubmitRequestJson(
      TableProcess tableProcess, @Nullable String submitIntentKey) {
    Preconditions.checkArgument(tableProcess != null, "Table process is required");
    Map<String, String> params = tableProcess.getProcessParameters();
    Preconditions.checkArgument(params != null, "Process parameters are required");

    String hql = params.get(PARAM_HQL);
    validateSparkSql(hql);
    String curUser =
        requireNonBlank(PARAM_CUR_USER, params.getOrDefault(PARAM_CUR_USER, executeUser));
    String tag =
        requireNonBlank(PARAM_SOURCE_TAG, params.getOrDefault(PARAM_SOURCE_TAG, sourceTag));
    int sparkVersion =
        requireInteger(
            PARAM_SPARK_VERSION, params.getOrDefault(PARAM_SPARK_VERSION, defaultSparkVersion));
    Preconditions.checkArgument(sparkVersion > 0, "sparkVersion must be positive");

    ObjectNode requestNode = objectMapper.createObjectNode();
    requestNode.put(PARAM_JOB_TYPE, "sql");
    requestNode.put(PARAM_HQL, prependDefaultSparkSessionSql(hql, sparkVersion));
    requestNode.put(PARAM_CUR_USER, curUser);
    requestNode.put(PARAM_SOURCE_TAG, tag);
    requestNode.put(PARAM_SPARK_VERSION, sparkVersion);

    putIfPresent(requestNode, params, PARAM_LOG_USER);
    putIfPresent(requestNode, params, PARAM_USER_NAME);
    putIfPresent(requestNode, params, PARAM_GROUP);
    putIfPresent(requestNode, params, PARAM_SCHEDULE_ID);
    if (!requestNode.has(PARAM_SCHEDULE_ID)
        && submitIntentKey != null
        && !CharMatcher.whitespace().matchesAllOf(submitIntentKey)) {
      requestNode.put(PARAM_SCHEDULE_ID, submitIntentKey);
    }
    putIfPresent(requestNode, params, PARAM_CONF);
    putIfPresent(requestNode, params, PARAM_CLIENT_IP);

    if (params.containsKey(PARAM_USER_ID)) {
      requestNode.put(PARAM_USER_ID, requireInteger(PARAM_USER_ID, params.get(PARAM_USER_ID)));
    }

    try {
      return objectMapper.writeValueAsString(requestNode);
    } catch (Exception e) {
      throw new RuntimeException("Failed to serialize submit request", e);
    }
  }

  /**
   * Escape the contents of an ordinary single-quoted Spark literal, without adding delimiters. See
   * https://spark.apache.org/docs/3.5.4/sql-ref-literals.html#string-literal
   */
  public static String escapeSqlLiteral(String value) {
    checkSqlText(value);
    return value.replace("\\", "\\\\").replace("'", "\\'");
  }

  /** Escape one identifier component for use between Spark backticks. */
  public static String escapeSqlIdentifier(String identifier) {
    checkSqlText(requireNonBlank("identifier", identifier));
    return identifier.replace("`", "``");
  }

  private static void checkSqlText(String text) {
    // Spark substitutes variables before parsing, including inside quoted text.
    Preconditions.checkArgument(
        text != null && text.indexOf('\0') < 0 && !text.contains("${"),
        "Spark SQL must not contain nulls or variable substitutions");
  }

  /**
   * Check statement boundaries without rewriting the frozen SQL. Allow session SET statements
   * followed by at most one CALL or legacy SELECT/SHOW query. Callers must still escape values when
   * constructing the SQL.
   */
  public static void validateSparkSql(String hql) {
    checkSqlText(requireNonBlank(PARAM_HQL, hql));
    String sql = CharMatcher.whitespace().trimFrom(hql);
    Matcher prefix = SQL_STATEMENT.matcher(sql);
    int start = 0;
    while (start < sql.length()) {
      Preconditions.checkArgument(
          prefix.region(start, sql.length()).lookingAt(), "Unsupported Spark SQL statement");
      String keyword = prefix.group(1);
      int end = statementEnd(sql, prefix.end());
      String body = CharMatcher.whitespace().trimFrom(sql.substring(prefix.end(), end));
      if ("CALL".equalsIgnoreCase(keyword)) {
        validateCallBody(body);
      } else if ("SET".equalsIgnoreCase(keyword)) {
        validateSetBody(body);
      }
      start = end + 1;
      Preconditions.checkArgument(
          start >= sql.length() || "SET".equalsIgnoreCase(keyword),
          "Only SET statements may precede another Spark SQL statement");
    }
  }

  private static void validateSetBody(String body) {
    for (int i = 0; i < body.length(); i++) {
      char c = body.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        i = quotedEnd(body, i);
      } else if (c == '=') {
        Preconditions.checkArgument(
            !CharMatcher.whitespace().trimFrom(body.substring(0, i)).isEmpty(),
            "Spark SET statement requires a non-empty key before '='");
        return;
      }
    }
  }

  private static void validateCallBody(String body) {
    int pos = parseDotSeparatedIdentifierEnd(body);
    pos = skipWhitespace(body, pos);
    Preconditions.checkArgument(
        pos < body.length() && body.charAt(pos) == '(',
        "Spark CALL statement requires procedure argument list");
    int closeParen = matchingParenEnd(body, pos);
    Preconditions.checkArgument(
        closeParen == body.length() - 1, "Unexpected trailing tokens after Spark CALL statement");
    String argsText = CharMatcher.whitespace().trimFrom(body.substring(pos + 1, closeParen));
    if (!argsText.isEmpty()) {
      validateCallArguments(argsText);
    }
  }

  private static int parseDotSeparatedIdentifierEnd(String s) {
    int pos = parseSingleIdentifierEnd(s, 0);
    while (pos < s.length() && s.charAt(pos) == '.') {
      pos++;
      pos = parseSingleIdentifierEnd(s, pos);
    }
    return pos;
  }

  private static int parseSingleIdentifierEnd(String s, int start) {
    Preconditions.checkArgument(start < s.length(), "Invalid Spark CALL identifier");
    if (s.charAt(start) == '`') {
      int end = readBacktickIdentifierEnd(s, start);
      Preconditions.checkArgument(
          !CharMatcher.whitespace().trimFrom(s.substring(start + 1, end)).isEmpty(),
          "Backtick identifier must not be blank");
      return end + 1;
    }
    Preconditions.checkArgument(
        isIdentifierStart(s.charAt(start)), "Invalid Spark CALL identifier");
    int i = start + 1;
    while (i < s.length() && isIdentifierPart(s.charAt(i))) {
      i++;
    }
    return i;
  }

  private static int readBacktickIdentifierEnd(String s, int start) {
    for (int i = start + 1; i < s.length(); i++) {
      if (s.charAt(i) == '`') {
        if (i + 1 < s.length() && s.charAt(i + 1) == '`') {
          i++;
        } else {
          return i;
        }
      }
    }
    throw new IllegalArgumentException("Unterminated backtick identifier in Spark SQL");
  }

  private static boolean isIdentifierStart(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
  }

  private static boolean isIdentifierPart(char c) {
    return isIdentifierStart(c) || (c >= '0' && c <= '9');
  }

  private static int skipWhitespace(String s, int pos) {
    while (pos < s.length() && CharMatcher.whitespace().matches(s.charAt(pos))) {
      pos++;
    }
    return pos;
  }

  private static int matchingParenEnd(String s, int openParen) {
    int depth = 1;
    for (int i = openParen + 1; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        i = quotedEnd(s, i);
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
        if (depth == 0) {
          return i;
        }
      }
    }
    throw new IllegalArgumentException("Unbalanced Spark CALL parentheses");
  }

  private static void validateCallArguments(String argsText) {
    int depth = 0;
    int argStart = 0;
    for (int i = 0; i < argsText.length(); i++) {
      char c = argsText.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        i = quotedEnd(argsText, i);
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
      } else if (c == ',' && depth == 0) {
        validateCallArgument(argsText.substring(argStart, i));
        argStart = i + 1;
      }
    }
    validateCallArgument(argsText.substring(argStart));
  }

  private static void validateCallArgument(String rawArg) {
    String arg = CharMatcher.whitespace().trimFrom(rawArg);
    Preconditions.checkArgument(!arg.isEmpty(), "Spark CALL argument must not be empty");
    int depth = 0;
    int arrowIdx = -1;
    for (int i = 0; i < arg.length(); i++) {
      char c = arg.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        i = quotedEnd(arg, i);
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
      } else if (depth == 0 && c == '=' && i + 1 < arg.length() && arg.charAt(i + 1) == '>') {
        Preconditions.checkArgument(
            arrowIdx < 0, "Spark CALL named argument must contain at most one '=>'");
        arrowIdx = i;
        i++;
      }
    }
    if (arrowIdx >= 0) {
      String paramName = CharMatcher.whitespace().trimFrom(arg.substring(0, arrowIdx));
      String paramValue = CharMatcher.whitespace().trimFrom(arg.substring(arrowIdx + 2));
      Preconditions.checkArgument(
          !paramName.isEmpty() && parseSingleIdentifierEnd(paramName, 0) == paramName.length(),
          "Invalid Spark CALL parameter name");
      Preconditions.checkArgument(
          !paramValue.isEmpty(), "Spark CALL named argument requires a value");
    }
  }

  private static int statementEnd(String sql, int start) {
    int depth = 0;
    int i = start;
    for (; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (c == ';') {
        break;
      } else if (c == '\'' || c == '"' || c == '`') {
        i = quotedEnd(sql, i);
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
        Preconditions.checkArgument(depth >= 0, "Unbalanced Spark SQL parentheses");
      } else if (sql.startsWith("--", i) || sql.startsWith("/*", i)) {
        throw new IllegalArgumentException("Unexpected comment in Spark SQL");
      }
    }
    Preconditions.checkArgument(depth == 0, "Unbalanced Spark SQL parentheses");
    return i;
  }

  private static int quotedEnd(String sql, int start) {
    // Spark raw strings and backtick identifiers do not use backslash escapes.
    // https://github.com/apache/spark/blob/v3.5.4/sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseLexer.g4
    char quote = sql.charAt(start);
    boolean raw = start > 0 && (sql.charAt(start - 1) == 'r' || sql.charAt(start - 1) == 'R');
    for (int i = start + 1; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (c == quote) {
        return i;
      }
      if (c == '\\' && quote != '`' && !raw) {
        i++;
      }
    }
    throw new IllegalArgumentException("Unterminated quoted text in Spark SQL");
  }

  private String prependDefaultSparkSessionSql(String hql, int sparkVersion) {
    String prefix = SPARK_SYNTAX_SESSION_SQL_PREFIX;
    if (sparkVersion == SPARK_VERSION_354) {
      prefix += " " + SPARK_354_SESSION_SQL_PREFIX;
    }
    prefix += " " + SPARK_PAIMON_SESSION_SQL_PREFIX;
    prefix += " " + SPARK_DYNAMIC_ALLOCATION_SQL_PREFIX;
    return prefix + "\n" + hql;
  }

  private String doSubmitPost(byte[] body) {
    HttpURLConnection connection = null;
    boolean requestDispatched = false;
    try {
      connection = openConnection(SUBMIT_PATH, "POST");
      connection.setRequestProperty("Content-Type", "application/json");
      connection.setDoOutput(true);
      connection.setFixedLengthStreamingMode(body.length);
      connection.connect();
      requestDispatched = true;
      try (OutputStream output = connection.getOutputStream()) {
        output.write(body);
      }
      int statusCode = connection.getResponseCode();
      String responseBody =
          readBody(statusCode >= 400 ? connection.getErrorStream() : connection.getInputStream());
      if (statusCode != HttpURLConnection.HTTP_OK) {
        String message =
            String.format("HTTP %s returned status %d: %s", SUBMIT_PATH, statusCode, responseBody);
        if (statusCode == 429) {
          throw new RemoteSubmitRejectedBeforeDispatchException(message, true);
        }
        if (statusCode >= 400 && statusCode < 500 && statusCode != 408) {
          throw RemoteSubmitRejectedBeforeDispatchException.nonRetryable(message);
        }
        throw new RuntimeException(message);
      }
      return responseBody;
    } catch (RemoteSubmitRejectedBeforeDispatchException e) {
      throw e;
    } catch (UnknownHostException
        | ConnectException
        | NoRouteToHostException
        | SocketTimeoutException e) {
      if (!requestDispatched) {
        throw new RemoteSubmitRejectedBeforeDispatchException(
            "HTTP POST " + SUBMIT_PATH + " failed before dispatch: " + e.getMessage(), e, true);
      }
      throw new RuntimeException("HTTP POST " + SUBMIT_PATH + " failed", e);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("HTTP POST " + SUBMIT_PATH + " failed", e);
    } finally {
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  private String doPost(String path, byte[] body) {
    HttpURLConnection connection = null;
    try {
      connection = openConnection(path, "POST");
      connection.setRequestProperty("Content-Type", "application/json");
      connection.setDoOutput(true);
      connection.setFixedLengthStreamingMode(body.length);
      try (OutputStream output = connection.getOutputStream()) {
        output.write(body);
      }
      return readResponse(path, connection);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("HTTP POST " + path + " failed", e);
    } finally {
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  protected String doGet(String path) {
    HttpURLConnection connection = null;
    try {
      connection = openConnection(path, "GET");
      return readResponse(path, connection);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("HTTP GET " + path + " failed", e);
    } finally {
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  protected HttpURLConnection openConnection(String path, String method) throws IOException {
    HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl + path).openConnection();
    connection.setRequestMethod(method);
    connection.setConnectTimeout(connectTimeoutMs);
    connection.setReadTimeout(readTimeoutMs);
    return connection;
  }

  private String readResponse(String path, HttpURLConnection connection) throws IOException {
    int statusCode = connection.getResponseCode();
    String body =
        readBody(statusCode >= 400 ? connection.getErrorStream() : connection.getInputStream());
    if (statusCode != HttpURLConnection.HTTP_OK) {
      throw new RuntimeException(
          String.format("HTTP %s returned status %d: %s", path, statusCode, body));
    }
    return body;
  }

  private String readBody(InputStream inputStream) throws IOException {
    if (inputStream == null) {
      return "";
    }
    StringBuilder builder = new StringBuilder();
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        builder.append(line);
      }
    }
    return builder.toString();
  }

  protected JsonNode parseResponse(String responseBody) {
    try {
      return objectMapper.readTree(responseBody);
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse response: " + responseBody, e);
    }
  }

  private void putIfPresent(ObjectNode node, Map<String, String> params, String key) {
    String value = params.get(key);
    if (value != null && !value.isEmpty()) {
      node.put(key, value);
    }
  }

  private static String requireNonBlank(String key, String value) {
    Preconditions.checkArgument(
        value != null && !CharMatcher.whitespace().matchesAllOf(value),
        "Parameter '%s' is required",
        key);
    return value;
  }

  private static int requireInteger(String key, String value) {
    try {
      return Integer.parseInt(CharMatcher.whitespace().trimFrom(requireNonBlank(key, value)));
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Parameter '" + key + "' must be an integer", e);
    }
  }

  private static int parseInt(String value, int defaultValue) {
    if (value == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }
}
