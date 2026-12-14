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

package org.apache.amoro.server.dashboard;

import static io.javalin.apibuilder.ApiBuilder.delete;
import static io.javalin.apibuilder.ApiBuilder.get;
import static io.javalin.apibuilder.ApiBuilder.path;
import static io.javalin.apibuilder.ApiBuilder.post;
import static io.javalin.apibuilder.ApiBuilder.put;

import io.javalin.apibuilder.EndpointGroup;
import io.javalin.config.StaticFilesConfig;
import io.javalin.http.ContentType;
import io.javalin.http.Context;
import io.javalin.http.HandlerType;
import io.javalin.http.Header;
import io.javalin.http.HttpStatus;
import org.apache.amoro.Constants;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingService;
import org.apache.amoro.authentication.PasswdAuthenticationProvider;
import org.apache.amoro.authentication.TokenAuthenticationProvider;
import org.apache.amoro.client.OptimizingClientPools;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.exception.ForbiddenException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.SignatureCheckException;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.AmoroServiceContainer;
import org.apache.amoro.server.RestCatalogService;
import org.apache.amoro.server.authentication.HttpAuthenticationFactory;
import org.apache.amoro.server.authorization.AuthorizationRequest;
import org.apache.amoro.server.authorization.CasbinAuthorizationManager;
import org.apache.amoro.server.authorization.DashboardPrivilegeMapper;
import org.apache.amoro.server.authorization.RoleResolver;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.dashboard.controller.ApiTokenController;
import org.apache.amoro.server.dashboard.controller.CatalogController;
import org.apache.amoro.server.dashboard.controller.HealthCheckController;
import org.apache.amoro.server.dashboard.controller.LoginController;
import org.apache.amoro.server.dashboard.controller.OptimizerController;
import org.apache.amoro.server.dashboard.controller.OptimizerGroupController;
import org.apache.amoro.server.dashboard.controller.OverviewController;
import org.apache.amoro.server.dashboard.controller.PlatformFileInfoController;
import org.apache.amoro.server.dashboard.controller.ProcessController;
import org.apache.amoro.server.dashboard.controller.TableController;
import org.apache.amoro.server.dashboard.controller.VersionController;
import org.apache.amoro.server.dashboard.response.ErrorResponse;
import org.apache.amoro.server.dashboard.utils.AmsUtil;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.thrift.org.apache.thrift.TException;
import org.apache.ibatis.session.SqlSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.Collections;
import java.util.Objects;
import java.util.function.Supplier;

public class DashboardServer {

  public static final Logger LOG = LoggerFactory.getLogger(DashboardServer.class);

  private static final String AUTH_TYPE_BASIC = "basic";
  private static final String AUTH_TYPE_JWT = "jwt";
  private static final String X_REQUEST_SOURCE_HEADER = "X-Request-Source";
  private static final String X_REQUEST_SOURCE_WEB = "Web";
  private static final String LOGIN_REQUIRED_MESSAGE = "Please login first";
  private static final String NO_PERMISSION_MESSAGE = "No permission";
  private final CatalogController catalogController;
  private final HealthCheckController healthCheckController;
  private final LoginController loginController;
  private final OptimizerGroupController optimizerGroupController;
  private final OptimizerController optimizerController;
  private final PlatformFileInfoController platformFileInfoController;
  private final ProcessController processController;
  private final TableController tableController;
  private final VersionController versionController;
  private final OverviewController overviewController;
  private final ApiTokenController apiTokenController;

  private final PasswdAuthenticationProvider basicAuthProvider;
  private final TokenAuthenticationProvider jwtAuthProvider;
  private final String proxyClientIpHeader;
  private final CasbinAuthorizationManager authorizationManager;
  private final DashboardPrivilegeMapper privilegeMapper;

  public DashboardServer(
      Configurations serviceConfig,
      CatalogManager catalogManager,
      TableManager tableManager,
      OptimizerManager optimizerManager,
      AmoroServiceContainer ams) {
    this(serviceConfig, catalogManager, tableManager, optimizerManager, ams, null);
  }

  public DashboardServer(
      Configurations serviceConfig,
      CatalogManager catalogManager,
      TableManager tableManager,
      OptimizerManager optimizerManager,
      AmoroServiceContainer ams,
      UnifiedProcessCancelService cancelService) {
    PlatformFileManager platformFileManager = new PlatformFileManager();
    this.catalogController = new CatalogController(catalogManager, platformFileManager);
    this.healthCheckController = new HealthCheckController(ams);
    RoleResolver roleResolver = new RoleResolver(serviceConfig);
    this.authorizationManager = new CasbinAuthorizationManager(serviceConfig);
    this.loginController = new LoginController(serviceConfig, roleResolver, authorizationManager);
    this.optimizerGroupController = new OptimizerGroupController(tableManager, optimizerManager);
    this.optimizerController = new OptimizerController(optimizerManager);
    this.platformFileInfoController = new PlatformFileInfoController(platformFileManager);
    ServerTableDescriptor tableDescriptor =
        new ServerTableDescriptor(catalogManager, tableManager, serviceConfig);
    UnifiedProcessCancelService effectiveCancelService =
        cancelService != null ? cancelService : createCancelService(serviceConfig, ams);
    this.processController = new ProcessController(tableManager, effectiveCancelService);
    this.tableController =
        new TableController(
            catalogManager, tableManager, tableDescriptor, serviceConfig, ams::getTableService);
    this.versionController = new VersionController();
    OverviewManager manager = new OverviewManager(serviceConfig, ams::getTableService);
    this.overviewController = new OverviewController(manager);
    APITokenManager apiTokenManager = new APITokenManager();
    this.apiTokenController = new ApiTokenController(apiTokenManager);
    this.privilegeMapper = new DashboardPrivilegeMapper();

    String authType = serviceConfig.get(AmoroManagementConf.HTTP_SERVER_REST_AUTH_TYPE);
    this.basicAuthProvider =
        AUTH_TYPE_BASIC.equalsIgnoreCase(authType)
            ? HttpAuthenticationFactory.getPasswordAuthenticationProvider(
                serviceConfig.get(AmoroManagementConf.HTTP_SERVER_AUTH_BASIC_PROVIDER),
                serviceConfig)
            : null;
    this.jwtAuthProvider =
        AUTH_TYPE_JWT.equalsIgnoreCase(authType)
            ? HttpAuthenticationFactory.getBearerAuthenticationProvider(
                serviceConfig.get(AmoroManagementConf.HTTP_SERVER_AUTH_JWT_PROVIDER), serviceConfig)
            : null;
    this.proxyClientIpHeader =
        serviceConfig.get(AmoroManagementConf.HTTP_SERVER_PROXY_CLIENT_IP_HEADER);
  }

  private volatile String indexHtml = null;
  // read index.html content
  public String getIndexFileContent() {
    if (indexHtml == null) {
      synchronized (this) {
        if (indexHtml == null) {
          try (InputStream inputStream =
              DashboardServer.class.getClassLoader().getResourceAsStream("static/index.html")) {
            Preconditions.checkNotNull(inputStream, "Cannot find index file.");
            try (InputStreamReader isr =
                    new InputStreamReader(inputStream, StandardCharsets.UTF_8);
                BufferedReader br = new BufferedReader(isr)) {
              StringBuilder sb = new StringBuilder();
              // readLine() removes terminators and can break inline JavaScript and comments.
              // Preserve UTF-8 text exactly, including CR/LF and significant HTML whitespace.
              // https://docs.oracle.com/javase/8/docs/api/java/io/BufferedReader.html#readLine--
              char[] buffer = new char[4096];
              int count;
              while ((count = br.read(buffer)) != -1) {
                sb.append(buffer, 0, count);
              }
              indexHtml = sb.toString();
            }
          } catch (IOException e) {
            throw new UncheckedIOException("Load index html failed", e);
          }
        }
      }
    }
    return indexHtml;
  }

  public static void configureStaticFiles(StaticFilesConfig files) {
    addStaticDirectory(files, "/static", "max-age=0");
    addStaticDirectory(files, "/META-INF/resources/webjars", "max-age=0");
    // Javalin uses this directory (without a leading slash) to resolve /webjars/... URLs.
    addStaticDirectory(files, "META-INF/resources/webjars", "max-age=31622400");
  }

  private static void addStaticDirectory(
      StaticFilesConfig files, String directory, String cacheControl) {
    files.add(
        config -> {
          config.directory = directory;
          config.headers = Collections.singletonMap(Header.CACHE_CONTROL, cacheControl);
          // Preserve the JavaScript media type served by Jetty 9.
          config.mimeTypes.add(ContentType.JAVASCRIPT_LEGACY, "js");
        });
  }

  public EndpointGroup endpoints() {
    return () -> {
      /*backend routers*/
      path(
          "",
          () -> {
            get(
                "/swagger-docs",
                ctx -> {
                  InputStream openapiStream =
                      getClass().getClassLoader().getResourceAsStream("openapi/openapi.yaml");
                  if (openapiStream == null) {
                    ctx.status(404).result("OpenAPI specification file not found");
                  } else {
                    ctx.result(openapiStream);
                  }
                });
            // static files
            get(
                "/{page}",
                ctx -> {
                  String fileName = ctx.pathParam("page");
                  if (fileName.endsWith("ico")) {
                    ctx.contentType(ContentType.IMAGE_ICO);
                    ctx.result(
                        Objects.requireNonNull(
                            DashboardServer.class
                                .getClassLoader()
                                .getResourceAsStream("static/" + fileName)));
                  } else {
                    ctx.html(getIndexFileContent());
                  }
                });
            get("/hive-tables/upgrade", ctx -> ctx.html(getIndexFileContent()));
          });

      // for dashboard api
      path(
          "/api/ams/v1",
          () -> {
            // login controller
            get("/login/current", loginController::getCurrent);
            post("/login", loginController::login);
            post("/logout", loginController::logout);
          });

      // for open api
      path("/api/ams/v1", apiGroup());
    };
  }

  private EndpointGroup apiGroup() {
    return () -> {
      // table apis
      path(
          "/tables",
          () -> {
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/details",
                tableController::getTableDetail);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/hive/details",
                tableController::getHiveTableDetail);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/upgrade",
                tableController::upgradeHiveTable);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/upgrade/status",
                tableController::getUpgradeStatus);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes",
                tableController::getOptimizingProcesses);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/error",
                tableController::getOptimizingProcessError);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-types",
                tableController::getOptimizingTypes);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/tasks",
                tableController::getOptimizingProcessTasks);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/tasks/{taskId}/error",
                tableController::getOptimizingTaskError);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/snapshots",
                tableController::getTableSnapshots);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/snapshots/{snapshotId}/detail",
                tableController::getSnapshotDetail);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/partitions",
                tableController::getTablePartitions);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/partitions/{partition}/files",
                tableController::getPartitionFileListInfo);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/operations",
                tableController::getTableOperations);
            get("/catalogs/{catalog}/dbs/{db}/tables/{table}/tags", tableController::getTableTags);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/tags",
                tableController::createTableTag);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/tags/{sourceName}/copy",
                tableController::copyTableTag);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/tags/{name}/retention",
                tableController::updateTableTagRetention);
            delete(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/tags/{name}",
                tableController::deleteTableTag);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/branches",
                tableController::getTableBranches);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/consumers",
                tableController::getTableConsumerInfos);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/cancel",
                processController::cancelProcess);
            get(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/processes",
                processController::getTableProcesses);
            post(
                "/catalogs/{catalog}/dbs/{db}/tables/{table}/processes/{processId}/cancel",
                processController::cancelProcess);
          });
      get("/upgrade/properties", tableController::getUpgradeHiveTableProperties);

      // catalog apis
      path(
          "/catalogs",
          () -> {
            get("/{catalog}/databases/{db}/tables", tableController::getTableList);
            get("/{catalog}/databases", tableController::getDatabaseList);
            get("", tableController::getCatalogs);
            post("", catalogController::createCatalog);
            get("metastore/types", catalogController::getCatalogTypeList);
            get("metastore/{type}/table-formats", catalogController::getMetastoreTableFormats);
            get("metastore/{type}/storage-types", catalogController::getMetastoreStorageTypes);
            get("/{catalogName}", catalogController::getCatalogDetail);
            delete("/{catalogName}", catalogController::deleteCatalog);
            put("/{catalogName}", catalogController::updateCatalog);
            get("/{catalogName}/delete/check", catalogController::catalogDeleteCheck);
          });

      // optimizing api
      path(
          "/optimize",
          () -> {
            get("/actions", optimizerGroupController::getActions);
            get(
                "/optimizerGroups/{optimizerGroup}/tables",
                optimizerGroupController::getOptimizerTables);
            get(
                "/optimizerGroups/{optimizerGroup}/optimizers",
                optimizerGroupController::getOptimizers);
            get("/optimizerGroups", optimizerGroupController::getOptimizerGroups);
            get(
                "/optimizerGroups/{optimizerGroup}/info",
                optimizerGroupController::getOptimizerGroupInfo);
            post(
                "/optimizerGroups/{optimizerGroup}/optimizers",
                optimizerGroupController::scaleOutOptimizer);
            post("/optimizers", optimizerController::createOptimizer);
            delete("/optimizers/{jobId}", optimizerController::releaseOptimizer);
            get("/resourceGroups", optimizerGroupController::getResourceGroup);
            post("/resourceGroups", optimizerGroupController::createResourceGroup);
            put("/resourceGroups", optimizerGroupController::updateResourceGroup);
            delete(
                "/resourceGroups/{resourceGroupName}",
                optimizerGroupController::deleteResourceGroup);
            get(
                "/resourceGroups/{resourceGroupName}/delete/check",
                optimizerGroupController::deleteCheckResourceGroup);
            get("/containers/get", optimizerGroupController::getContainers);
          });

      // file apis
      post("/files", platformFileInfoController::uploadFile);

      // health api
      get("/health/status", healthCheckController::healthCheck);

      // version api
      get("/versionInfo", versionController::getVersionInfo);

      // overview apis
      path(
          "/overview",
          () -> {
            get("/summary", overviewController::getSummary);
            get("/resource", overviewController::getResourceUsageHistory);
            get("/optimizing", overviewController::getOptimizingStatus);
            get("/dataSize", overviewController::getDataSizeHistory);
            get("/top", overviewController::getTopTables);
          });

      // api token apis
      path(
          "/api/token",
          () -> {
            post("/create", apiTokenController::createApiToken);
            post("/delete", apiTokenController::deleteApiToken);
            get("/info", apiTokenController::getApiTokens);
            post("/calculate/signature", apiTokenController::calculateSignature);
            post("/calculate/encryptString", apiTokenController::getEncryptStringFromQueryParam);
          });
    };
  }

  public void preHandleRequest(Context ctx) {
    // Preflight OPTIONS requests carry no credentials and have no side effects; CORS handling is
    // done by CorsBeforeHandler plus the options terminator route registered in
    // AmoroServiceContainer. Bypassing auth here keeps preflight responses a 2xx contract that
    // does not depend on the exception pipeline's default status behavior.
    if (ctx.method() == HandlerType.OPTIONS) {
      return;
    }
    String uriPath = ctx.path();
    if (inWhiteList(uriPath)) {
      return;
    }
    String requestSource = ctx.header(X_REQUEST_SOURCE_HEADER);
    boolean isWebRequest = X_REQUEST_SOURCE_WEB.equalsIgnoreCase(requestSource);

    if (isWebRequest) {
      LoginController.SessionInfo user = ctx.sessionAttribute("user");
      if (user == null) {
        throw new ForbiddenException(LOGIN_REQUIRED_MESSAGE);
      }
      if (authorizationManager.isAuthorizationEnabled()) {
        AuthorizationRequest request =
            privilegeMapper
                .resolve(ctx)
                .orElseThrow(
                    () ->
                        new ForbiddenException(
                            "No authorization mapping for request: "
                                + ctx.method()
                                + " "
                                + uriPath));
        if (!authorizationManager.authorize(user.getRoles(), request)) {
          LOG.warn(
              "Reject unauthorized request for user {}, URI: {}, method: {}, roles: {}",
              user.getUserName(),
              uriPath,
              ctx.method(),
              user.getRoles());
          throw new ForbiddenException(NO_PERMISSION_MESSAGE);
        }
      }
      return;
    }
    if (null != basicAuthProvider || null != jwtAuthProvider) {
      Principal authPrincipal;
      if (null != basicAuthProvider) {
        authPrincipal =
            basicAuthProvider.authenticate(
                HttpAuthenticationFactory.getPasswordCredential(ctx, proxyClientIpHeader));
      } else {
        authPrincipal =
            jwtAuthProvider.authenticate(
                HttpAuthenticationFactory.getBearerTokenCredential(ctx, proxyClientIpHeader));
      }
      LOG.info(
          "Authenticated principal: {}, URI: {}",
          authPrincipal != null ? authPrincipal.getName() : "null",
          uriPath);
    } else {
      apiTokenController.checkApiToken(ctx);
    }
  }

  public void handleException(Exception e, Context ctx) {
    if (e instanceof ForbiddenException) {
      // request doesn't start with /ams is  page request. we return index.html
      if (!ctx.req().getRequestURI().startsWith("/api/ams")) {
        ctx.html(getIndexFileContent());
      } else {
        ctx.json(new ErrorResponse(HttpStatus.FORBIDDEN, e.getMessage(), ""));
      }
    } else if (e instanceof SignatureCheckException) {
      ctx.json(new ErrorResponse(HttpStatus.FORBIDDEN, "Signature check failed", ""));
    } else if (e instanceof ObjectNotExistsException) {
      ctx.json(new ErrorResponse(HttpStatus.NOT_FOUND, e.getMessage(), ""));
    } else if (e instanceof IllegalArgumentException) {
      ctx.json(new ErrorResponse(HttpStatus.BAD_REQUEST, e.getMessage(), ""));
    } else if (e instanceof UnifiedProcessCancelService.NonLocalShardException) {
      ctx.json(new ErrorResponse(HttpStatus.CONFLICT, e.getMessage(), ""));
    } else {
      ctx.json(new ErrorResponse(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage(), ""));
    }
    LOG.error("An error occurred while processing the url:{}", ctx.url(), e);
  }

  private static UnifiedProcessCancelService createCancelService(
      Configurations serviceConfig, AmoroServiceContainer ams) {
    Supplier<TableService> tableServiceSupplier = ams == null ? () -> null : ams::getTableService;
    return UnifiedProcessCancelService.builder()
        .maxRetryCount(
            Math.max(
                0,
                serviceConfig.get(
                    AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT)))
        .shardOwnershipVerifier(tableId -> isLocalShardOwned(ams, serviceConfig, tableId))
        .optimizingCanceller(
            (tableId, processId) -> {
              OptimizingService.Iface client =
                  OptimizingClientPools.getClient(
                      AmsUtil.getAMSThriftAddress(
                          serviceConfig, Constants.THRIFT_OPTIMIZING_SERVICE_NAME));
              try {
                return client.cancelProcess(processId);
              } catch (TException e) {
                throw new IllegalStateException(
                    "Failed to cancel optimizing process:" + e.getMessage(), e);
              }
            })
        .tableMailboxWaker(
            tableId -> {
              TableRuntime runtime =
                  TableService.getRuntimeIfReady(tableServiceSupplier.get(), tableId);
              if (runtime instanceof DefaultTableRuntime) {
                ((DefaultTableRuntime) runtime).requestManagedEvaluation();
              }
            })
        .build();
  }

  private static boolean isLocalShardOwned(
      @Nullable AmoroServiceContainer ams, Configurations serviceConfig, long tableId) {
    TableService tableService = ams == null ? null : ams.getTableService();
    if (tableService == null) {
      return false;
    }
    if (tableService instanceof DefaultTableService) {
      DefaultTableService defaultTableService = (DefaultTableService) tableService;
      if (!defaultTableService.isInitialized()) {
        return false;
      }
      if (!serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)) {
        return true;
      }
      TableRuntime runtime = defaultTableService.getRuntime(tableId);
      if (runtime == null || !defaultTableService.isCurrentRuntime(runtime)) {
        return false;
      }
      try {
        if (defaultTableService.ownsCurrentShard(runtime)) {
          return true;
        }
      } catch (RuntimeException unavailable) {
        LOG.warn("Failed to verify local shard ownership for table {}", tableId, unavailable);
        return false;
      }
      // In master-slave mode, fail closed on migration/unload/unknown ownership. Unbucketed
      // fallback is permitted only when this node is the verified HA leader and the current runtime
      // and persisted runtime row are confirmed present and unbucketed.
      if (ams.getHaState() != AmoroServiceContainer.HAState.LEADER
          || !defaultTableService.isCurrentRuntime(runtime)) {
        return false;
      }
      try {
        if (defaultTableService.getCurrentRuntimeBucketId(runtime).isPresent()
            || !defaultTableService.isCurrentRuntime(runtime)) {
          return false;
        }
        return isUnbucketedRuntimePresentInDb(tableId);
      } catch (RuntimeException unavailable) {
        LOG.warn("Failed to verify unbucketed runtime state for table {}", tableId, unavailable);
        return false;
      }
    }
    return !serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)
        && tableService.getRuntime(tableId) != null;
  }

  private static boolean isUnbucketedRuntimePresentInDb(long tableId) {
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
      TableRuntimeMeta meta = session.getMapper(TableRuntimeMapper.class).selectRuntime(tableId);
      return meta != null && (meta.getBucketId() == null || meta.getBucketId().trim().isEmpty());
    }
  }

  /** Preserve endpoint-local typed errors instead of overwriting their outcome in Javalin. */
  public static void handleHttpError(Context ctx, HttpStatus status, String message) {
    if (!Boolean.TRUE.equals(ctx.attribute(ErrorResponse.HTTP_ERROR_HANDLED))) {
      ctx.json(new ErrorResponse(status, message, ""));
    }
  }

  private static final String[] URL_WHITE_LIST = {
    "/api/ams/v1/versionInfo",
    "/api/ams/v1/login",
    "/api/ams/v1/health/status",
    "/api/ams/v1/login/current",
    "/",
    "/overview",
    "/introduce",
    "/tables",
    "/optimizers",
    "/login",
    "/hive-tables/upgrade",
    "/hive-tables",
    "/index.html",
    "/favicon.ico",
    "/assets/*",
    "/openapi-ui",
    "/openapi-ui/*",
    "/swagger-docs",
    "/api/ams/v1/api/token/calculate/signature",
    "/api/ams/v1/api/token/calculate/encryptString",
    RestCatalogService.ICEBERG_REST_API_PREFIX + "/*"
  };

  private static boolean inWhiteList(String uri) {
    for (String item : URL_WHITE_LIST) {
      if (item.endsWith("*")) {
        if (uri.startsWith(item.substring(0, item.length() - 1))) {
          return true;
        }
      } else {
        if (uri.equals(item)) {
          return true;
        }
      }
    }
    return false;
  }
}
