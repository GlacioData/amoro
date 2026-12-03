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

package org.apache.amoro.producer.core

import java.util.Locale

import scala.util.control.NonFatal

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf
import org.slf4j.LoggerFactory

import org.apache.amoro.producer.spi.{ActionConfig, LakeFormatAdapter, ProducerAction, ProducerRuntimeValidationException}

object ProducerApp {

  private val log = LoggerFactory.getLogger("org.apache.amoro.producer.core.ProducerApp")

  def run(args: Array[String], adapters: Seq[LakeFormatAdapter]): Unit = {
    val code = runInternal(args, adapters)
    if (code != 0) {
      sys.exit(code)
    }
  }

  def runInternal(
      args: Array[String],
      adapters: Seq[LakeFormatAdapter],
      sparkBuilder: () => SparkSession): Int =
    runInternal(args, adapters, _ => sparkBuilder())

  def runInternal(
      args: Array[String],
      adapters: Seq[LakeFormatAdapter],
      sparkBuilder: Map[String, String] => SparkSession = createSparkSession): Int = {
    val peek = ProducerCliParser.peek(args)
    if (peek.help) {
      printUsage(adapters, peek)
      return 0
    }

    val (adapter, action, actionConfig, common) =
      try {
        val format =
          peek.format.getOrElse {
            throw new IllegalArgumentException("--format must be specified")
          }
        val actionName =
          peek.action.getOrElse {
            throw new IllegalArgumentException("--action must be specified")
          }
        val resolvedAdapter = resolveAdapter(format, adapters)
        val resolvedAction = resolveAction(resolvedAdapter, actionName)
        val commandLine = ProducerCliParser.parseMerged(resolvedAction.options, args)
        val parsedCommon = ProducerCliParser.parseCommon(commandLine)
        val parsedActionConfig = resolvedAction.parse(commandLine)
        resolvedAction.validate(parsedCommon, parsedActionConfig)
        TableResolver.validateTargetOptions(parsedCommon)
        (resolvedAdapter, resolvedAction, parsedActionConfig, parsedCommon)
      } catch {
        case exception: ProducerCliParseException =>
          printUsage(adapters, peek)
          println(s"参数错误: ${exception.getMessage}")
          return 2
        case exception: IllegalArgumentException =>
          printUsage(adapters, peek)
          println(s"参数错误: ${exception.getMessage}")
          return 2
      }

    var spark: SparkSession = null
    var stopSpark = true
    try {
      val overrides = action.sparkConfOverrides(actionConfig)
      overrides.toSeq.sortBy(_._1).foreach { case (key, value) =>
        println(s"Producer Spark configuration override: $key=$value")
      }
      val previousEnv = SparkEnv.get
      spark = sparkBuilder(overrides)
      // A reused context belongs to the caller, including one rejected by runtime validation.
      stopSpark = overrides.isEmpty || previousEnv == null || (previousEnv ne SparkEnv.get)
      val context = ProducerContext(spark, common, adapter)
      action.validateRuntime(context, actionConfig)
      logSparkCatalogContext(spark, common)
      val targets = TableResolver.resolveTargets(spark, adapter, common)
      log.info(
        "Resolved producer targets: format={}, action={}, catalog={}, database={}, table={}, regex={}, count={}",
        common.format,
        common.action,
        common.catalogName,
        common.databaseName.getOrElse(""),
        common.tableName.getOrElse(""),
        common.tableNameRegex.getOrElse(""),
        Int.box(targets.size))
      printTargets(common, targets)
      val results = executeTables(context, action, actionConfig, targets)
      val summary = printSummary(common, results, targets.size)
      if (summary.failedTables.nonEmpty) {
        log.warn(
          "Producer run finished with failed tables: catalog={}, action={}, success={}, failed={}, skipped={}",
          common.catalogName,
          common.action,
          Int.box(summary.successTables.size),
          Int.box(summary.failedTables.size),
          Int.box(summary.skippedTables.size))
        1
      } else {
        log.info(
          "Producer run finished: catalog={}, action={}, success={}, failed={}, skipped={}",
          common.catalogName,
          common.action,
          Int.box(summary.successTables.size),
          Int.box(summary.failedTables.size),
          Int.box(summary.skippedTables.size))
        0
      }
    } catch {
      case exception: ProducerRuntimeValidationException =>
        println(s"运行配置错误: ${exception.getMessage}")
        2
      case NonFatal(exception) =>
        println(s"执行失败: ${exception.getClass.getSimpleName}: ${exception.getMessage}")
        1
    } finally {
      if (spark != null && stopSpark) {
        spark.stop()
      }
    }
  }

  private def createSparkSession(overrides: Map[String, String]): SparkSession = {
    val builder = SparkSession.builder()
    val existingSession = SparkSession.getActiveSession
      .orElse(SparkSession.getDefaultSession)
      .filter(session => Option(session.sparkContext).exists(!_.isStopped))
    if (existingSession.isEmpty) {
      // Enable Hive metastore support automatically when Spark Hive classes are on the classpath,
      // so SparkGenericCatalog (spark_catalog) delegates to Hive instead of InMemoryCatalog.
      // https://spark.apache.org/docs/3.5.4/sql-data-sources-hive-tables.html
      configureHiveSupport(
        builder,
        overrides = overrides,
        activeContextConf = Option(SparkEnv.get).map(_.conf))
    } else {
      log.debug("Reusing existing SparkSession; skipping enableHiveSupport()")
    }
    overrides.foreach { case (key, value) => builder.config(key, value) }
    builder.getOrCreate()
  }

  private[core] def configureHiveSupport(
      builder: SparkSession.Builder,
      conf: SparkConf = new SparkConf(),
      enableHive: SparkSession.Builder => Unit = _.enableHiveSupport(),
      overrides: Map[String, String] = Map.empty,
      activeContextConf: Option[SparkConf] = None): Boolean = {
    val key = "spark.sql.catalogImplementation"
    val explicitImpl = overrides
      .get(key)
      .orElse(activeContextConf.flatMap(_.getOption(key)))
      .orElse(conf.getOption(key))
      .map(_.trim.toLowerCase(Locale.ROOT))
    explicitImpl match {
      case Some("hive") | None =>
        try {
          enableHive(builder)
          log.info(
            "Enabled Spark Hive support (explicit catalogImplementation={})",
            explicitImpl.getOrElse("unset"))
          true
        } catch {
          case error: IllegalArgumentException =>
            log.warn(
              "Could not enable Spark Hive support (explicit catalogImplementation={}, errorClass={}): {}",
              explicitImpl.getOrElse("unset"),
              error.getClass.getSimpleName,
              Option(error.getMessage).getOrElse(""))
            false
        }
      case Some(other) =>
        log.info(
          "Using explicit spark.sql.catalogImplementation={}; skipping enableHiveSupport()",
          other)
        false
    }
  }

  private[producer] def withActiveSession[T](spark: SparkSession)(body: => T): T = {
    if (spark == null) return body
    val previous = SparkSession.getActiveSession
    SparkSession.setActiveSession(spark)
    try {
      Option(spark.sessionState).flatMap(state => Option(state.conf)) match {
        case Some(conf) => SQLConf.withExistingConf(conf)(body)
        case None => body
      }
    } finally {
      previous match {
        case Some(session) => SparkSession.setActiveSession(session)
        case None => SparkSession.clearActiveSession()
      }
    }
  }

  private[producer] def describeCatalogContext(
      spark: SparkSession,
      catalogName: String): (String, String, String) = {
    if (spark == null) return ("unavailable", "unavailable", "unavailable")
    withActiveSession(spark) {
      val sessionConf = Option(spark.sessionState).flatMap(state => Option(state.conf))
      val sparkConf = Option(spark.sparkContext).map(_.getConf)
      val catalogImpl = sessionConf
        .map(_.getConfString("spark.sql.catalogImplementation", "in-memory"))
        .orElse(sparkConf.map(_.get("spark.sql.catalogImplementation", "in-memory")))
        .getOrElse("unavailable")
      val defaultCatalog = sessionConf
        .map(_.getConfString("spark.sql.defaultCatalog", "spark_catalog"))
        .orElse(sparkConf.map(_.get("spark.sql.defaultCatalog", "spark_catalog")))
        .getOrElse("unavailable")
      val catalogClass =
        try {
          Option(spark.sessionState)
            .map(_.catalogManager.catalog(catalogName).getClass.getName)
            .getOrElse("unavailable")
        } catch {
          case NonFatal(error) => s"unavailable(${error.getClass.getSimpleName})"
        }
      (catalogClass, catalogImpl, defaultCatalog)
    }
  }

  private def logSparkCatalogContext(spark: SparkSession, common: CommonProducerConfig): Unit = {
    if (spark == null) return
    try {
      val (catalogClass, catalogImpl, defaultCatalog) =
        describeCatalogContext(spark, common.catalogName)
      log.info(
        "Spark catalog context: targetCatalog={}, catalogClass={}, catalogImplementation={}, defaultCatalog={}",
        common.catalogName,
        catalogClass,
        catalogImpl,
        defaultCatalog)
    } catch {
      case NonFatal(error) =>
        log.debug("Failed to inspect Spark catalog context: {}", error.getClass.getSimpleName)
    }
  }

  def resolveAdapter(format: String, adapters: Seq[LakeFormatAdapter]): LakeFormatAdapter = {
    val normalizedFormat = normalize(format)
    requireUniqueNormalizedKeys(
      values = adapters.map(_.format),
      duplicatedMessage =
        duplicate => s"Duplicate lakehouse format after normalization: $duplicate")
    adapters
      .find(adapter => normalize(adapter.format) == normalizedFormat)
      .getOrElse {
        throw new IllegalArgumentException(
          s"Unsupported lakehouse format: $format. Available formats: ${adapters.map(_.format).mkString(", ")}")
      }
  }

  def resolveAction(adapter: LakeFormatAdapter, actionName: String): ProducerAction = {
    val normalizedAction = normalize(actionName)
    val actions = adapter.actions
    val availableActions = actions.map(_.name).mkString(", ")
    requireUniqueNormalizedKeys(
      values = actions.map(_.name),
      duplicatedMessage = duplicate =>
        s"Duplicate action name after normalization for format '${adapter.format}': $duplicate")
    actions
      .find(action => normalize(action.name) == normalizedAction)
      .getOrElse {
        throw new IllegalArgumentException(
          s"Unsupported action '$actionName' for format '${adapter.format}'. Available actions: $availableActions")
      }
  }

  def executeOneTableWithRetry(
      context: ProducerContext,
      action: ProducerAction,
      actionConfig: ActionConfig,
      table: TargetTable): ActionResult = {
    action.retryMode match {
      case RetryMode.ActionManagedRetry =>
        action.execute(context, table, actionConfig)

      case RetryMode.FrameworkTableRetry =>
        executeWithFrameworkRetry(context, action, actionConfig, table)
    }
  }

  def executeTables(
      context: ProducerContext,
      action: ProducerAction,
      actionConfig: ActionConfig,
      targets: Seq[TargetTable]): Seq[(TargetTable, ActionResult)] = {
    validateRetryTimesForFrameworkRetry(context, action)
    action.batchExecutor(context, actionConfig) match {
      case Some(executor) =>
        return executor.execute(
          targets,
          (table, result) =>
            printTableAction(context.common, table, result))
      case None =>
    }
    val results = Seq.newBuilder[(TargetTable, ActionResult)]
    val remaining = targets.iterator
    var stopped = false
    while (remaining.hasNext && !stopped) {
      val table = remaining.next()
      val startNs = System.nanoTime()
      val actionResult =
        try {
          executeOneTableWithRetry(context, action, actionConfig, table)
        } catch {
          case NonFatal(exception) => failedResult(table, exception)
        }
      val result = actionResult.copy(costMs = elapsedMs(startNs))
      printTableAction(context.common, table, result)
      results += table -> result
      stopped = result.status == ActionStatus.Failed && !context.common.continueOnTableFailure
    }
    results.result()
  }

  private def executeWithFrameworkRetry(
      context: ProducerContext,
      action: ProducerAction,
      actionConfig: ActionConfig,
      table: TargetTable): ActionResult = {
    validateRetryTimesForFrameworkRetry(context, action)
    var attempt = 1
    var lastFailure: Throwable = null
    while (attempt <= context.common.retryTimes) {
      try {
        return action.execute(context, table, actionConfig)
      } catch {
        case NonFatal(exception) =>
          lastFailure = exception
          if (attempt == context.common.retryTimes) {
            throw exception
          }
      }
      attempt += 1
    }
    throw lastFailure
  }

  private def failedResult(table: TargetTable, exception: Throwable): ActionResult = {
    ActionResult(
      status = ActionStatus.Failed,
      tasks = Seq.empty,
      message = Some(Option(exception.getMessage).getOrElse(exception.getClass.getName)),
      metrics = Map("table" -> table.raw),
      costMs = 0.0d)
  }

  private def printTableAction(
      common: CommonProducerConfig,
      table: TargetTable,
      result: ActionResult): Unit = {
    println(TableActionJsonLog.render(common, table, result, result.costMs))
  }

  private def elapsedMs(startNs: Long): Double = {
    (System.nanoTime() - startNs) / 1e6
  }

  private def validateRetryTimesForFrameworkRetry(
      context: ProducerContext,
      action: ProducerAction): Unit = {
    if (action.retryMode == RetryMode.FrameworkTableRetry && context.common.retryTimes <= 0) {
      throw new IllegalArgumentException("retryTimes must be greater than 0")
    }
  }

  private def requireUniqueNormalizedKeys(
      values: Seq[String],
      duplicatedMessage: String => String): Unit = {
    val duplicateKeys =
      values
        .map(normalize)
        .groupBy(identity)
        .collect {
          case (key, groupedValues) if groupedValues.size > 1 => key
        }
        .toSeq
        .sorted

    if (duplicateKeys.nonEmpty) {
      throw new IllegalArgumentException(duplicatedMessage(duplicateKeys.mkString(", ")))
    }
  }

  private def normalize(value: String): String = {
    Option(value).map(_.trim.toLowerCase(Locale.ROOT)).getOrElse("")
  }

  private def printUsage(adapters: Seq[LakeFormatAdapter], peek: CliPeek): Unit = {
    val options =
      peek.format
        .flatMap(format => adapters.find(adapter => normalize(adapter.format) == normalize(format)))
        .flatMap { adapter =>
          peek.action.flatMap(actionName =>
            adapter.actions.find(action => normalize(action.name) == normalize(actionName)))
        }
        .map(_.options)
        .getOrElse(Seq.empty)
    println(ProducerCliParser.renderUsage(options, adapters.map(_.format)))
  }

  private def printTargets(common: CommonProducerConfig, targets: Seq[TargetTable]): Unit = {
    if (targets.size > 1 || common.tableName.isEmpty) {
      println(
        s"Lakehouse producer started, format=${common.format}, action=${common.action}, " +
          s"catalog=${common.catalogName}, tables=${targets.size}")
      targets.foreach(table => println(s"  - ${table.raw}"))
    } else if (targets.nonEmpty) {
      println(
        s"Lakehouse producer started, format=${common.format}, action=${common.action}, " +
          s"catalog=${common.catalogName}, table=${targets.head.raw}")
    }
  }

  private def printSummary(
      common: CommonProducerConfig,
      results: Seq[(TargetTable, ActionResult)],
      targetCount: Int): ProducerSummary = {
    val summary = ProducerSummary.fromResults(results)
    println("=========== PRODUCER SUMMARY ===========")
    println(s"format             = ${common.format}")
    println(s"action             = ${common.action}")
    println(s"catalog            = ${common.catalogName}")
    println(s"tables found       = $targetCount")
    println(s"tables executed    = ${summary.tableCount}")
    println(s"tables not executed = ${targetCount - summary.tableCount}")
    println(s"tables success     = ${summary.successTables.size}")
    println(s"tables failed      = ${summary.failedTables.size}")
    println(s"tables skipped     = ${summary.skippedTables.size}")
    println(s"task success count = ${summary.taskSuccessCount}")
    println(s"task failed count  = ${summary.taskFailedCount}")
    if (!summary.taskCountsComplete) {
      println("task counts complete = false (confirmed lower bounds only)")
    }
    if (summary.failedTableSummaries.nonEmpty) {
      println("failed tables:")
      summary.failedTableSummaries.foreach { failedTable =>
        println(s"  - ${failedTable.table.raw} | ${failedTable.message}")
      }
    }
    println("========================================")
    summary
  }
}
