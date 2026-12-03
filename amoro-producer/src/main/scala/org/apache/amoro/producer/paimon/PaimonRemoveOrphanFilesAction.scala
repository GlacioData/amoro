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

package org.apache.amoro.producer.paimon

import org.slf4j.LoggerFactory

import org.apache.amoro.producer.core.{ActionOption, ActionResult, ActionStatus, ActionTaskResult, CommonProducerConfig, ProducerContext, ProducerParsedOptions, RetryMode, TargetTable}
import org.apache.amoro.producer.paimon.PaimonSqlUtils.{fieldOpt, quoteIdent, sqlString, valueAt}
import org.apache.amoro.producer.spi.{ActionConfig, ProducerAction, ProducerBatchExecutor}

final case class PaimonRemoveOrphanFilesConfig(
    parallelism: Int,
    mode: String,
    tableConcurrency: Int = 1,
    tableConcurrencyExplicit: Boolean = false)
  extends ActionConfig

class PaimonRemoveOrphanFilesAction(runner: PaimonSqlRunner = SparkPaimonSqlRunner)
  extends ProducerAction {

  private val log = LoggerFactory.getLogger(classOf[PaimonRemoveOrphanFilesAction])

  override def name: String = "remove-orphan-files"

  override def retryMode: RetryMode = RetryMode.FrameworkTableRetry

  override def options: Seq[ActionOption] = {
    Seq(
      ActionOption("parallelism", description = "Paimon remove_orphan_files parallelism"),
      ActionOption("mode", description = "Paimon remove_orphan_files mode"),
      ActionOption(
        "tableConcurrency",
        description = "Concurrent distributed orphan-cleaning tables (default 1)"))
  }

  override def parse(commandLine: ProducerParsedOptions): ActionConfig = {
    PaimonRemoveOrphanFilesConfig(
      parallelism = parseInt(commandLine.getOptionValue("parallelism", "10"), "--parallelism"),
      mode = commandLine.getOptionValue("mode", "distributed").trim,
      tableConcurrency =
        parseInt(commandLine.getOptionValue("tableConcurrency", "1"), "--tableConcurrency"),
      tableConcurrencyExplicit = commandLine.hasOption("tableConcurrency"))
  }

  override def validate(common: CommonProducerConfig, actionConfig: ActionConfig): Unit = {
    val config = asRemoveOrphanFilesConfig(actionConfig)
    if (config.parallelism <= 0) {
      throw new IllegalArgumentException("--parallelism 必须大于 0")
    }
    if (config.mode.trim.isEmpty) {
      throw new IllegalArgumentException("--mode 的值不能为空")
    }
    require(config.tableConcurrency > 0, "--tableConcurrency 必须大于 0")
    require(
      !concurrencyRequested(config) || config.mode.equalsIgnoreCase("distributed"),
      "--tableConcurrency 仅支持 distributed 模式")
  }

  override def sparkConfOverrides(actionConfig: ActionConfig): Map[String, String] = {
    val config = asRemoveOrphanFilesConfig(actionConfig)
    if (config.mode.equalsIgnoreCase("distributed") && PaimonOrphanFilesRuntime.supported)
      PaimonOrphanFilesRuntime.StartupOverrides
    else Map.empty
  }

  override def validateRuntime(context: ProducerContext, actionConfig: ActionConfig): Unit = {
    val config = asRemoveOrphanFilesConfig(actionConfig)
    if (concurrencyRequested(config) || modernDistributed(config))
      PaimonOrphanFilesRuntime.validate(context.spark, config.tableConcurrency)
  }

  override def batchExecutor(
      context: ProducerContext,
      actionConfig: ActionConfig): Option[ProducerBatchExecutor] = {
    val config = asRemoveOrphanFilesConfig(actionConfig)
    validate(context.common, config)
    validateRuntime(context, config)
    if (!modernDistributed(config)) None
    else {
      Some(new PaimonOrphanFilesExecutor(
        config.tableConcurrency,
        context.common.continueOnTableFailure,
        new PaimonOrphanFilesSparkBackend(context, config, runner, this)))
    }
  }

  private def modernDistributed(config: PaimonRemoveOrphanFilesConfig): Boolean =
    config.mode.equalsIgnoreCase("distributed") && PaimonOrphanFilesRuntime.supported

  private def concurrencyRequested(config: PaimonRemoveOrphanFilesConfig): Boolean =
    config.tableConcurrencyExplicit || config.tableConcurrency != 1

  override def execute(
      context: ProducerContext,
      table: TargetTable,
      actionConfig: ActionConfig): ActionResult = {
    val startNs = System.nanoTime()
    val config = asRemoveOrphanFilesConfig(actionConfig)
    if (context.spark != null) {
      try {
        runner.loadFileStoreTable(context.spark, context.common.catalogName, table)
      } catch {
        case error: NonPaimonTableException if context.common.tableName.isEmpty =>
          log.warn(
            "Skipping non-Paimon table in remove-orphan-files: catalog={}, table={}, reason={}",
            context.common.catalogName,
            table.raw,
            error.reason)
          return PaimonSqlRunner.skippedNonPaimonResult(
            table,
            error.reason,
            (System.nanoTime() - startNs) / 1e6)
      }
    }
    executeOnce(context, table, config, strict = false)
  }

  private[paimon] def executeOnce(
      context: ProducerContext,
      table: TargetTable,
      config: PaimonRemoveOrphanFilesConfig,
      strict: Boolean): ActionResult = {
    val startNs = System.nanoTime()
    val sqlText =
      PaimonRemoveOrphanFilesAction.buildRemoveOrphanFilesSql(
        context.common.catalogName,
        config,
        table)
    val rows = runner.run(context.spark, sqlText)
    if (strict) {
      require(
        rows.nonEmpty && rows.forall(row => row.size == 2 && !row.isNullAt(0) && !row.isNullAt(1)),
        "remove_orphan_files returned missing or invalid metrics")
    }
    val (deletedFileCount, deletedFileTotalLenInBytes) = parseMetrics(rows)
    if (strict) require(
      deletedFileCount >= 0 && deletedFileTotalLenInBytes >= 0,
      "remove_orphan_files returned negative metrics")
    val metrics =
      Map(
        "table" -> table.raw,
        "deletedFileCount" -> deletedFileCount.toString,
        "deletedFileTotalLenInBytes" -> deletedFileTotalLenInBytes.toString)
    ActionResult(
      status = ActionStatus.Success,
      tasks =
        Seq(
          ActionTaskResult(
            name = "remove_orphan_files",
            status = ActionStatus.Success,
            message = None,
            metrics = metrics)),
      message = None,
      metrics = metrics,
      costMs = (System.nanoTime() - startNs) / 1e6)
  }

  private def asRemoveOrphanFilesConfig(actionConfig: ActionConfig)
      : PaimonRemoveOrphanFilesConfig = {
    actionConfig match {
      case config: PaimonRemoveOrphanFilesConfig => config
      case other =>
        throw new IllegalArgumentException(
          s"Action remove-orphan-files requires PaimonRemoveOrphanFilesConfig, but got ${configType(other)}")
    }
  }

  private def configType(actionConfig: ActionConfig): String = {
    Option(actionConfig).map(_.getClass.getName).getOrElse("null")
  }

  private def parseMetrics(rows: Seq[org.apache.spark.sql.Row]): (Long, Long) = {
    var deletedFileCount = 0L
    var deletedFileTotalLenInBytes = 0L

    rows.foreach { row =>
      val countValue =
        fieldOpt(row, Set("deletedfilecount")).orElse(valueAt(row, 0)).getOrElse(0L)
      val bytesValue =
        fieldOpt(row, Set("deletedfiletotalleninbytes")).orElse(valueAt(row, 1)).getOrElse(0L)

      deletedFileCount += toLong(countValue)
      deletedFileTotalLenInBytes += toLong(bytesValue)
    }

    (deletedFileCount, deletedFileTotalLenInBytes)
  }

  private def parseInt(value: String, optionName: String): Int = {
    try {
      value.trim.toInt
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"$optionName 必须是整数: $value")
    }
  }

  private def toLong(value: Any): Long = {
    value match {
      case null => 0L
      case n: java.lang.Number => n.longValue()
      case s: String =>
        val trimmed = s.trim
        if (trimmed.isEmpty) {
          0L
        } else {
          trimmed.toLong
        }
      case other => other.toString.toLong
    }
  }
}

object PaimonRemoveOrphanFilesAction {

  private[paimon] def buildRemoveOrphanFilesSql(
      catalogName: String,
      config: PaimonRemoveOrphanFilesConfig,
      table: TargetTable): String = {
    s"""
       |CALL ${quoteIdent(catalogName)}.sys.remove_orphan_files(
       |  table => ${sqlString(table.raw)},
       |  parallelism => ${config.parallelism},
       |  mode => ${sqlString(config.mode.trim)}
       |)
       |""".stripMargin
  }
}
