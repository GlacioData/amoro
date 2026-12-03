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

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalog.ProcedureCatalog
import org.apache.paimon.table.FileStoreTable
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog}
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import org.apache.amoro.producer.core.{ActionResult, ActionStatus, ActionTaskTotals, ProducerApp, TargetTable}

final private[paimon] class NonPaimonTableException(val reason: String, cause: Throwable = null)
  extends IllegalArgumentException(reason, cause)

final case class PaimonTableMetadata(
    primaryKeys: Seq[String],
    partitionKeys: Seq[String],
    schema: StructType,
    properties: Map[String, String])

trait PaimonSqlRunner {

  private val runnerLog =
    LoggerFactory.getLogger("org.apache.amoro.producer.paimon.PaimonSqlRunner")

  def run(spark: SparkSession, sqlText: String): Seq[Row]

  def expireSnapshotsSupportsOptions(spark: SparkSession, catalogName: String): Boolean = {
    ProducerApp.withActiveSession(spark) {
      // Inspect the runtime procedure, since Producer supports both Paimon 0.9 and 1.3.
      // https://github.com/apache/paimon/blob/release-1.3.2/paimon-spark/paimon-spark-common/src/main/java/org/apache/paimon/spark/catalog/ProcedureCatalog.java
      spark.sessionState.catalogManager.catalog(catalogName) match {
        case catalog: ProcedureCatalog =>
          catalog.loadProcedure(Identifier.of(Array("sys"), "expire_snapshots"))
            .parameters().exists(_.name() == "options")
        case _ =>
          throw new IllegalArgumentException(s"Catalog $catalogName cannot load procedures")
      }
    }
  }

  def readExplicitProperties(
      spark: SparkSession,
      catalogName: String,
      table: TargetTable): Map[String, String] = {
    // OptionsTable reads schema options, without filling native defaults.
    // https://github.com/apache/paimon/blob/release-1.3.2/paimon-core/src/main/java/org/apache/paimon/table/system/OptionsTable.java
    import PaimonSqlUtils.quoteIdent
    val optionsTable = s"${quoteIdent(catalogName)}.${quoteIdent(table.database)}." +
      quoteIdent(table.table + "$options")
    runnerLog.debug("Reading Paimon options table: {}", optionsTable)
    val pairs = run(spark, s"SELECT `key`, `value` FROM $optionsTable").map { row =>
      require(
        row.size == 2 && !row.isNullAt(0) && !row.isNullAt(1),
        "Invalid Paimon options row")
      row.getString(0) -> row.getString(1)
    }
    require(pairs.map(_._1).distinct.size == pairs.size, "Duplicate Paimon option keys")
    pairs.toMap
  }

  def loadFileStoreTable(
      spark: SparkSession,
      catalogName: String,
      table: TargetTable): FileStoreTable = {
    withSparkTable(spark, catalogName, table) { loaded =>
      loaded.getTable match {
        case fileTable: FileStoreTable => fileTable
        case other =>
          throw new NonPaimonTableException(
            s"Table ${table.raw} in catalog $catalogName is ${other.getClass.getName}, " +
              "not a Paimon FileStoreTable")
      }
    }
  }

  def loadTableMetadata(
      spark: SparkSession,
      catalogName: String,
      table: TargetTable): PaimonTableMetadata = {
    withSparkTable(spark, catalogName, table) { loaded =>
      val paimonTable = loaded.getTable
      PaimonTableMetadata(
        paimonTable.primaryKeys().asScala.toVector,
        paimonTable.partitionKeys().asScala.toVector,
        loaded.schema,
        loaded.properties().asScala.toMap)
    }
  }

  private def withSparkTable[T](
      spark: SparkSession,
      catalogName: String,
      table: TargetTable)(body: SparkTable => T): T = {
    ProducerApp.withActiveSession(spark) {
      spark.sessionState.catalogManager.catalog(catalogName) match {
        case catalog: TableCatalog =>
          val identifier = Identifier.of(Array(table.database), table.table)
          runnerLog.debug(
            "Loading table via Spark TableCatalog: catalog={}, catalogClass={}, identifier={}.{}",
            catalogName,
            catalog.getClass.getName,
            table.database,
            table.table)
          val loaded =
            try {
              catalog.loadTable(identifier)
            } catch {
              case error: NoSuchTableException =>
                val (_, catalogImpl, _) = ProducerApp.describeCatalogContext(spark, catalogName)
                runnerLog.warn(
                  "Table not found in catalog: catalog={}, catalogClass={}, catalogImplementation={}, table={}",
                  catalogName,
                  catalog.getClass.getName,
                  catalogImpl,
                  table.raw)
                throw error
            }
          loaded match {
            case sparkTable: SparkTable => body(sparkTable)
            case other =>
              val sessionMeta = sessionCatalogMetadata(spark, catalogName, table)
              throw classifyNonSparkTable(catalogName, table, other, sessionMeta)
          }
        case _ =>
          throw new IllegalArgumentException(s"Catalog $catalogName cannot load tables")
      }
    }
  }

  private[paimon] def classifyNonSparkTable(
      catalogName: String,
      table: TargetTable,
      loaded: Table,
      sessionCatalogTable: Option[CatalogTable] = None): RuntimeException = {
    // SparkGenericCatalog falls back to V2SessionCatalog (returning V1Table) when its
    // inner SparkCatalog throws NoSuchTableException. Distinguish non-Paimon Hive tables
    // from Paimon tables whose underlying schema/files could not be loaded.
    // https://paimon.apache.org/docs/1.3/spark/quick-start/
    val props = Option(loaded.properties()).map(_.asScala.toMap).getOrElse(Map.empty)
    val provider = sessionCatalogTable.flatMap(_.provider).orElse(props.get("provider"))
      .map(_.trim).filter(_.nonEmpty)
    val inputFormat = sessionCatalogTable.flatMap(_.storage.inputFormat)
      .map(_.trim).filter(_.nonEmpty)
    val storageHandler = props.get("storage_handler").map(_.trim).filter(_.nonEmpty)
    val tableType = sessionCatalogTable.map(_.tableType.name)
    val isPaimonMetadata =
      provider.exists(_.equalsIgnoreCase("paimon")) ||
        props.get("table_type").exists(_.equalsIgnoreCase("PAIMON")) ||
        props.get("spark.sql.sources.provider").exists(_.equalsIgnoreCase("paimon")) ||
        storageHandler.exists(_.contains("PaimonStorageHandler")) ||
        inputFormat.exists(_.contains("PaimonInputFormat"))
    if (isPaimonMetadata) {
      val rawLocation = sessionCatalogTable.flatMap(_.storage.locationUri).map(_.toString)
        .orElse(props.get("location")).getOrElse("unknown")
      val safeLocation = PaimonSnapshotErrors.sanitizeLocation(rawLocation)
      runnerLog.warn(
        "Table {} in catalog {} has Paimon metadata (class={}, provider={}, inputFormat={}, location={}) " +
          "but failed to load as Paimon SparkTable",
        table.raw,
        catalogName,
        loaded.getClass.getName,
        provider.getOrElse("none"),
        inputFormat.getOrElse("none"),
        safeLocation)
      new IllegalStateException(
        s"Table ${table.raw} in catalog $catalogName has Paimon metadata " +
          s"(provider=${provider.getOrElse("none")}, inputFormat=${inputFormat.getOrElse("none")}, " +
          s"location=$safeLocation) but could not be loaded as a Paimon SparkTable")
    } else {
      new NonPaimonTableException(
        s"Table ${table.raw} in catalog $catalogName is not a Paimon table " +
          s"(class=${loaded.getClass.getName}, type=${tableType.getOrElse("unknown")}, " +
          s"provider=${provider.getOrElse("none")})")
    }
  }

  private def sessionCatalogMetadata(
      spark: SparkSession,
      catalogName: String,
      table: TargetTable): Option[CatalogTable] = {
    if (!catalogName.equalsIgnoreCase("spark_catalog")) {
      return None
    }
    try {
      Some(spark.sessionState.catalog.getTableMetadata(
        TableIdentifier(table.table, Some(table.database))))
    } catch {
      case NonFatal(_) => None
    }
  }

}

private[paimon] object PaimonSqlRunner {

  def skippedNonPaimonResult(
      table: TargetTable,
      reason: String,
      costMs: Double = 0.0): ActionResult =
    ActionResult(
      status = ActionStatus.Skipped,
      tasks = Seq.empty,
      message = Some(reason),
      metrics = Map(
        "table" -> table.raw,
        "skippedReason" -> "non-paimon-table",
        "completionState" -> "SKIPPED",
        "countsComplete" -> "true"),
      costMs = costMs,
      taskTotals = Some(ActionTaskTotals(0, 0, complete = true)))
}

object SparkPaimonSqlRunner extends PaimonSqlRunner {

  override def run(spark: SparkSession, sqlText: String): Seq[Row] = {
    spark.sql(sqlText).collect().toSeq
  }
}
