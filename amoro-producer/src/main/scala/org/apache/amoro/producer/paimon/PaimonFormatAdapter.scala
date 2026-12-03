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

import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.paimon.catalog.Catalog
import org.apache.paimon.spark.catalog.WithPaimonCatalog
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException
import org.apache.spark.sql.connector.catalog.CatalogExtension
import org.slf4j.LoggerFactory

import org.apache.amoro.producer.core.{CommonProducerConfig, ProducerApp, TargetTable}
import org.apache.amoro.producer.paimon.PaimonSqlUtils.{fieldOpt, quoteIdent, valueAt}
import org.apache.amoro.producer.spi.{LakeFormatAdapter, ProducerAction}

class PaimonFormatAdapter(runner: PaimonSqlRunner = SparkPaimonSqlRunner)
  extends LakeFormatAdapter {

  private val log = LoggerFactory.getLogger(classOf[PaimonFormatAdapter])
  private val PreviewLimit = 20

  override def format: String = "paimon"

  override def actions: Seq[ProducerAction] = {
    Seq(
      new PaimonCompactAction(runner),
      new PaimonCompactManifestAction(runner),
      new PaimonExpireSnapshotsAction(runner),
      new PaimonRemoveOrphanFilesAction(runner))
  }

  override def listTables(
      spark: SparkSession,
      config: CommonProducerConfig,
      database: String): Seq[TargetTable] = {
    val showTablesSql =
      s"SHOW TABLES IN ${quoteIdent(config.catalogName)}.${quoteIdent(database)}"
    logCatalogImplementation(spark, config.catalogName, database, showTablesSql)

    val (showTables, showError) =
      try {
        val rows = runner.run(spark, showTablesSql)
        val parsed = rows.flatMap { row =>
          tableName(row).filter(_.nonEmpty).filter(_ => !isTemporary(row))
        }
        (Some(parsed), None)
      } catch {
        case error: NoSuchNamespaceException => (None, Some(error))
      }

    // Only query paimonCatalog when SHOW TABLES missed the namespace or when the catalog is a
    // CatalogExtension (SparkGenericCatalog, whose listTables delegates only to SessionCatalog).
    // On SparkCatalog, SHOW TABLES already calls paimonCatalog.listTables once.
    val paimonTables = listFromPaimonCatalog(
      spark,
      config.catalogName,
      database,
      fallbackForMissingNamespace = showError.isDefined)
    if (showTables.isEmpty && paimonTables.isEmpty) {
      throw showError.get
    }
    if (showError.isDefined && paimonTables.isDefined) {
      log.warn(
        "SHOW TABLES namespace not found for catalog={}, database={}, falling back to WithPaimonCatalog.listTables ({} tables): {}",
        config.catalogName,
        database,
        Int.box(paimonTables.get.size),
        PaimonSnapshotErrors.redactMessage(showError.get.getMessage))
    }

    val caseSensitive = isCaseSensitive(spark)
    def normalizeKey(name: String): String =
      if (caseSensitive) name else name.toLowerCase(Locale.ROOT)

    val merged = mutable.LinkedHashMap.empty[String, String]
    showTables.getOrElse(Seq.empty).foreach { name =>
      val key = normalizeKey(name)
      if (!merged.contains(key)) merged.put(key, name)
    }
    val extraFromPaimon = mutable.ArrayBuffer.empty[String]
    paimonTables.getOrElse(Seq.empty).foreach { name =>
      val key = normalizeKey(name)
      if (!merged.contains(key)) {
        merged.put(key, name)
        extraFromPaimon += name
      }
    }

    if (extraFromPaimon.nonEmpty) {
      val preview =
        if (extraFromPaimon.size <= PreviewLimit) extraFromPaimon.mkString(",")
        else
          extraFromPaimon.take(PreviewLimit).mkString(",") + s",...(total ${extraFromPaimon.size})"
      log.info(
        "Discovered {} additional table(s) via WithPaimonCatalog.paimonCatalog not returned by SHOW TABLES: catalog={}, database={}, tables={}",
        Int.box(extraFromPaimon.size),
        config.catalogName,
        database,
        preview)
    }
    log.info(
      "Listed tables for Paimon: catalog={}, database={}, showTablesCount={}, paimonCatalogCount={}, mergedCount={}",
      config.catalogName,
      database,
      Int.box(showTables.map(_.size).getOrElse(0)),
      Int.box(paimonTables.map(_.size).getOrElse(0)),
      Int.box(merged.size))

    merged.values.toSeq.map(table => TargetTable(s"$database.$table", database, table))
  }

  protected def listFromPaimonCatalog(
      spark: SparkSession,
      catalogName: String,
      database: String,
      fallbackForMissingNamespace: Boolean): Option[Seq[String]] = {
    if (spark == null) return None
    ProducerApp.withActiveSession(spark) {
      try {
        Option(spark.sessionState).map(_.catalogManager.catalog(catalogName)) match {
          case Some(withPaimon: WithPaimonCatalog)
              if fallbackForMissingNamespace || withPaimon.isInstanceOf[CatalogExtension] =>
            val tables = withPaimon.paimonCatalog().listTables(database).asScala
              .map(_.trim).filter(_.nonEmpty).toSeq
            Some(tables)
          case _ => None
        }
      } catch {
        case _: Catalog.DatabaseNotExistException =>
          log.debug(
            "Database not found in paimonCatalog: catalog={}, database={}, fallback={}",
            catalogName,
            database,
            Boolean.box(fallbackForMissingNamespace))
          None
        case NonFatal(error) =>
          log.warn(
            "Failed to list tables from paimonCatalog: catalog={}, database={}, errorClass={}, message={}",
            catalogName,
            database,
            error.getClass.getSimpleName,
            PaimonSnapshotErrors.redactMessage(error.getMessage))
          None
      }
    }
  }

  private def isCaseSensitive(spark: SparkSession): Boolean = {
    spark != null && Option(spark.sessionState)
      .flatMap(state => Option(state.conf))
      .exists(_.caseSensitiveAnalysis)
  }

  private def logCatalogImplementation(
      spark: SparkSession,
      catalogName: String,
      database: String,
      sql: String): Unit = {
    if (spark == null) {
      log.debug("Listing tables via SQL without SparkSession: {}", sql)
      return
    }
    val (catalogClass, catalogImpl, _) = ProducerApp.describeCatalogContext(spark, catalogName)
    log.debug(
      "Listing tables: catalog={}, catalogClass={}, catalogImplementation={}, database={}, sql={}",
      catalogName,
      catalogClass,
      catalogImpl,
      database,
      sql)
  }

  private def tableName(row: Row): Option[String] = {
    fieldOpt(row, Set("tablename", "table"))
      .orElse(valueAt(row, 1))
      .filter(_ != null)
      .map(_.toString.trim)
  }

  private def isTemporary(row: Row): Boolean = {
    fieldOpt(row, Set("istemporary", "temporary"))
      .orElse(valueAt(row, 2))
      .exists(toBoolean)
  }

  private def toBoolean(value: Any): Boolean = {
    value match {
      case null => false
      case b: java.lang.Boolean => b.booleanValue()
      case s: String => s.trim.equalsIgnoreCase("true") || s.trim == "1"
      case i: java.lang.Integer => i == 1
      case l: java.lang.Long => l == 1L
      case other => other.toString.trim.equalsIgnoreCase("true")
    }
  }
}

object PaimonFormatAdapter extends PaimonFormatAdapter(SparkPaimonSqlRunner)
