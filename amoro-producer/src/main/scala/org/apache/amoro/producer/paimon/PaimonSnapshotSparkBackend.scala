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

import java.util.concurrent.ConcurrentHashMap

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.paimon.spark.catalog.WithPaimonCatalog
import org.apache.paimon.utils.ParameterUtils
import org.apache.spark.SparkContext._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf
import org.slf4j.LoggerFactory

import org.apache.amoro.producer.core.{ActionResult, ProducerContext, TargetTable}

/** Driver-only adapter. No method closure capturing this class is sent to an Executor. */
final private[paimon] class PaimonSnapshotSparkBackend(
    context: ProducerContext,
    requested: PaimonExpireSnapshotsConfig,
    runner: PaimonSqlRunner) extends PaimonSnapshotBackend {
  private val log = LoggerFactory.getLogger(classOf[PaimonSnapshotSparkBackend])
  private val spark = context.spark
  private val sc = spark.sparkContext
  private val submissions = new PaimonSnapshotSubmission()
  private val observer = new PaimonSnapshotObservability()
  private val loader = Thread.currentThread().getContextClassLoader
  private val sessions = new ConcurrentHashMap[Thread, SparkSession]()
  private val extraSecrets = ConcurrentHashMap.newKeySet[String]()
  private val childCatalogs = ConcurrentHashMap.newKeySet[AutoCloseable]()
  @volatile private var closed = false
  sc.addSparkListener(observer)

  override def available: Boolean = !sc.isStopped

  private val baseSensitiveValues: Seq[String] = PaimonSnapshotErrors.sensitiveValues(
    sc.getConf.getAll.toSeq ++ sc.hadoopConfiguration.asScala.map(entry =>
      entry.getKey -> entry.getValue).toSeq ++
      ParameterUtils.parseCommaSeparatedKeyValues(requested.procedureOptions).asScala)

  override def sensitiveValues: Seq[String] =
    (baseSensitiveValues ++ extraSecrets.asScala).distinct

  override def prepare(target: TargetTable, runId: String, workId: String): PaimonSnapshotWork = {
    prepareOutcome(target, runId, workId) match {
      case PaimonSnapshotPreparation.Ready(work) => work
      case PaimonSnapshotPreparation.Skipped(reason, _) =>
        throw new NonPaimonTableException(reason)
    }
  }

  override def prepareOutcome(
      target: TargetTable,
      runId: String,
      workId: String): PaimonSnapshotPreparation = {
    withPreparationSession(
      workId + ":preparation",
      s"Prepare snapshot expiration: ${target.raw}") { session =>
      var attempt = 1
      var secrets = sensitiveValues
      var prepared: Option[PaimonSnapshotPreparation] = None
      while (prepared.isEmpty) {
        if (Thread.currentThread().isInterrupted) throw new InterruptedException()
        try {
          val table = runner.loadFileStoreTable(session, context.common.catalogName, target)
          val tableSecrets = PaimonSnapshotErrors.sensitiveValues(table.options().asScala)
          tableSecrets.foreach(extraSecrets.add)
          secrets = (secrets ++ tableSecrets).distinct
          val properties =
            runner.readExplicitProperties(session, context.common.catalogName, target)
          val policy = PaimonSnapshotRetention.resolveConfig(requested, properties)
          val options =
            ParameterUtils.parseCommaSeparatedKeyValues(requested.procedureOptions).asScala
          val sources = Seq(
            "retainMin" -> "snapshot.num-retained.min",
            "retainMax" -> "snapshot.num-retained.max",
            "maxDeletes" -> "snapshot.expire.limit",
            "timeRetained" -> "snapshot.time-retained")
            .map { case (name, key) =>
              val source = if (properties.contains(key)) "table"
              else if (name == "timeRetained") {
                if (options.contains(key)) "procedureOptions" else "native-default"
              } else "cli-or-default"
              s"${name}Source" -> source
            }.toMap
          val work = PaimonSnapshotWork(
            runId,
            workId,
            target,
            table,
            policy,
            PaimonSnapshotWork.physicalKey(table),
            table.fileIO().getClass.getName,
            PaimonSnapshotWork.fingerprint(policy),
            sources,
            secrets)
          work.validate()
          val readyWork = work.copy(policySources =
            work.policySources + ("preparationAttempts" -> attempt.toString))
          log.debug(
            "Prepared snapshot work: runId={}, workId={}, catalog={}, table={}, retainMin={}, retainMax={}, maxDeletes={}, attempts={}",
            runId,
            workId,
            context.common.catalogName,
            target.raw,
            Int.box(policy.retainMin),
            Int.box(policy.retainMax),
            Long.box(policy.maxDeletes),
            Int.box(attempt))
          prepared = Some(PaimonSnapshotPreparation.Ready(readyWork))
        } catch {
          case error: NonPaimonTableException if context.common.tableName.isEmpty =>
            log.warn(
              "Skipping non-Paimon table in whole-database scan: catalog={}, table={}, reason={}",
              context.common.catalogName,
              target.raw,
              error.reason)
            prepared = Some(PaimonSnapshotPreparation.Skipped(
              error.reason,
              Map("table" -> target.raw, "skippedReason" -> "non-paimon-table")))
          case error: NonPaimonTableException =>
            throw error
          case NonFatal(error) =>
            log.warn(
              "Snapshot preparation attempt {}/{} failed: catalog={}, table={}, error={}: {}",
              Int.box(attempt),
              Int.box(context.common.retryTimes),
              context.common.catalogName,
              target.raw,
              error.getClass.getSimpleName,
              PaimonSnapshotErrors.redactMessage(error.getMessage, secrets))
            if (attempt >= context.common.retryTimes || !available) throw error
            attempt += 1
        }
      }
      prepared.get
    }
  }

  override def execute(work: PaimonSnapshotWork): ActionResult = {
    val policy = work.policy
    val description =
      s"Expire snapshots: ${context.common.catalogName}.${work.target.database}.${work.target.table} " +
        s"| retained_min=${policy.retainMin} | retained_max=${policy.retainMax} " +
        s"| retained_time=${policy.timeRetained.get.toMillis}ms | max_deletes=${policy.maxDeletes}"
    withJobGroup(work.workId + ":cleanup", description) {
      if (Thread.currentThread().isInterrupted) throw new InterruptedException()
      val group = work.workId + ":cleanup"
      observer.track(group)
      try {
        // One table, one partition and exactly one action. Do not count/cache/recompute this RDD.
        // Spark supports concurrent actions submitted by different Driver threads:
        // https://github.com/apache/spark/blob/v3.5.4/docs/job-scheduling.md#scheduling-within-an-application
        val action = submissions.submit(work.workId) {
          sc.parallelize(Seq(work), 1)
            .mapPartitions(input => PaimonSnapshotTask.runPartition(input)).collectAsync()
        }
        val result = action.get()
        require(result.length == 1, "Snapshot job must return exactly one table result")
        result.head.copy(metrics = result.head.metrics ++ observer.take(group))
      } finally { submissions.completed(work.workId); observer.take(group) }
    }
  }

  override def cancel(workId: String): Unit = {
    // Cancellation is best effort and does not establish that native FileIO has stopped.
    // Treat handles and groups as one interrupt-safe sequence, including late read-only Jobs.
    PaimonSnapshotCancellation.run(Seq(
      () => submissions.cancel(workId),
      () => if (available) sc.cancelJobGroup(workId + ":preparation"),
      () => if (available) sc.cancelJobGroup(workId + ":cleanup")))
  }

  override def close(): Unit = {
    sessions.synchronized {
      closed = true
      sessions.clear()
    }
    try submissions.close()
    finally {
      val catalogs = childCatalogs.asScala.toVector
      childCatalogs.clear()
      catalogs.foreach { catalog =>
        try catalog.close()
        catch { case NonFatal(_) => () }
      }
      sc.removeSparkListener(observer)
    }
  }

  private[paimon] def cachedSessionCount: Int = sessions.size()

  private[paimon] def sessionForCurrentThread(): SparkSession = {
    val thread = Thread.currentThread()
    val cached = sessions.get(thread)
    if (cached != null) return cached
    sessions.synchronized {
      if (closed) {
        throw new IllegalStateException("PaimonSnapshotSparkBackend is already closed")
      }
      Option(sessions.get(thread)).getOrElse {
        // Share the SparkContext/SharedState while isolating SessionState/CatalogManager per worker thread.
        // https://spark.apache.org/docs/3.5.4/api/scala/org/apache/spark/sql/SparkSession.html#newSession():org.apache.spark.sql.SparkSession
        val created = spark.newSession()
        spark.sessionState.conf.getAllConfs.foreach { case (key, value) =>
          created.sessionState.conf.setConfString(key, value)
        }
        sessions.put(thread, created)
        created
      }
    }
  }

  private def trackChildCatalog(session: SparkSession): Unit = {
    val catalogName = context.common.catalogName
    if ((session ne spark) &&
      session.sessionState.conf.contains(s"spark.sql.catalog.$catalogName")) {
      try {
        session.sessionState.catalogManager.catalog(catalogName) match {
          case withPaimon: WithPaimonCatalog =>
            Option(withPaimon.paimonCatalog()).foreach(childCatalogs.add)
          case _ =>
        }
      } catch {
        case NonFatal(_) =>
      }
    }
  }

  private def withJobGroup[T](group: String, description: String)(body: => T): T = {
    val thread = Thread.currentThread()
    val previousLoader = thread.getContextClassLoader
    val keys = Seq("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    val previousProperties = keys.map(key => key -> sc.getLocalProperty(key))
    try {
      thread.setContextClassLoader(loader)
      // Restore the submitting thread's context; thread pools inherit local properties unpredictably.
      // https://github.com/apache/spark/blob/v3.5.4/core/src/main/scala/org/apache/spark/SparkContext.scala
      sc.setJobGroup(group, description, interruptOnCancel = true)
      body
    } finally {
      previousProperties.foreach { case (key, value) => sc.setLocalProperty(key, value) }
      thread.setContextClassLoader(previousLoader)
    }
  }

  private def withPreparationSession[T](
      group: String,
      description: String)(body: SparkSession => T): T = {
    withJobGroup(group, description) {
      val previousSession = SparkSession.getActiveSession
      try {
        val session = sessionForCurrentThread()
        SparkSession.setActiveSession(session)
        try {
          SQLConf.withExistingConf(session.sessionState.conf)(body(session))
        } finally {
          trackChildCatalog(session)
        }
      } finally {
        previousSession match {
          case Some(previous) => SparkSession.setActiveSession(previous)
          case None => SparkSession.clearActiveSession()
        }
      }
    }
  }
}
