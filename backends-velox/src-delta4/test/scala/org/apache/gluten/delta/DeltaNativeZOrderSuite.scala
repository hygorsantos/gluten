/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.delta

import org.apache.gluten.config.VeloxDeltaConfig

import org.apache.spark.sql.Row
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaLog}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.{CommandExecutionMode, SparkPlan}
import org.apache.spark.sql.execution.command.ExecutedCommandExec
import org.apache.spark.sql.execution.datasources.v2.GlutenDeltaRunnableCommand

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

/**
 * OPTIMIZE ... ZORDER BY rewrites files with the Velox writer and leaves the table vanilla Delta
 * leaves. Vanilla Delta sets up each table, so the files the command adds show which writer it
 * used.
 */
class DeltaNativeZOrderSuite extends DeltaSQLCommandTest {

  private val numRows = 200

  private def vanilla[T](f: => T): T =
    withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> "false")(f)

  /** Creates a table with four files per partition, and deletion vectors when `deleteRows`. */
  private def createTable(
      path: String,
      partitioned: Boolean,
      deleteRows: Boolean,
      properties: (String, String)*): Unit = vanilla {
    val partitionedBy = if (partitioned) "PARTITIONED BY (part)" else ""
    val tblProperties = (("delta.enableDeletionVectors" -> "true") +: properties)
      .map { case (k, v) => s"'$k' = '$v'" }
      .mkString(", ")
    sql(
      s"CREATE TABLE delta.`$path` (id BIGINT, value STRING, part INT) USING delta " +
        s"$partitionedBy TBLPROPERTIES ($tblProperties)")
    spark
      .range(0, numRows, 1, 4)
      .selectExpr(
        "(id * 37) % 200 AS id",
        "CAST(id AS STRING) AS value",
        "CAST(id % 2 AS INT) part")
      .write
      .format("delta")
      .mode("append")
      .save(path)
    if (deleteRows) {
      sql(s"DELETE FROM delta.`$path` WHERE id % 3 = 0")
      assert(allFiles(path).exists(_.deletionVector != null))
    }
  }

  private def allFiles(path: String): Seq[AddFile] =
    DeltaLog.forTable(spark, path).update().allFiles.collect().toSeq

  private def rows(path: String): Set[Row] =
    spark.read.format("delta").load(path).collect().toSet

  private def rowIds(path: String): Set[Row] = spark.read
    .format("delta")
    .load(path)
    .select("id", "_metadata.row_id", "_metadata.row_commit_version")
    .collect()
    .toSet

  /** Partition values, tags and statistics of every file, by logical column name. */
  private def fileStats(path: String): Seq[String] = {
    val columns = DeltaLog.forTable(spark, path).update().schema.map {
      field => DeltaColumnMapping.getPhysicalName(field) -> field.name
    }
    rawFileStats(path)
      .map(columns.foldLeft(_) { case (stats, (from, to)) => stats.replace(from, to) })
      .sorted
  }

  private def rawFileStats(path: String): Seq[String] = DeltaLog
    .forTable(spark, path)
    .update()
    .withStats
    .selectExpr("to_json(struct(partitionValues, tags, stats))")
    .collect()
    .map(_.getString(0))
    .toSeq

  /** The metrics of the last commit that do not depend on file sizes and times. */
  private def lastMetrics(path: String): Map[String, String] = {
    val names = Set("numRemovedFiles", "numAddedFiles", "numDeletionVectorsRemoved")
    DeltaLog
      .forTable(spark, path)
      .history
      .getHistory(Some(1))
      .head
      .operationMetrics
      .get
      .filter { case (name, _) => names.contains(name) }
  }

  private def writtenByVelox(path: String, file: AddFile): Boolean = {
    val hadoopConf = DeltaLog.forTable(spark, path).newDeltaHadoopConf()
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(DeltaFileOperations.absolutePath(path, file.path), hadoopConf))
    try {
      !reader.getFooter.getFileMetaData.getCreatedBy.startsWith("parquet-mr")
    } finally {
      reader.close()
    }
  }

  /** Runs `command` on two equal tables, natively and with vanilla Delta, and compares them. */
  private def checkSameAsVanilla(
      partitioned: Boolean,
      deleteRows: Boolean,
      velox: Boolean,
      properties: (String, String)*)(command: String => String): Unit = {
    withTempDirs {
      (nativeDir, vanillaDir) =>
        val path = nativeDir.getCanonicalPath
        val vanillaPath = vanillaDir.getCanonicalPath
        Seq(path, vanillaPath).foreach(createTable(_, partitioned, deleteRows, properties: _*))
        val before = allFiles(path).map(_.path).toSet
        val expected = rows(path)
        val rowTracking = properties.contains("delta.enableRowTracking" -> "true")
        val idsBefore = if (rowTracking) rowIds(path) else Set.empty[Row]

        sql(command(path))
        vanilla(sql(command(vanillaPath)))

        val added = allFiles(path).filterNot(file => before.contains(file.path))
        assert(added.nonEmpty && added.forall(_.deletionVector == null), added)
        added.foreach(file => assert(writtenByVelox(path, file) == velox, file.path))
        assert(rows(path) == expected)
        assert(vanilla(rows(path)) == expected)
        assert(fileStats(path) == fileStats(vanillaPath))
        assert(lastMetrics(path) == lastMetrics(vanillaPath))
        if (rowTracking) {
          assert(rowIds(path) == idsBefore)
        }
    }
  }

  private def isOffloaded(sqlText: String): Boolean = {
    val plan: SparkPlan = spark.sessionState
      .executePlan(spark.sessionState.sqlParser.parsePlan(sqlText), CommandExecutionMode.SKIP)
      .executedPlan
    plan match {
      case ExecutedCommandExec(_: GlutenDeltaRunnableCommand) => true
      case _ => false
    }
  }

  for (partitioned <- Seq(false, true); deleteRows <- Seq(false, true)) {
    test(s"ZORDER BY is written natively: partitioned=$partitioned, deleteRows=$deleteRows") {
      checkSameAsVanilla(partitioned, deleteRows, velox = true) {
        path => s"OPTIMIZE delta.`$path` ZORDER BY (id, value)"
      }
    }
  }

  test("ZORDER BY keeps row IDs") {
    val rowTracking = "delta.enableRowTracking" -> "true"
    checkSameAsVanilla(partitioned = false, deleteRows = true, velox = true, rowTracking) {
      path => s"OPTIMIZE delta.`$path` ZORDER BY (id)"
    }
  }

  test("ZORDER BY of a column-mapped table uses Delta's writer") {
    val columnMapping = "delta.columnMapping.mode" -> "name"
    checkSameAsVanilla(partitioned = false, deleteRows = true, velox = false, columnMapping) {
      path => s"OPTIMIZE delta.`$path` ZORDER BY (id)"
    }
  }

  test("clustered tables keep Delta's path") {
    withTable("zorder_clustered", "zorder_plain") {
      sql("CREATE TABLE zorder_clustered (id BIGINT, value STRING) USING delta CLUSTER BY (id)")
      sql("CREATE TABLE zorder_plain (id BIGINT, value STRING) USING delta")
      assert(!isOffloaded("OPTIMIZE zorder_clustered FULL"))
      assert(isOffloaded("OPTIMIZE zorder_plain ZORDER BY (id)"))
    }
  }

  private def withTempDirs(f: (java.io.File, java.io.File) => Unit): Unit =
    withTempDir(first => withTempDir(second => f(first, second)))
}
