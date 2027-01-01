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
package org.apache.gluten.execution

import org.apache.gluten.config.{GlutenConfig, VeloxDeltaConfig}

import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaTestUtils}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

/**
 * INSERT and the DataFrame writes planned like it. Each test runs a write on two tables, with
 * native write on and off, and compares the tables and which writer wrote the files.
 */
class VeloxDelta4InsertSuite extends QueryTest with DeltaSQLCommandTest {

  private val native = "t_native"
  private val vanilla = "t_vanilla"
  private val source =
    "SELECT id + 5 AS id, concat('n', id) AS value, CAST(id % 2 AS INT) AS part FROM range(0, 8)"

  private val staticOverwrite = SQLConf.PARTITION_OVERWRITE_MODE.key -> "static"
  private val dynamicOverwrite = SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic"

  /** Runs `f` for the native and the vanilla table, then drops both. */
  private def withTables(f: => Unit): Unit = {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false")(withTable(native, vanilla)(f))
  }

  private def onBoth(f: String => Unit): Unit = {
    Seq(native -> "true", vanilla -> "false").foreach {
      case (table, enabled) =>
        withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> enabled)(f(table))
    }
  }

  private def createTable(table: String, partitioned: Boolean, properties: String*): Unit = {
    sql(
      s"CREATE TABLE $table (id BIGINT, value STRING, part INT) USING delta" +
        (if (partitioned) " PARTITIONED BY (part)" else "") +
        (if (properties.isEmpty) "" else properties.mkString(" TBLPROPERTIES (", ", ", ")")))
    withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> "false") {
      sql(
        s"INSERT INTO $table " +
          "SELECT id, CAST(id AS STRING), CAST(id % 3 AS INT) FROM range(0, 10, 1, 1)")
    }
  }

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, TableIdentifier(table))

  private def lastCommit(table: String) = {
    val deltaLog = log(table)
    deltaLog.getChanges(deltaLog.update().version).next()._2
  }

  /** For each file the last commit added, whether Velox wrote it. */
  private def writtenByVelox(table: String): Seq[Boolean] = {
    val deltaLog = log(table)
    lastCommit(table).collect {
      case file: AddFile =>
        val path = DeltaFileOperations.absolutePath(deltaLog.dataPath.toString, file.path)
        val reader =
          ParquetFileReader.open(HadoopInputFile.fromPath(path, deltaLog.newDeltaHadoopConf()))
        try {
          !reader.getFooter.getFileMetaData.getCreatedBy.startsWith("parquet-mr")
        } finally {
          reader.close()
        }
    }
  }

  /** What the last commit says, apart from file names, sizes and times. */
  private def lastCommitSummary(table: String): (String, Map[String, Long], Int) = {
    val actions = lastCommit(table)
    val rowsByPartition = actions
      .collect { case file: AddFile => file }
      .groupBy(_.partitionValues.toString)
      .map { case (partition, files) => partition -> files.map(_.numLogicalRecords.get).sum }
    val operation = log(table).history.getHistory(Some(1)).head.operation
    (operation, rowsByPartition, actions.count(_.isInstanceOf[RemoveFile]))
  }

  private def assertSameTables(): Unit = {
    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
      checkAnswer(spark.table(native), spark.table(vanilla))
      assert(spark.table(native).schema == spark.table(vanilla).schema)
      assert(lastCommitSummary(native) == lastCommitSummary(vanilla))
    }
    checkAnswer(spark.table(native), spark.table(vanilla))
  }

  private def isNativeCommand(plan: SparkPlan): Boolean =
    plan.exists(_.nodeName.contains("GlutenDelta "))

  private def assertNativeWrite(command: String => Unit): Unit = {
    onBoth {
      table =>
        val plans = DeltaTestUtils.withAllPlansCaptured(spark)(command(table)).map(_.executedPlan)
        assert(plans.exists(isNativeCommand) == (table == native), plans.mkString("\n"))
    }
    assertSameTables()
    assert(writtenByVelox(native).nonEmpty && writtenByVelox(native).forall(identity))
    assert(!writtenByVelox(vanilla).exists(identity))
  }

  private val commands: Seq[(String, (String, String), String => Unit)] = {
    def query: DataFrame = spark.sql(source)
    Seq(
      ("INSERT INTO SELECT", staticOverwrite, t => sql(s"INSERT INTO $t $source")),
      (
        "INSERT INTO VALUES",
        staticOverwrite,
        t => sql(s"INSERT INTO $t VALUES (20, 'a', 1), (21, NULL, NULL), (22, '', 2)")),
      (
        "INSERT INTO with a column list",
        staticOverwrite,
        t => sql(s"INSERT INTO $t (part, id) VALUES (1, 20)")),
      ("INSERT INTO from itself", staticOverwrite, t => sql(s"INSERT INTO $t SELECT * FROM $t")),
      ("INSERT OVERWRITE", staticOverwrite, t => sql(s"INSERT OVERWRITE $t $source")),
      ("INSERT OVERWRITE, dynamic", dynamicOverwrite, t => sql(s"INSERT OVERWRITE $t $source")),
      (
        "INSERT INTO REPLACE WHERE",
        staticOverwrite,
        t => sql(s"INSERT INTO $t REPLACE WHERE part = 1 $source WHERE id % 2 = 1")),
      (
        "saveAsTable in append mode",
        staticOverwrite,
        t => query.write.format("delta").mode("append").saveAsTable(t)),
      ("insertInto", staticOverwrite, t => query.write.insertInto(t)),
      ("writeTo.append", staticOverwrite, t => query.writeTo(t).append()),
      (
        "writeTo.overwrite",
        staticOverwrite,
        t => query.where("part = 0").writeTo(t).overwrite(col("part") === 0)),
      (
        "writeTo.overwritePartitions",
        staticOverwrite,
        t => query.writeTo(t).overwritePartitions())
    )
  }

  for ((name, conf, command) <- commands; partitioned <- Seq(false, true)) {
    test(s"$name is written natively: partitioned=$partitioned") {
      withTables {
        onBoth(createTable(_, partitioned))
        withSQLConf(conf)(assertNativeWrite(command))
      }
    }
  }

  test("INSERT into one static partition is written natively") {
    withTables {
      onBoth(createTable(_, partitioned = true, "'delta.writePartitionColumnsToParquet'='false'"))
      for (verb <- Seq("INTO", "OVERWRITE")) {
        assertNativeWrite {
          t => sql(s"INSERT $verb $t PARTITION (part = 1) SELECT id, value FROM ($source)")
        }
      }
    }
  }

  test("INSERT that violates a constraint raises Delta's error and changes nothing") {
    withTables {
      onBoth {
        table =>
          createTable(table, partitioned = false)
          sql(s"ALTER TABLE $table ADD CONSTRAINT small CHECK (id < 100)")
          val version = log(table).update().version
          def assertRejected(errorClass: String, statement: String): Unit = {
            val e = intercept[Throwable](sql(statement))
            val messages = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).map(_.toString)
            assert(messages.exists(_.contains(errorClass)), e)
          }
          assertRejected(
            "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES",
            s"INSERT INTO $table VALUES (1, 'a', 1), (100, 'b', 1)")
          assertRejected(
            "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES",
            s"INSERT OVERWRITE $table VALUES (1, 'a', 1), (100, 'b', 1)")
          assertRejected(
            "DELTA_REPLACE_WHERE_MISMATCH",
            s"INSERT INTO $table REPLACE WHERE part = 1 VALUES (1, 'a', 2)")
          assert(log(table).update().version == version)
      }
      assertSameTables()
    }
  }

  test("INSERT OVERWRITE with no rows empties the table") {
    withTables {
      onBoth {
        table =>
          createTable(table, partitioned = false)
          sql(s"INSERT OVERWRITE $table SELECT * FROM $table WHERE id < 0")
          assert(spark.table(table).count() == 0)
      }
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        assert(lastCommitSummary(native)._3 == lastCommitSummary(vanilla)._3)
      }
    }
  }

  test("INSERT refreshes a cached target table") {
    withTables {
      onBoth {
        table =>
          createTable(table, partitioned = false)
          sql(s"CACHE TABLE $table")
          assert(spark.table(table).count() == 10)
          for ((verb, rows) <- Seq("INTO" -> 18, "OVERWRITE" -> 8)) {
            sql(s"INSERT $verb $table $source")
            assert(spark.catalog.isCached(table))
            assert(spark.table(table).count() == rows)
          }
          sql(s"UNCACHE TABLE $table")
      }
    }
  }

  test("INSERT into a table with column mapping keeps Delta's writer") {
    withTables {
      onBoth {
        table =>
          createTable(table, partitioned = true, "'delta.columnMapping.mode'='name'")
          sql(s"INSERT INTO $table $source")
          assert(writtenByVelox(table).nonEmpty && !writtenByVelox(table).exists(identity))
      }
      checkAnswer(spark.table(native), spark.table(vanilla))
    }
  }

  test("INSERT into a table of another format is left alone") {
    withTable(native) {
      sql(s"CREATE TABLE $native (id BIGINT, value STRING, part INT) USING parquet")
      val plans = DeltaTestUtils.withAllPlansCaptured(spark) {
        sql(s"INSERT INTO $native $source")
        sql(s"INSERT OVERWRITE $native $source")
      }.map(_.executedPlan)
      assert(plans.nonEmpty && !plans.exists(isNativeCommand), plans.mkString("\n"))
      checkAnswer(spark.table(native), spark.sql(source))
    }
  }
}
