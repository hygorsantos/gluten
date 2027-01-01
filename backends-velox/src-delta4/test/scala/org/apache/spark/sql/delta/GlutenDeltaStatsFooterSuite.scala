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
package org.apache.spark.sql.delta

import org.apache.gluten.config.{GlutenConfig, VeloxDeltaConfig}
import org.apache.gluten.execution.HashAggregateExecTransformer

import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.GlutenDeltaJobStatsTracker
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf

import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

/** Statistics taken from the Parquet footer must be the ones Delta's own writer records. */
class GlutenDeltaStatsFooterSuite extends QueryTest with DeltaSQLCommandTest {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.ANSI_ENABLED.key, "false")
      .set(GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key, "false")
      .set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "UTC")
      .set(DeltaSQLConf.DELTA_COLLECT_STATS.key, "true")
      .set(VeloxDeltaConfig.ENABLE_STATS_FROM_PARQUET_FOOTER.key, "true")
      .set("spark.databricks.delta.optimizeWrite.enabled", "false")
  }

  /** The statistics of the only file `query` writes, and the statistics plans that ran for it. */
  private def write(query: String, nativeWrite: Boolean): (String, Seq[SparkPlan]) = {
    var result: (String, Seq[SparkPlan]) = null
    withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> nativeWrite.toString) {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val plans = new ConcurrentLinkedQueue[SparkPlan]()
          GlutenDeltaJobStatsTracker.withStatsPlanObserver {
            (statsPath, plan) => if (statsPath.toUri.getPath == path) plans.add(plan)
          } {
            spark.sql(query).coalesce(1).write.format("delta").save(path)
          }
          val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
          assert(files.length == 1)
          result = (files.head.stats, plans.asScala.toSeq)
      }
    }
    result
  }

  private def checkStats(query: String, usesPlan: Boolean): Seq[SparkPlan] = {
    val (expected, _) = write(query, nativeWrite = false)
    val (actual, plans) = write(query, nativeWrite = true)
    assert(expected != null && actual == expected)
    assert(plans.nonEmpty == usesPlan, plans.map(_.treeString).mkString("\n"))
    plans
  }

  test("top-level columns need no statistics plan") {
    checkStats(
      """select if(id % 3 = 0, null, id - 500) l, cast(id - 500 as int) i,
        |  cast(id - 500 as smallint) sh, cast(id % 100 - 50 as tinyint) b,
        |  date_add(date'1970-01-01', cast(id - 500 as int)) dt,
        |  timestamp_micros(id * 86400000001 - 40000000000001) ts,
        |  cast((id - 500) * 1.01 as decimal(5, 2)) d5, cast((id - 500) * 1.01 as decimal(18, 2)) d18,
        |  cast(id - 500 as decimal(20, 2)) d20, cast(id - 500 as decimal(38, 10)) d38,
        |  concat(repeat('a', 31), id) s, if(id < 100, '', 'é') e, cast(null as string) n,
        |  id % 2 = 0 bo
        |from range(1000)""".stripMargin,
      usesPlan = false
    )
  }

  test("extreme values") {
    checkStats(
      """select if(id = 0, 9223372036854775807L, -9223372036854775807L - 1) l,
        |  cast(concat(if(id = 0, '', '-'), repeat('9', 38)) as decimal(38, 0)) d38,
        |  cast(concat(if(id = 0, '', '-'), repeat('9', 18), '.99') as decimal(20, 2)) d20,
        |  cast(if(id = 0, '9999-12-31', '0001-01-01') as date) dt,
        |  cast(if(id = 0, '9999-12-31 23:59:59.999999', '0001-01-01 00:00:00.000001') as timestamp) ts
        |from range(2)""".stripMargin,
      usesPlan = false
    )
  }

  test("floating-point and nested columns stay in the statistics plan") {
    val plans = checkStats(
      """select id, if(id % 2 = 0, double('NaN'), -0.0D) d, if(id % 2 = 0, 0.0f, -0.0f) f,
        |  if(id % 5 = 0, null, named_struct('a', if(id % 2 = 0, null, id))) st,
        |  if(id % 3 = 0, null, array(id, null)) ar
        |from range(100)""".stripMargin,
      usesPlan = true
    )
    // Min, max and null count of id come from the footer, so no aggregate reads it.
    plans.foreach {
      plan =>
        val aggregates = plan.collect { case a: HashAggregateExecTransformer => a }
        assert(aggregates.nonEmpty, plan.treeString)
        assert(
          !aggregates.exists(_.aggregateExpressions.exists(_.references.exists(_.name == "id"))),
          plan.treeString)
    }
  }

  test("several row groups") {
    withSQLConf(
      "spark.gluten.sql.native.parquet.write.blockRows" -> "100",
      GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "64") {
      // One row group holds only nulls.
      checkStats(
        """select id, if(id between 200 and 299, null, cast(-id as decimal(20, 2))) d,
          |  if(id between 200 and 299, null, cast(id as string)) s
          |from range(1000)""".stripMargin,
        usesPlan = false
      )
    }
  }

  test("values the footer leaves out are read back") {
    // The writer drops a min or max longer than 4096 bytes.
    Seq("repeat('z', 5000)", "concat('!', repeat('b', 5000))").foreach {
      longValue =>
        checkStats(
          s"""select id, if(id = 7, $longValue, if(id % 2 = 0, null, cast(id as string))) s
             |from range(100)""".stripMargin,
          usesPlan = false
        )
    }
  }
}
