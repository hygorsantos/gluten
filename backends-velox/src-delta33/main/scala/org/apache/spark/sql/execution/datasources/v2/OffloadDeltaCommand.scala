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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.gluten.config.VeloxDeltaConfig
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode

import org.apache.spark.sql.delta.DeltaDynamicPartitionOverwriteCommand
import org.apache.spark.sql.delta.catalog.{DeltaCatalog, DeltaTableV2}
import org.apache.spark.sql.delta.commands.{DeleteCommand, DeltaCommand, OptimizeTableCommand, UpdateCommand}
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.ExecutedCommandExec
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand

/**
 * Runs Delta write commands in a Gluten transaction, which writes their data files natively.
 *
 * @param hasWriteGate
 *   whether the Gluten transaction checks `GlutenDeltaNativeWriteGate` before it writes natively,
 *   as it does on Spark 4.x. INSERT, the DataFrame writes planned like it, and OPTIMIZE ... ZORDER
 *   BY are only offloaded then.
 */
case class OffloadDeltaCommand(hasWriteGate: Boolean = false)
  extends OffloadSingleNode
  with DeltaCommand {
  override def offload(plan: SparkPlan): SparkPlan = {
    if (!VeloxDeltaConfig.get.enableNativeWrite) {
      return plan
    }
    plan match {
      case ExecutedCommandExec(uc: UpdateCommand) =>
        ExecutedCommandExec(GlutenDeltaLeafRunnableCommand(uc))
      case ExecutedCommandExec(dc: DeleteCommand) =>
        ExecutedCommandExec(GlutenDeltaLeafRunnableCommand(dc))
      case ExecutedCommandExec(optimize: OptimizeTableCommand) if shouldOffloadOptimize(optimize) =>
        ExecutedCommandExec(GlutenDeltaRunnableCommand(optimize))
      case ExecutedCommandExec(s @ SaveIntoDataSourceCommand(_, _: DeltaDataSource, _, _)) =>
        ExecutedCommandExec(GlutenDeltaLeafRunnableCommand(s))
      case ctas: AtomicCreateTableAsSelectExec if ctas.catalog.isInstanceOf[DeltaCatalog] =>
        GlutenDeltaLeafV2CommandExec(ctas)
      case rtas: AtomicReplaceTableAsSelectExec if rtas.catalog.isInstanceOf[DeltaCatalog] =>
        GlutenDeltaLeafV2CommandExec(rtas)
      case append: AppendDataExecV1 if hasWriteGate && append.table.isInstanceOf[DeltaTableV2] =>
        GlutenDeltaLeafV2CommandExec(append)
      case overwrite: OverwriteByExpressionExecV1
          if hasWriteGate && overwrite.table.isInstanceOf[DeltaTableV2] =>
        GlutenDeltaLeafV2CommandExec(overwrite)
      // Delta plans dynamic partition overwrite as its own command, not as a V2 write.
      case ExecutedCommandExec(dpo: DeltaDynamicPartitionOverwriteCommand) if hasWriteGate =>
        ExecutedCommandExec(GlutenDeltaRunnableCommand(dpo))
      case other => other
    }
  }

  // Only plain OPTIMIZE bin-packing and, with a write gate, ZORDER BY are supported for command
  // offload. The other variants, such as REORG, OPTIMIZE FULL, or liquid clustering, continue to
  // use Delta's original command path.
  private def shouldOffloadOptimize(optimize: OptimizeTableCommand): Boolean = {
    (hasWriteGate || optimize.zOrderBy.isEmpty) &&
    optimize.optimizeContext.reorg.isEmpty &&
    !optimize.optimizeContext.isFull &&
    !isClusteredOptimize(optimize)
  }

  private def isClusteredOptimize(optimize: OptimizeTableCommand): Boolean = {
    val snapshot = getDeltaTable(optimize.child, "OPTIMIZE").update()
    ClusteredTableUtils.isSupported(snapshot.protocol)
  }
}
