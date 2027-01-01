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
package org.apache.spark.sql.delta.stats

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData}
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, PrimitiveType}
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import java.math.{BigDecimal, BigInteger}

import scala.collection.JavaConverters._

/**
 * Delta statistics that equal what the Parquet writer has already put in the footer of the file, so
 * that no aggregation has to go over the rows a second time.
 *
 * Only aggregates over whole top-level columns whose footer values are exact are accepted. The rest
 * stay in the statistics plan:
 *   - min and max of FLOAT and DOUBLE: Parquet leaves NaN out and turns 0.0 into -0.0 or back,
 *     while Spark sorts NaN last.
 *   - anything inside a struct, and the null count of a struct, array or map: Parquet counts nulls
 *     of leaf columns by definition level, not nulls of the field.
 *   - strings with a collation, which Parquet doesn't sort by.
 *
 * Delta shortens strings after the aggregation, so the full min and max are what it needs. The
 * writer leaves out a min or max over 4096 bytes. That column's values are then read back.
 */
private[stats] object GlutenDeltaFooterStats {

  sealed trait FooterAggregate
  case object RowCount extends FooterAggregate
  case class NullCount(column: String) extends FooterAggregate
  case class MinValue(column: String, dataType: DataType) extends FooterAggregate
  case class MaxValue(column: String, dataType: DataType) extends FooterAggregate

  /** What the footer can answer for `aggregate`, or None when only the rows can. */
  def translate(
      aggregate: AggregateExpression,
      dataCols: Seq[Attribute]): Option[FooterAggregate] = {
    // The attribute of a column the file holds. Duplicate names can't be told apart in the footer.
    def column(expr: Expression): Option[Attribute] = expr match {
      case a: Attribute if dataCols.exists(_.exprId == a.exprId) =>
        val col = dataCols.find(_.exprId == a.exprId).get
        if (dataCols.count(_.name == col.name) == 1) Some(col) else None
      case _ => None
    }
    if (
      aggregate.filter.isDefined || aggregate.isDistinct ||
      aggregate.aggregateFunction.aggBufferAttributes.size != 1
    ) {
      return None
    }
    aggregate.aggregateFunction match {
      case Count(Seq(Literal(v, _))) if v != null => Some(RowCount)
      case Min(child) =>
        column(child).filter(c => hasExactMinMax(c.dataType)).map(c => MinValue(c.name, c.dataType))
      case Max(child) =>
        column(child).filter(c => hasExactMinMax(c.dataType)).map(c => MaxValue(c.name, c.dataType))
      case s: Sum if s.dataType == LongType =>
        nullIndicator(s.child)
          .flatMap(column)
          .filter(c => hasExactNullCount(c.dataType))
          .map(c => NullCount(c.name))
      case _ => None
    }
  }

  /** `c` in `CASE WHEN c IS NULL THEN 1 ELSE 0 END`. */
  private def nullIndicator(expr: Expression): Option[Expression] = expr match {
    case Cast(child, _: IntegralType, _, _) => nullIndicator(child)
    case CaseWhen(Seq((IsNull(c), IntegerLiteral(1))), Some(IntegerLiteral(0))) => Some(c)
    case If(IsNull(c), IntegerLiteral(1), IntegerLiteral(0)) => Some(c)
    case _ => None
  }

  private def hasExactMinMax(dataType: DataType): Boolean = dataType match {
    case ByteType | ShortType | IntegerType | LongType | DateType | TimestampType => true
    case _: DecimalType => true
    // Not the collated string types, which are other instances.
    case StringType => true
    case _ => false
  }

  private def hasExactNullCount(dataType: DataType): Boolean =
    hasExactMinMax(dataType) || (dataType match {
      case BooleanType | FloatType | DoubleType | BinaryType => true
      case _ => false
    })

  /** The aggregation buffer values of `aggregates` for the closed file `filePath`. */
  def read(
      filePath: String,
      conf: Configuration,
      aggregates: Seq[FooterAggregate],
      expectedRows: Long): InternalRow = {
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(filePath), conf))
    try {
      val blocks = reader.getFooter.getBlocks.asScala.toSeq
      val schema = reader.getFooter.getFileMetaData.getSchema
      val rows = blocks.map(_.getRowCount).sum
      if (rows != expectedRows) {
        throw new IllegalStateException(
          s"$filePath has $rows rows in its footer, but $expectedRows were written.")
      }
      val minMaxColumns = aggregates.collect {
        case MinValue(column, dataType) => column -> dataType
        case MaxValue(column, dataType) => column -> dataType
      }.toMap
      val columns = (minMaxColumns.keySet ++ aggregates.collect { case NullCount(c) => c })
        .map(name => name -> new FooterColumn(name, schema, blocks))
        .toMap
      val readBack = readMinMax(
        reader,
        minMaxColumns.keys.map(columns).filter(c => c.nonNullCount > 0 && c.minMax.isEmpty).toSeq)
      def minMax(name: String): Option[(Any, Any)] =
        columns(name).minMax.orElse(readBack.get(name))
      new GenericInternalRow(aggregates.map {
        case RowCount => rows
        case NullCount(column) => columns(column).nullCount
        case MinValue(column, dataType) =>
          minMax(column).map(v => toSpark(v._1, columns(column).primitive, dataType)).orNull
        case MaxValue(column, dataType) =>
          minMax(column).map(v => toSpark(v._2, columns(column).primitive, dataType)).orNull
      }.toArray[Any])
    } finally {
      reader.close()
    }
  }

  private class FooterColumn(val name: String, schema: MessageType, blocks: Seq[BlockMetaData]) {
    val descriptor: ColumnDescriptor = schema.getColumnDescription(Array(name))
    val primitive: PrimitiveType = descriptor.getPrimitiveType
    private val chunks: Seq[ColumnChunkMetaData] = blocks.map {
      block =>
        block.getColumns.asScala
          .find(c => c.getPath.size == 1 && c.getPath.toArray.head == name)
          .getOrElse(throw new IllegalStateException(s"No column $name in the Parquet footer."))
    }
    val nullCount: Long = chunks.map {
      chunk =>
        val stats = chunk.getStatistics
        if (stats == null || !stats.isNumNullsSet) {
          throw new IllegalStateException(s"No null count for column $name in the Parquet footer.")
        }
        stats.getNumNulls
    }.sum
    val nonNullCount: Long = chunks.map(_.getValueCount).sum - nullCount

    /** Over all row groups. None if a row group with values has no min and max. */
    val minMax: Option[(Any, Any)] = {
      val withValues = chunks.filter(c => c.getValueCount > c.getStatistics.getNumNulls)
      if (withValues.isEmpty || withValues.exists(!_.getStatistics.hasNonNullValue)) {
        None
      } else {
        val stats = withValues.map(_.getStatistics)
        val order = ordering(primitive)
        Some((
          stats.map(_.genericGetMin: Any).min(order),
          stats.map(_.genericGetMax: Any).max(order)))
      }
    }
  }

  private def ordering(primitive: PrimitiveType): Ordering[Any] =
    Ordering.comparatorToOrdering(primitive.comparator[Any]())

  /** Min and max of `columns` from their values in the file. */
  private def readMinMax(
      reader: ParquetFileReader,
      columns: Seq[FooterColumn]): Map[String, (Any, Any)] = {
    if (columns.isEmpty) {
      return Map.empty
    }
    val fileMetadata = reader.getFooter.getFileMetaData
    val projection =
      new MessageType(
        fileMetadata.getSchema.getName,
        columns.map(_.primitive: org.apache.parquet.schema.Type).asJava)
    reader.setRequestedSchema(projection)
    val converter = new GroupRecordConverter(projection).getRootConverter
    val result = scala.collection.mutable.Map.empty[String, (Any, Any)]
    var pages: PageReadStore = reader.readNextRowGroup()
    while (pages != null) {
      val store = new ColumnReadStoreImpl(pages, converter, projection, fileMetadata.getCreatedBy)
      columns.foreach {
        column =>
          val order = ordering(column.primitive)
          val values = store.getColumnReader(projection.getColumnDescription(Array(column.name)))
          var i = 0L
          while (i < values.getTotalValueCount) {
            if (values.getCurrentDefinitionLevel == column.descriptor.getMaxDefinitionLevel) {
              val value: Any = column.primitive.getPrimitiveTypeName match {
                case PrimitiveTypeName.INT32 => values.getInteger
                case PrimitiveTypeName.INT64 => values.getLong
                case _ => values.getBinary
              }
              result(column.name) = result.get(column.name) match {
                case None => (keep(value), keep(value))
                case Some((min, max)) if order.lt(value, min) => (keep(value), max)
                case Some((min, max)) if order.gt(value, max) => (min, keep(value))
                case Some(minMax) => minMax
              }
            }
            values.consume()
            i += 1
          }
      }
      pages = reader.readNextRowGroup()
    }
    result.toMap
  }

  /** The reader may reuse the bytes of a value. */
  private def keep(value: Any): Any = value match {
    case b: Binary => b.copy()
    case other => other
  }

  /**
   * Spark's internal value for a Parquet value. Fails on a layout the native writer doesn't use.
   */
  private def toSpark(value: Any, primitive: PrimitiveType, dataType: DataType): Any =
    (dataType, value) match {
      case (ByteType, v: Int) => v.toByte
      case (ShortType, v: Int) => v.toShort
      case (IntegerType | DateType, v: Int) => v
      case (LongType, v: Long) => v
      case (TimestampType, v: Long) if isMicros(primitive.getLogicalTypeAnnotation) => v
      case (d: DecimalType, v: Int) => decimal(BigInteger.valueOf(v), d)
      case (d: DecimalType, v: Long) => decimal(BigInteger.valueOf(v), d)
      case (d: DecimalType, v: Binary) => decimal(new BigInteger(v.getBytes), d)
      case (StringType, v: Binary) => UTF8String.fromBytes(v.getBytes)
      case _ =>
        throw new IllegalStateException(s"Unexpected Parquet type $primitive for $dataType.")
    }

  private def decimal(unscaled: BigInteger, dataType: DecimalType): Decimal =
    Decimal(new BigDecimal(unscaled, dataType.scale), dataType.precision, dataType.scale)

  private def isMicros(annotation: LogicalTypeAnnotation): Boolean = annotation match {
    case t: TimestampLogicalTypeAnnotation => t.getUnit == LogicalTypeAnnotation.TimeUnit.MICROS
    case _ => false
  }
}
