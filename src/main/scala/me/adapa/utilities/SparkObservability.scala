package me.adapa.utilities

import org.apache.spark.sql.{DataFrame, Observation}
import org.apache.spark.sql.functions.{col, count, lit}

/** Collects per-extract metrics from Spark actions, without sharing observations between datasets. */
class SparkObservability {
  private val loadedObservation = Observation("loaded_rows")
  private val updatedObservation = Observation("updated_rows")
  private var updatesObserved = false

  def observeLoaded(rows: DataFrame): DataFrame =
    rows.observe(loadedObservation, count(lit(1)).as("rows"))

  /** Count incoming valid rows whose primary key is already present. */
  def observeUpdates(incoming: DataFrame, existing: DataFrame, primaryKeys: Seq[String]): Unit = {
    val existingKeys = existing.select(primaryKeys.map(col): _*).distinct()
    val updatedRows = incoming.join(existingKeys, primaryKeys, "left_semi")
      .observe(updatedObservation, count(lit(1)).as("rows"))
    updatedRows.count()
    updatesObserved = true
  }

  def metrics: ExtractRowCounts = ExtractRowCounts(
    loaded = loadedObservation.get("rows").asInstanceOf[Long],
    updated = if (updatesObserved) updatedObservation.get("rows").asInstanceOf[Long] else 0L,
    deleted = 0L // The extract processing path does not perform deletes.
  )
}

case class ExtractRowCounts(loaded: Long, updated: Long, deleted: Long)
