package me.adapa.executables

import org.apache.spark.sql.SparkSession

trait PipelineApplication {
  var _spark : SparkSession
  def execute()
}
