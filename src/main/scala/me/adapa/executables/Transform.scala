package me.adapa.executables

import org.apache.spark.sql.SparkSession

class Transform(jobConfigPath: String, sparkSession: SparkSession) extends PipelineApplication {

  override def execute(): Unit = ???
  override var _spark: SparkSession = ???

}
object Transform {
  def apply(jobConfigPath: String, sparkSession: SparkSession): Transform = new Transform(jobConfigPath, sparkSession)
}
