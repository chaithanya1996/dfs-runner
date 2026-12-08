package me.adapa.executables

import com.oracle.bmc.model.BmcException
import com.oracle.bmc.dataintegration.model.PrimaryKey
import me.adapa.entities.{BaseDataLoaderConfig, Columns}
import me.adapa.utilities.{BloomFilterUtils, DataFlowSparkSession, JsonUtil, OCIUtil, SparkObservability}
import me.adapa.utilities.JsonUtil.{readInputDataSetsFromOM, readOpsConfig}
import me.adapa.utilities.ValidationUtil.{readFileContentSpark, readJsonAsObject}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, SaveMode, SparkSession}
import org.json4s._
import org.json4s.jackson.JsonMethods._

import scala.collection.mutable
class Basedata(jobConfig: BaseDataLoaderConfig, sparkSession: SparkSession) extends PipelineApplication {
  override var _spark: SparkSession = sparkSession
  private val CorruptRecordColumn = "_corrupt_record"
  private val ValidationErrorsColumn = "_validation_errors"
  private val DatasetNameColumn = "_dataset_name"
  private val SourcePathColumn = "_source_path"
  private val RejectedRecordColumn = "_rejected_record"

  /**
   * Reads an extract dataset from Oracle Object Storage, validates each record against the supplied authoritative
   * schema, writes valid records to the output path, and writes rejected records with validation details to the
   * error record location. The output writer can enable Parquet bloom filters for selected columns and partition
   * the valid dataset when partition columns are supplied.
   *
   * @param datasetName logical name of the dataset being processed.
   * @param extractPathFileLocation Spark-readable source path for the extract data in Oracle Object Storage.
   * @param sparkSession Spark session used to read, validate, and write the dataset.
   * @param outputPath destination path for validated records.
   * @param schema authoritative schema used for column selection, casting, mandatory checks, and length checks.
   * @param errorRecordLocation destination path for rejected records and their validation errors.
   * @param bloomFilterColumns output columns for which Parquet bloom filter options should be enabled.
   * @param partitionColumns optional output partition columns; no partitioning is applied when empty.
   * @param inputFormat source format understood by Spark, defaulting to CSV.
   * @param outputFormat output format understood by Spark, defaulting to Parquet.
   * @param inputOptions extra Spark reader options used while loading the source data.
   * @param saveMode Spark save mode used for both valid and rejected output datasets.
   */
  def processExtractDataset(
                             datasetName: String,
                             primaryKeycolumn: List[String],
                             extractPathFileLocation: String,
                             noOfExtractedRows : Int,
                             sparkSession: SparkSession,
                             outputBucketPath: String,
                             schema: List[Columns],
                             errorRecordLocation: String,
                             partitionColumns: Seq[String] = Seq.empty,
                             inputFormat: String = "csv",
                             outputFormat: String = "parquet",
                             inputOptions: Map[String, String] = Map("header" -> "true"),
                             saveMode: SaveMode = SaveMode.Overwrite,
                             jobId : String
                           ): Unit = {
    require(datasetName.trim.nonEmpty, "datasetName must be supplied")
    require(extractPathFileLocation.trim.nonEmpty, "oracleObjectStoragePath must be supplied")
    require(outputBucketPath.trim.nonEmpty, "outputPath must be supplied")
    require(errorRecordLocation.trim.nonEmpty, "errorRecordLocation must be supplied")
    require(schema.nonEmpty, "schema must contain at least one column")
   val region  = DataFlowSparkSession.getCurrentOciRegion(sparkSession)
    val expectedColumns = schema.map(_.colName)
//    val invalidBloomColumns = bloomFilterColumns.diff(expectedColumns)
//    require(
//      invalidBloomColumns.isEmpty,
//      s"Bloom filter columns are not present in schema for $datasetName: ${invalidBloomColumns.mkString(",")}"
//    )
    val invalidPartitionColumns = partitionColumns.diff(expectedColumns)
    require(
      invalidPartitionColumns.isEmpty,
      s"Partition columns are not present in schema for $datasetName: ${invalidPartitionColumns.mkString(",")}"
    )

    val rawDataFrame = readRawDataFrame(
      sparkSession,
      extractPathFileLocation,
      inputFormat,
      inputOptions,
      expectedColumns
    )

    val normalizedDataFrame = addMissingSchemaColumns(rawDataFrame, expectedColumns)
    val validatedDataFrame = validateAndCastDataFrame(normalizedDataFrame, schema)
    val noparts:Int = (noOfExtractedRows/50000)
    val validRecords = validatedDataFrame
      .withColumn("SRC_REC_ID",concat_ws("_",primaryKeycolumn.map(col): _*))
      .filter(size(col(ValidationErrorsColumn)) === 0)
      .select((schema.map(c => col(c.colName)) ++
        (if (expectedColumns.contains("SRC_REC_ID")) Nil else List(col("SRC_REC_ID")))): _*)
      .repartition(Math.max(noparts,1))

    val bloomFilterColumns = List[String]("SRC_REC_ID")
    val errorRecords = validatedDataFrame
      .filter(size(col(ValidationErrorsColumn)) > 0)
      .withColumn(ValidationErrorsColumn, concat_ws(",", col(ValidationErrorsColumn)))
      .withColumn(DatasetNameColumn, lit(datasetName))
      .withColumn(SourcePathColumn, lit(extractPathFileLocation))

    errorRecords.write
      .mode(saveMode)
      .format(outputFormat)
      .save(errorRecordLocation)

//    val writer = applyBloomFilterOptions(
//      validRecords.write
//        .mode(saveMode)
//        .format(outputFormat),
//      bloomFilterColumns
//    )
    val observability = new SparkObservability
    val writer= observability.observeLoaded(validRecords).write
      .mode(saveMode)
      .format(outputFormat)

    val dataSetOutputPath = outputBucketPath + "Basedata/"+ datasetName + "/data/" + jobId + "/"
    val metaDataSetOutputPath = outputBucketPath + "Basedata/"+ datasetName + "/metadata/" + jobId + "/"
    if (partitionColumns.nonEmpty) {
      writer.partitionBy(partitionColumns: _*).save(dataSetOutputPath)
    } else {
      writer.save(dataSetOutputPath)
    }
    val currentStatePath = outputBucketPath + "Basedata/"+ datasetName + "/metadata/current.json"
    val currentState = try {
      Some(JsonUtil.readCurrentDataSetState(currentStatePath, region))
    } catch {
      case e: BmcException if e.getStatusCode == 404 => None
    }

    val reworkedBlooms: Map[String, List[String]] = currentState match {
      case None =>
        // First load: there are no prior rows or bloom filters to merge.
        BloomFilterUtils.constructmetaDataForSparkDatasetAndWrite(validRecords,bloomFilterColumns,dataSetOutputPath,metaDataSetOutputPath).toMap
      case Some(state) =>
        val candidateFileList = BloomFilterUtils.selectCandidateParquetFiles(validRecords,primaryKeyColumn = "SRC_REC_ID",state.bloomFilters,BloomFilterUtils.loadBloomFromStorage(region))
        if (candidateFileList.isEmpty) {
          state.bloomFilters ++ BloomFilterUtils.constructmetaDataForSparkDatasetAndWrite(validRecords,bloomFilterColumns,dataSetOutputPath,metaDataSetOutputPath).toMap
        } else {
          val existingRowsDF = sparkSession.read.format("parquet").load(candidateFileList: _*)
          observability.observeUpdates(validRecords, existingRowsDF, primaryKeycolumn)
          val untouchedRows = existingRowsDF.join(validatedDataFrame,primaryKeycolumn, "leftanti")
          val processedRecords = validRecords.unionByName(untouchedRows)
          val mergedWriter = processedRecords.write.mode("overwrite").format(outputFormat)
          if (partitionColumns.nonEmpty) {
            mergedWriter.partitionBy(partitionColumns: _*).save(dataSetOutputPath)
          } else {
            mergedWriter.save(dataSetOutputPath)
          }
          val loadBloomFilters = BloomFilterUtils.constructmetaDataForSparkDatasetAndWrite(processedRecords,bloomFilterColumns,dataSetOutputPath,metaDataSetOutputPath)
          val affectedBlooms = BloomFilterUtils.affectedKeysWithUnaffectedValues(state.bloomFilters,candidateFileList)
          val unAffectedBlooms = state.bloomFilters.filterKeys(bloomKey => !affectedBlooms.contains(bloomKey))
          val newBloomFilters = affectedBlooms.values.map(files => {
            BloomFilterUtils.constructandWriteBloomfiltersforParquetData(files,bloomFilterColumns.head,metaDataSetOutputPath,sparkSession)
          }).flatten.toMap
          newBloomFilters ++ unAffectedBlooms ++ loadBloomFilters
        }
    }
    val rowCounts = observability.metrics
    val writtenDataFiles = OCIUtil.listSparkDataFiles(dataSetOutputPath, region)
    require(rowCounts.loaded == 0L || writtenDataFiles.nonEmpty,
      s"No output data files found for $datasetName at $dataSetOutputPath")
    val dataFiles = (reworkedBlooms.values.flatten.toList ++ writtenDataFiles).distinct.sorted
    JsonUtil.writeMetaDatajson(jobId,dataFiles, reworkedBlooms,metaDataSetOutputPath, region, rowCounts)
    OCIUtil.copyObject(OCIUtil.parseOciPath(metaDataSetOutputPath+"metadata.json").right.get,region,OCIUtil.parseOciPath(currentStatePath).right.get,region)
  }



  /**
   * Builds a Basedata application instance by reading and parsing a base-data job configuration from the supplied
   * Spark-readable config path.
   *
   * @param jobConfigPath path to the base-data loader configuration file.
   * @param sparkSession Spark session used to read the configuration file.
   * @return a Basedata instance initialized with the parsed job configuration.
   */
  def apply(jobConfigPath: String, sparkSession: SparkSession): Basedata = {
    val basedataConfigString = readFileContentSpark(jobConfigPath,sparkSession)
    implicit val formats: Formats = DefaultFormats
    val baseDataLoaderConfig = parse(basedataConfigString).extract[BaseDataLoaderConfig]
    new Basedata(baseDataLoaderConfig, sparkSession)
  }

  /**
   * Loads the source dataset as a raw DataFrame. CSV and JSON inputs are read in permissive mode with all expected
   * schema columns as strings so malformed rows can be captured instead of failing the job immediately; other formats
   * are delegated to Spark's native reader for that format.
   *
   * @param sparkSession Spark session used to create the reader.
   * @param path Spark-readable source path.
   * @param inputFormat source data format such as csv, json, or parquet.
   * @param inputOptions extra Spark reader options.
   * @param expectedColumns column names from the authoritative schema.
   * @return a raw DataFrame loaded from the source path.
   */
  private def readRawDataFrame(
                                sparkSession: SparkSession,
                                path: String,
                                inputFormat: String,
                                inputOptions: Map[String, String],
                                expectedColumns: List[String]
                              ): DataFrame = {
    val normalizedFormat = inputFormat.trim.toLowerCase
    val baseReader = sparkSession.read
      .format(normalizedFormat)
      .options(inputOptions)

    normalizedFormat match {
      case "csv" =>
        val rawSchema = StructType(expectedColumns.map(columnName => StructField(columnName, StringType, nullable = true)) :+
          StructField(CorruptRecordColumn, StringType, nullable = true))
        baseReader
          .option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", CorruptRecordColumn)
          .schema(rawSchema)
          .load(path)
      case "json" =>
        val rawSchema = StructType(expectedColumns.map(columnName => StructField(columnName, StringType, nullable = true)) :+
          StructField(CorruptRecordColumn, StringType, nullable = true))
        baseReader
          .option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", CorruptRecordColumn)
          .schema(rawSchema)
          .load(path)
      case _ =>
        baseReader.load(path)
    }
  }

  /**
   * Adds any authoritative schema columns that are missing from the loaded DataFrame as nullable string columns.
   * This lets downstream validation reject missing mandatory values consistently instead of failing on unresolved
   * columns.
   *
   * @param dataFrame raw source DataFrame.
   * @param expectedColumns column names required by the authoritative schema.
   * @return a DataFrame containing at least every expected schema column.
   */
  private def addMissingSchemaColumns(
                                       df: DataFrame,
                                       expectedColumns: List[String]
                                     ): DataFrame = {

    val existingColumns = df.columns.toSet

    val columns = df.columns.map(col) ++
      expectedColumns
        .filterNot(existingColumns.contains)
        .map(c => lit(null).cast(StringType).alias(c))

    df.select(columns: _*)
  }

  /**
   * Validates raw records against the authoritative schema and casts valid field values to Spark SQL data types.
   * Each row receives a validation error array that records malformed source rows, missing mandatory values,
   * failed casts, and length violations; the original rejected values are preserved as JSON for error output.
   *
   * @param dataFrame raw DataFrame containing source values.
   * @param schema authoritative dataset schema.
   * @return a DataFrame with typed schema columns, rejected-record JSON, and validation error details.
   */
  private def validateAndCastDataFrame(dataFrame: DataFrame, schema: List[Columns]): DataFrame = {
    val expectedColumns = schema.map(_.colName)
    val rejectedRecord = to_json(struct(expectedColumns.map(columnName => col(columnName).as(columnName)): _*)).as(RejectedRecordColumn)
    val castColumns = schema.map { columnDefinition =>
      val columnName = columnDefinition.colName
      val sparkType = toSparkDataType(columnDefinition.datatype, columnDefinition.length)
      trimToNull(col(columnName)).cast(sparkType).as(columnName)
    }

    val corruptRecordError = when(col(CorruptRecordColumn).isNotNull, lit("source record is malformed"))
    val validationErrors = schema.map { columnDefinition =>
      val columnName = columnDefinition.colName
      val sparkType = toSparkDataType(columnDefinition.datatype, columnDefinition.length)
      val normalizedValue = trimToNull(col(columnName))
      val castValue = normalizedValue.cast(sparkType)
      val isMandatory = columnDefinition.mandatory.getOrElse(false)
      val mandatoryMissing = if (isMandatory) normalizedValue.isNull else lit(false)
      val valueTooLong = columnDefinition.length
        .map(maxLength => length(normalizedValue) > lit(maxLength))
        .getOrElse(lit(false))

      when(mandatoryMissing, lit(s"$columnName: mandatory value is missing"))
        .when(normalizedValue.isNotNull && castValue.isNull, lit(s"$columnName: invalid ${columnDefinition.datatype}"))
        .when(valueTooLong, lit(s"$columnName: exceeds allowed length"))
    }

    dataFrame
      .withColumn(CorruptRecordColumn, if (dataFrame.columns.contains(CorruptRecordColumn)) col(CorruptRecordColumn) else lit(null))
      .select((castColumns :+ rejectedRecord :+ array((corruptRecordError +: validationErrors): _*).as(ValidationErrorsColumn)): _*)
      .withColumn(ValidationErrorsColumn, expr(s"filter($ValidationErrorsColumn, error -> error is not null)"))
  }

  /**
   * Converts a Spark column to string, trims surrounding whitespace, and treats empty strings as null values.
   *
   * @param column source Spark column expression.
   * @return normalized Spark column expression.
   */
  private def trimToNull(column: Column): Column = {
    when(trim(column.cast(StringType)) === "", lit(null)).otherwise(trim(column.cast(StringType)))
  }

  /**
   * Adds Parquet bloom filter writer options for the requested output columns.
   *
   * @param writer DataFrameWriter configured for the valid output dataset.
   * @param bloomFilterColumns columns that should have Parquet bloom filters enabled.
   * @return the same writer with bloom filter options applied.
   */
  private def applyBloomFilterOptions(
                                       writer: org.apache.spark.sql.DataFrameWriter[org.apache.spark.sql.Row],
                                       bloomFilterColumns: Seq[String]
                                     ): org.apache.spark.sql.DataFrameWriter[org.apache.spark.sql.Row] = {
    bloomFilterColumns.foldLeft(writer.option("parquet.bloom.filter.enabled", bloomFilterColumns.nonEmpty.toString)) {
      case (currentWriter, columnName) =>
        currentWriter
          .option(s"parquet.bloom.filter.enabled#$columnName", "true")
          .option(s"parquet.bloom.filter.expected.ndv#$columnName", "1000000")
          .option(s"parquet.bloom.filter.fpp#$columnName", "0.05")
    }
  }

  /**
   * Maps source/object-model data type names to Spark SQL data types used for validation casts and output schema.
   * Unknown types are treated as strings so the loader remains tolerant of unmapped textual fields.
   *
   * @param dataType source/object-model data type name.
   * @param length optional declared length from the source schema.
   * @return Spark SQL DataType used for casting.
   */
  private def toSparkDataType(dataType: String, length: Option[Int]): DataType = {
    val normalizedType = dataType.trim.toUpperCase
    normalizedType match {
      case decimalType if decimalType.startsWith("DECIMAL") || decimalType.startsWith("NUMBER") || decimalType == "BIGDECIMAL" =>
        DecimalType(38, 10)
      case "FLOAT" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" | "MONEY" =>
        DoubleType
      case "INTEGER" | "INT" =>
        IntegerType
      case "BIGINT" | "LARGEINT" | "LONG" | "UNSIGNED INTEGER" | "UNSIGNED TINYINT" | "UNSIGNED SMALLINT" | "SMALLINT" | "TINYINT" | "INTERVAL" =>
        LongType
      case "BOOLEAN" | "BOOL" =>
        BooleanType
      case "DATE" =>
        DateType
      case "TIMESTAMP" | "DATETIME" =>
        TimestampType
      case "BINARY" =>
        BinaryType
      case _ =>
        StringType
    }
  }

  /**
   * Entry point for the base-data stage. Reads input dataset schemas from the object model, correlates them with
   * extract metadata from the job configuration, and dispatches each dataset for extract processing.
   */
  override def execute(): Unit = {
    def required[T](fieldName: String, value: Option[T]): T =
      value.getOrElse(throw new IllegalArgumentException(s"Missing required config field: $fieldName"))

    val modelObjectFile = required("modelObjectFile", jobConfig.modelObjectFile)
    val inputDataSets = required("inputDataSets", jobConfig.inputDataSets)
    val fawExtractsBucket = required("fawExtractsBucket", jobConfig.fawExtractsBucket)
    val fawDWHBucket = required("fawDWHBucket", jobConfig.fawDWHBucket)
    val fawInternalJobId = required("fawInternalJobId", jobConfig.fawInternalJobId)

    // Reading Input Datasets from OM
    val objectModelJvalue = readJsonAsObject(modelObjectFile,sparkSession)
    val inpustDataSetsFromOM = readInputDataSetsFromOM(objectModelJvalue)
    val inputDataSetFromExtract = mutable.HashMap[String,(String,Int)]()
    inputDataSets.foreach(inDs => inputDataSetFromExtract.put(inDs.name,(inDs.data,inDs.stats.rowCount.toInt)))
    inpustDataSetsFromOM.toParArray.foreach( f = dataset => {
      if (inputDataSetFromExtract.contains(dataset._1)) {
        val pkColumns = dataset._2.primaryKeyCols.split(",").toList.map(_.trim)
        val inputDatasetInfo = inputDataSetFromExtract.getOrElse(dataset._1, ("", 0))
        val extractFileLcoation = fawExtractsBucket + inputDatasetInfo._1
        val errorOutputPath = s"${fawDWHBucket.stripSuffix("/")}/Basedata/${dataset._1}/errors/$fawInternalJobId/"
        processExtractDataset(datasetName = dataset._1, primaryKeycolumn = pkColumns, extractPathFileLocation= extractFileLcoation, noOfExtractedRows = inputDatasetInfo._2, sparkSession = _spark,
          outputBucketPath = fawDWHBucket, schema = dataset._2.schema, errorRecordLocation = errorOutputPath, jobId = fawInternalJobId)
      }
    })

  }

}
object Basedata {
  /**
   * Factory method for creating a Basedata application from a job configuration path and Spark session.
   *
   * @param jobConfigPath path to the base-data loader configuration file.
   * @param sparkSession Spark session used by the created Basedata application.
   * @return a Basedata instance initialized from the supplied configuration path.
   */
  def apply(jobConfigPath: String, sparkSession: SparkSession): Basedata = {
    new Basedata(readOpsConfig[BaseDataLoaderConfig](jobConfigPath,sparkSession),sparkSession)
  }
}
