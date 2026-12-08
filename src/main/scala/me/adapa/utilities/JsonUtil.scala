package me.adapa.utilities

import com.fasterxml.jackson.databind.ObjectMapper
import com.oracle.bmc.objectstorage.responses.PutObjectResponse
import me.adapa.entities.{BaseDataLoaderConfig, Columns, DataSetSchema, DataSetStateJson}
import me.adapa.utilities.ValidationUtil.readJsonAsObject
import org.apache.spark.sql.SparkSession
import org.json4s.JsonAST.JValue
import org.json4s.jackson.JsonMethods
import org.json4s.{DefaultFormats, Extraction, Formats, JArray}

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import scala.collection.mutable


object JsonUtil {

  implicit val formats: DefaultFormats.type = DefaultFormats

  def writeMetaDatajson(jobId: String, dataFiles: List[String], bloomFiles: Map[String,List[String]], metaDataOutputPath: String, ossRegion: String, rowCounts: ExtractRowCounts): PutObjectResponse = {
    // Convert HashMap to JSON
    val jsonData = new DataSetStateJson(jobId,dataFiles,bloomFiles,Some(rowCounts))
    val metadataDWHoutputPath = OCIUtil.parseOciPath(metaDataOutputPath)
    val json = JsonMethods.compact(JsonMethods.render(Extraction.decompose(jsonData)))

    // Convert JSON to bytes
    val bytes: Array[Byte] = json.getBytes(StandardCharsets.UTF_8)
//    val inputStream = new ByteArrayInputStream(bytes)
    OCIUtil.putObjectBytes(metadataDWHoutputPath.right.get.bucket, metadataDWHoutputPath.right.get.namespace, metadataDWHoutputPath.right.get.prefix + "metadata.json" , bytes, ossRegion)
  }

  def readOpsConfig[T:Manifest](configPath: String,sparkSession:SparkSession): T = {
    implicit val formats: Formats = DefaultFormats
    val ossDefaultRegion = DataFlowSparkSession.getCurrentOciRegion(sparkSession)
    val ociObjectInfoTuple = OCIUtil.parseOciPath(configPath)
    if (ociObjectInfoTuple.isLeft){
      throw new RuntimeException(s"Malformed config from  + $configPath")
    }
    val baseDataLoaderConfig = OCIUtil.fetchOCIObject(ociObjectInfoTuple.right.get.bucket,ociObjectInfoTuple.right.get.namespace, ociObjectInfoTuple.right.get.prefix, ossDefaultRegion)
    JsonMethods.parse(baseDataLoaderConfig).extract[T]
  }


  def readSchemaTargetDataSets(objectModel: String, sparkSession: SparkSession):mutable.HashMap[String,List[Columns]] = {
    val inputDataSetSchema = readJsonAsObject(objectModel,sparkSession)
    var listOfSchemas = List[DataSetSchema]()
    // read inputDatasetSchema
    val inputDataset = ( inputDataSetSchema \ "inputDataSets").extract[List[DataSetSchema]]
    listOfSchemas = listOfSchemas ::: inputDataset
    val serialOpsList  = (inputDataSetSchema \ "serialOps" ).asInstanceOf[JArray].arr
    for( serialOp <- serialOpsList){
      listOfSchemas = listOfSchemas ::: (serialOp \ "targetDataSets").extract[List[DataSetSchema]]
    }
    val dataSetSchemaMap = mutable.HashMap[String,List[Columns]]()
    for (dataSetSchema <- listOfSchemas){
      dataSetSchemaMap.put(dataSetSchema.name,dataSetSchema.schema)
    }
    dataSetSchemaMap
  }

  def readCurrentDataSetState(dataSetStateJsonpath: String, ossregion:String): DataSetStateJson = {
    val setStateJson = OCIUtil.parseOciPath(dataSetStateJsonpath).right.get
    val jsonString = OCIUtil.fetchOCIObject(setStateJson.bucket,setStateJson.namespace,setStateJson.prefix,ossregion)
    JsonMethods.parse(jsonString).extract[DataSetStateJson]
  }



  def readInputDataSetsFromOM(objectModel: JValue) : mutable.HashMap[String,DataSetSchema] = {
    implicit val formats: DefaultFormats.type = DefaultFormats
    // read inputDatasetSchema
    val inputDataset = (objectModel \ "inputDataSets").children
      .filterNot(dataset => (dataset \ "inputModelType").extractOpt[String].contains("INLINE"))
      .map(_.extract[DataSetSchema])
    val dataSetSchemaMap = mutable.HashMap[String,DataSetSchema]()
    for (dataSetSchema <- inputDataset){
      dataSetSchemaMap.put(dataSetSchema.name,dataSetSchema)
    }
    dataSetSchemaMap
  }

}
