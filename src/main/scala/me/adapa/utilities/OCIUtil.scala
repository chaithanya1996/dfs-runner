package me.adapa.utilities

import com.oracle.bmc.Region
import com.oracle.bmc.objectstorage.ObjectStorageClient
import com.oracle.bmc.objectstorage.model.ObjectSummary
import com.oracle.bmc.objectstorage.requests.{GetObjectRequest, ListObjectsRequest, PutObjectRequest}
import com.oracle.bmc.objectstorage.responses.PutObjectResponse
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.asScalaBufferConverter

object OCIUtil {

  val _sparkSession = DataFlowSparkSession.getSparkSession("DataFlowApplication")
  val _region = DataFlowSparkSession.getCurrentOciRegion(_sparkSession)
  case class ociPathComponent(bucket: String, namespace: String, prefix: String)

  def fetchOCIObject(ociPath: ociPathComponent ) : String = {

    println(s" Feteching :  ${_region}, ${ociPath.bucket} , ${ociPath.namespace} , ${ociPath.prefix} " )
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(_region)).build(provider)
    val objectStrageResponse = client.getObject(GetObjectRequest.builder().namespaceName(ociPath.namespace).bucketName(ociPath.bucket).objectName(ociPath.prefix).build())
    new String(objectStrageResponse.getInputStream.readAllBytes(),StandardCharsets.UTF_8)
  }


  def fetchOCIObject(ociBucket:String, ociNamespace: String, objectPrefix: String, ossRegion : String = null) : String = {
    var OSSRegion = _region
    if (ossRegion!=null){
      OSSRegion = ossRegion
    }
    println(s" Feteching :  $OSSRegion, $ociBucket , $ociNamespace, $objectPrefix" )
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(OSSRegion)).build(provider)
    val objectStrageResponse = client.getObject(GetObjectRequest.builder().namespaceName(ociNamespace).bucketName(ociBucket).objectName(objectPrefix).build())
    new String(objectStrageResponse.getInputStream.readAllBytes(),StandardCharsets.UTF_8)
  }

  def parseOciPath(path: String): Either[String, ociPathComponent] = {
    val OciPath = """oci://([^@/]+)@([^/]+)/?(.*)""".r
    path match {
      case OciPath(bucket, namespace, prefix) => Right(ociPathComponent(bucket, namespace, prefix))
      case _ => Left(s"Invalid OCI path: '$path', expected oci://bucket@namespace/prefix")
    }
  }

  def putObject(bucketName: String, namespace: String, objectName: String, content: Array[Byte], ossRegion : String = null): PutObjectResponse = {
    var OSSRegion = _region
    if (ossRegion!=null){
      OSSRegion = ossRegion
    }
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(OSSRegion)).build(provider)
    try {

      val request = PutObjectRequest.builder()
        .namespaceName(namespace)
        .bucketName(bucketName)
        .objectName(objectName)
        .putObjectBody(new ByteArrayInputStream(content))
        .contentLength(content.length.toLong)
        .build()

      val objectStorageResponse = client.putObject(request)
      println(s"Uploaded $objectName successfully - response: ${objectStorageResponse.toString}")
      return objectStorageResponse
    } finally {
      client.close()
    }
  }

  def getPartFiles(
                    objects: List[ObjectSummary],
                    partitionNumber: Int
                  ): List[ObjectSummary] = {

    val partitionPrefix = f"part-$partitionNumber%05d-"

    objects.filter { obj =>
      obj.getName.split("/").last.startsWith(partitionPrefix)
    }
  }

  def listAllObjects(
                      namespace: String,
                      bucketName: String,
                      prefix: String,
                      ossRegion : String = null
                    ): List[ObjectSummary] = {
    var OSSRegion = _region
    if (ossRegion!=null){
      OSSRegion = ossRegion
    }
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(OSSRegion)).build(provider)
    val objects = ListBuffer.empty[ObjectSummary]
    var nextStart: Option[String] = None

    do {
      val requestBuilder = ListObjectsRequest.builder()
        .namespaceName(namespace)
        .bucketName(bucketName)
        .prefix(prefix)
        .limit(1000)

      nextStart.foreach(requestBuilder.start)

      val response = client.listObjects(requestBuilder.build())

      objects ++= response.getListObjects
        .getObjects
        .asScala

      nextStart = Option(response.getListObjects.getNextStartWith)

    } while (nextStart.isDefined)

    objects.toList
  }



  // returns (partitionId, minRow, maxRow) for each partition
//  def minMaxPerPartition(df: DataFrame): RDD[(Int, Row, Row)] = {
//    val schema = df.schema
//    df.rdd.mapPartitionsWithIndex { (partId, it) =>
//      if (!it.hasNext) Iterator.empty
//      else {
//        val rows = it.toArray
//        val (minRow, maxRow) = minMaxViaRdd(
//          df.sparkSession.createDataFrame(
//            df.sparkSession.sparkContext.parallelize(rows),
//            schema
//          )
//        )
//        Iterator((partId, minRow, maxRow))
//      }
//    }
//  }

}
