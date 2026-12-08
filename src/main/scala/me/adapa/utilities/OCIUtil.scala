package me.adapa.utilities

import com.oracle.bmc.Region
import com.oracle.bmc.objectstorage.ObjectStorageClient
import com.oracle.bmc.objectstorage.model.{CopyObjectDetails, ObjectSummary}
import com.oracle.bmc.objectstorage.requests.{CopyObjectRequest, GetObjectRequest, ListObjectsRequest, PutObjectRequest}
import com.oracle.bmc.objectstorage.responses.{CopyObjectResponse, PutObjectResponse}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.asScalaBufferConverter

object OCIUtil {

  case class ociPathComponent(bucket: String, namespace: String, prefix: String)

  def fetchOCIObjectBytes(ociPath: ociPathComponent, region: String): Array[Byte] = {
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(region)).build(provider)
    try {
      val response = client.getObject(GetObjectRequest.builder().namespaceName(ociPath.namespace).bucketName(ociPath.bucket).objectName(ociPath.prefix).build())
      val input = response.getInputStream
      try input.readAllBytes() finally input.close()
    } finally client.close()
  }

  def fetchOCIObject(ociPath: ociPathComponent, region: String) : String = {
    println(s" Feteching :  ${region}, ${ociPath.bucket} , ${ociPath.namespace} , ${ociPath.prefix} " )
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(region)).build(provider)
    val objectStrageResponse = client.getObject(GetObjectRequest.builder().namespaceName(ociPath.namespace).bucketName(ociPath.bucket).objectName(ociPath.prefix).build())
    new String(objectStrageResponse.getInputStream.readAllBytes(),StandardCharsets.UTF_8)
  }


  def fetchOCIObject(ociBucket:String, ociNamespace: String, objectPrefix: String, ossRegion : String ) : String = {

    println(s" Feteching :  $ossRegion, $ociBucket , $ociNamespace, $objectPrefix" )
    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(ossRegion)).build(provider)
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

  def putObjectBytes(bucketName: String, namespace: String, objectName: String, content: Array[Byte], ossRegion : String ): PutObjectResponse = {

    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(ossRegion)).build(provider)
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

  /**
   * Request an OCI Object Storage copy from a source object to a destination object.
   * The copy is submitted through the source region and may complete asynchronously;
   * inspect the returned response/work request status if completion must be awaited.
   *
   * @param source source bucket, namespace, and object name
   * @param sourceRegion OCI region containing the source object
   * @param destination destination bucket, namespace, and object name
   * @param destinationRegion OCI region for the destination bucket
   * @return OCI response containing the copy work request details
   */
  def copyObject(
                  source: ociPathComponent,
                  sourceRegion: String,
                  destination: ociPathComponent,
                  destinationRegion: String
                ): CopyObjectResponse = {
    require(source.prefix.nonEmpty, "source object name must be supplied")
    require(destination.prefix.nonEmpty, "destination object name must be supplied")

    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(sourceRegion)).build(provider)
    try {
      val details = CopyObjectDetails.builder()
        .sourceObjectName(source.prefix)
        .destinationRegion(destinationRegion)
        .destinationNamespace(destination.namespace)
        .destinationBucket(destination.bucket)
        .destinationObjectName(destination.prefix)
        .build()

      val request = CopyObjectRequest.builder()
        .namespaceName(source.namespace)
        .bucketName(source.bucket)
        .copyObjectDetails(details)
        .build()

      client.copyObject(request)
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
                      ossRegion : String
                    ): List[ObjectSummary] = {

    val provider = DataFlowSparkSession.getBMCObjectStorageclinet
    val client = ObjectStorageClient.builder().region(Region.valueOf(ossRegion)).build(provider)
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

  /** Return the files produced by a Spark write, including files in partition directories. */
  def listSparkDataFiles(path: String, region: String): List[String] = {
    val location = parseOciPath(path).fold(error => throw new IllegalArgumentException(error), identity)
    listAllObjects(location.namespace, location.bucket, location.prefix, region)
      .iterator.map(_.getName)
      .filter(name => name.substring(name.lastIndexOf('/') + 1).startsWith("part-"))
      .map(name => s"oci://${location.bucket}@${location.namespace}/$name")
      .toList.sorted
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
