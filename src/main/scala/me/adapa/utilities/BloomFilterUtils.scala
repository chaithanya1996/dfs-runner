package me.adapa.utilities

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import com.google.common.hash.{BloomFilter, Funnels}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.util
import scala.collection.mutable

object BloomFilterUtils {

  def constructandWriteBloomfiltersforParquetData(parquetFilePaths: List[String], cols: String, metaDataOutputPath: String, sparkSession: SparkSession): mutable.Map[String, List[String]] = {
    val region = DataFlowSparkSession.getCurrentOciRegion(sparkSession)
    val expectedInsertions = 100000000L
    val falsePositiveProbability = 0.01
    if (parquetFilePaths.isEmpty) return mutable.Map.empty[String, List[String]]
    val metadataDWHoutputPath = OCIUtil.parseOciPath(metaDataOutputPath)
    val inputDF = sparkSession.read.parquet(parquetFilePaths: _*)
    val keysRDD = inputDF
      .select(inputDF.col(cols).cast("string")).repartition(1)
      .na.drop()
      .rdd
      .map(row => row.getString(0))

    val bloomFilterInfo = keysRDD.mapPartitionsWithIndex((partIndx, iterator) => {
      val bloomFilter =
        BloomFilter.create[CharSequence](
          Funnels.stringFunnel(StandardCharsets.UTF_8),
          expectedInsertions,
          falsePositiveProbability
        )
      iterator.foreach { key =>
        bloomFilter.put(key)
      }

      val bloomPath = metadataDWHoutputPath.right.get.prefix + "bloom-rebuilt-" + java.util.UUID.randomUUID().toString
      if (metadataDWHoutputPath.isRight) {
        val outputStream = new ByteArrayOutputStream()
        bloomFilter.writeTo(outputStream)
        val bloomBytes = outputStream.toByteArray
        OCIUtil.putObjectBytes(metadataDWHoutputPath.right.get.bucket, metadataDWHoutputPath.right.get.namespace, bloomPath, bloomBytes, region)
      }
      Iterator(s"oci://${metadataDWHoutputPath.right.get.bucket}@${metadataDWHoutputPath.right.get.namespace}/$bloomPath")
    }).collect()
    val constructedMap = mutable.Map.empty[String,List[String]]
    bloomFilterInfo.foreach(path => constructedMap.put(path, parquetFilePaths))
    return constructedMap
  }

  def constructmetaDataForSparkDatasetAndWrite(df: DataFrame, cols: Seq[String], dataOutputPath: String, metaDataOutputPath: String): mutable.Map[String, List[String]]  = {
    val region = DataFlowSparkSession.getCurrentOciRegion(df.sparkSession)
    val expectedInsertions = 1000000L
    val falsePositiveProbability = 0.01
    val dataDWHoutputPath = OCIUtil.parseOciPath(dataOutputPath)
    val listLoadObjects = OCIUtil.listAllObjects(dataDWHoutputPath.right.get.namespace, dataDWHoutputPath.right.get.bucket, dataDWHoutputPath.right.get.prefix,ossRegion = region)
    val metadataDWHoutputPath = OCIUtil.parseOciPath(metaDataOutputPath)
    val dataFileLocation = mutable.HashMap[String, List[String]]()
    require(metadataDWHoutputPath.isRight, s"Invalid metadata output path: $metaDataOutputPath")

    val filesByPartitionBuilder = mutable.HashMap.empty[Int, mutable.ListBuffer[String]]
    listLoadObjects.foreach { file =>
      val objectName = file.getName
      val fileName = objectName.substring(objectName.lastIndexOf('/') + 1)
      if (fileName.startsWith("part-") && fileName.length >= 10) {
        val partitionDigits = fileName.substring(5, 10)
        if (partitionDigits.forall(_.isDigit)) {
          val partitionId = partitionDigits.toInt
          val objectPath = s"oci://${dataDWHoutputPath.right.get.bucket}@${dataDWHoutputPath.right.get.namespace}/$objectName"
          filesByPartitionBuilder.getOrElseUpdate(partitionId, mutable.ListBuffer.empty[String]) += objectPath
        }
      }
    }
    val filesByPartition = filesByPartitionBuilder.iterator.map { case (id, paths) => id -> paths.toList }.toMap


    val filesByPartitionBroadcast = df.sparkSession.sparkContext.broadcast(filesByPartition)
    val bucket = metadataDWHoutputPath.right.get.bucket
    val namespace = metadataDWHoutputPath.right.get.namespace
    val metadataPrefix = metadataDWHoutputPath.right.get.prefix

    cols.foreach(colName => {
      val keysRDD = df
        .select(df.col(colName).cast("string"))
        .na.drop()
        .rdd
        .map(row => row.getString(0))

      val bloomEntries = keysRDD.mapPartitionsWithIndex { (partitionId, keys) =>
        if (!keys.hasNext) Iterator.empty
        else {
          val bloomFilter = BloomFilter.create[CharSequence](
            Funnels.stringFunnel(StandardCharsets.UTF_8),
            expectedInsertions,
            falsePositiveProbability
          )
          keys.foreach(bloomFilter.put)
          val bloomObjectName = s"${metadataPrefix}bloom-${colName}-$partitionId"
          val outputStream = new ByteArrayOutputStream()
          bloomFilter.writeTo(outputStream)
          OCIUtil.putObjectBytes(bucket, namespace, bloomObjectName, outputStream.toByteArray, region)
          val parquetFiles = filesByPartitionBroadcast.value.getOrElse(partitionId, Seq.empty).toList
          val bloomPath = s"oci://$bucket@$namespace/$bloomObjectName"
          Iterator.single(bloomPath -> parquetFiles)
        }
      }.collect()

      bloomEntries.foreach { case (bloomPath, parquetFiles) =>
        if (parquetFiles.nonEmpty) dataFileLocation.put(bloomPath, parquetFiles)
      }
    })
    filesByPartitionBroadcast.unpersist(blocking = false)
    dataFileLocation
  }

  def loadBloomFromStorage(region:String)(bloomPath: String): BloomFilter[CharSequence] = {
    val bloomBytes = OCIUtil.fetchOCIObjectBytes(OCIUtil.parseOciPath(bloomPath).right.get,region)
    val input = new ByteArrayInputStream(bloomBytes)
    try {
      BloomFilter.readFrom[CharSequence](
        input,
        Funnels.stringFunnel(StandardCharsets.UTF_8)
      )
    } finally {
      input.close()
    }
  }

  def selectCandidateParquetFiles(incoming: DataFrame, primaryKeyColumn: String, bloomToFiles: Map[String, List[String]], loadBloom: String => BloomFilter[CharSequence]): Seq[String] = {
    if (bloomToFiles.isEmpty) return Seq.empty
    val mapping = incoming.sparkSession.sparkContext.broadcast(
      bloomToFiles.toArray
    )

    try {
      incoming.select(incoming.col(primaryKeyColumn)).rdd.mapPartitions { rows =>
          // Load filters once per non-empty Spark partition.
          val keys = rows.filterNot(_.isNullAt(0)).map(_.getString(0)).buffered
          if (!keys.hasNext) {
            Iterator.empty
          } else {
            val entries = mapping.value
            val filters = entries.map { case (bloomPath, _) =>
              loadBloom(bloomPath)
            }
            val matched = mutable.BitSet.empty
            val selectedFiles = mutable.HashSet.empty[String]
            while (keys.hasNext && matched.size < filters.length) {
              val key = keys.next()
              var i = 0
              while (i < filters.length) {
                // Once a filter matches, its files are already selected.
                if (!matched.contains(i) && filters(i).mightContain(key)) {
                  matched += i
                  selectedFiles ++= entries(i)._2
                }
                i += 1
              }
            }
            selectedFiles.iterator
          }
        }
        .distinct()
        .collect().toList
    } finally {
      mapping.destroy()
    }
  }

  def affectedKeysWithUnaffectedValues(data: Map[String, List[String]], items: Seq[String]): Map[String, List[String]] = {
    val itemSet = items.toSet
    data.collect {
      case (key, values) if values.exists(itemSet.contains) =>
        key -> values.filterNot(itemSet.contains)
    }
  }

}
