package me.adapa.utilities

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{DataFrame, SparkSession}
import com.google.common.hash.{BloomFilter, Funnels}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.util
import scala.collection.mutable

object BloomFilterUtils {

  var _sparkSession: SparkSession = DataFlowSparkSession.getSparkSession("DATAFLOW")

  def constructandWriteBloomfiltersforParquetData(parquetFilePaths: List[String], cols: String, metaDataOutputPath: String): mutable.Map[String, List[String]] = {
    val expectedInsertions = 100000000L
    val falsePositiveProbability = 0.01
    var bloomPath = ""
    val metadataDWHoutputPath = OCIUtil.parseOciPath(metaDataOutputPath)
    val inputDF = _sparkSession.read.parquet(parquetFilePaths: _*)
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

      bloomPath = metadataDWHoutputPath.right.get.prefix + "bloom-" + partIndx
      if (metadataDWHoutputPath.isRight) {
        val outputStream = new ByteArrayOutputStream()
        bloomFilter.writeTo(outputStream)
        val bloomBytes = outputStream.toByteArray
        OCIUtil.putObject(metadataDWHoutputPath.right.get.bucket, metadataDWHoutputPath.right.get.namespace, bloomPath, bloomBytes)
      }
      Iterator(bloomPath)
    })
    val constructedMap = mutable.Map.empty[String,List[String]]
    constructedMap.put(bloomPath,parquetFilePaths)
    return constructedMap
  }

  def constructmetaDataForSparkDatasetAndWrite(df: DataFrame, cols: Seq[String], dataOutputPath: String, metaDataOutputPath: String): mutable.Map[String, List[String]]  = {
    // Bloom filter configuration
    val expectedInsertions = 100000000L
    val falsePositiveProbability = 0.01
    val dataDWHoutputPath = OCIUtil.parseOciPath(dataOutputPath)
    System.out.println(s"Getting List of Objects at: $dataOutputPath")
    val listLoadObjects = OCIUtil.listAllObjects(dataDWHoutputPath.right.get.namespace, dataDWHoutputPath.right.get.bucket, dataDWHoutputPath.right.get.prefix)
    val dataFileLocation = mutable.HashMap[String, List[String]]()
    val metadataDWHoutputPath = OCIUtil.parseOciPath(metaDataOutputPath)

    cols.foreach(colName => {
      val keysRDD = df
        .select(df.col(colName).cast("string"))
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

        // write bloom filter

        val bloomPath = metadataDWHoutputPath.right.get.prefix + "bloom-" + partIndx
        if (metadataDWHoutputPath.isRight) {
          val outputStream = new ByteArrayOutputStream()
          bloomFilter.writeTo(outputStream)
          val bloomBytes = outputStream.toByteArray
          OCIUtil.putObject(metadataDWHoutputPath.right.get.bucket, metadataDWHoutputPath.right.get.namespace, bloomPath, bloomBytes)
        }
        dataFileLocation.put(bloomPath, OCIUtil.getPartFiles(listLoadObjects, partIndx).map(_.getName))

        Iterator(partIndx, bloomFilter, metadataDWHoutputPath.right.get)
      }, preservesPartitioning = true)

//      // Convert HashMap to JSON
//      val mapper = new ObjectMapper()
//      val json = mapper.writeValueAsString(dataFileLocation)
//
//      // Convert JSON to bytes
//      val bytes = json.getBytes(StandardCharsets.UTF_8)
//      val inputStream = new ByteArrayInputStream(bytes)
//      OCIUtil.putObject(metadataDWHoutputPath.right.get.bucket, metadataDWHoutputPath.right.get.namespace, metadataDWHoutputPath.right.get.prefix + "metadata.json" +, inputStream)
    })
    // Extract keys
    dataFileLocation
  }

  def loadBloomFromStorage(bloomPath: String): BloomFilter[CharSequence] = {

    val bloomFilterString = OCIUtil.fetchOCIObject(OCIUtil.parseOciPath(bloomPath).right.get)
    val input = new ByteArrayInputStream(bloomFilterString.getBytes())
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
