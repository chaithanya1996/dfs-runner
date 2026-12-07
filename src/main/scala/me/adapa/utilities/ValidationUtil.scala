package me.adapa.utilities

import me.adapa.utilities.OCIUtil.fetchOCIObject
import org.apache.spark.sql.SparkSession
import org.json4s._
import org.json4s.jackson.JsonMethods


object ValidationUtil {

  implicit val formats: DefaultFormats.type = DefaultFormats

//  def readJsonJobDetails(jsonFilePath: String,sparkSession: SparkSession): JobMaster = {
//    val jsonFileData = readFileContentSpark(jsonFilePath,sparkSession)
//    //println(s"Parsed Content from $jsonFilePath :  $jsonFileData")
//    val parsedJson = JsonMethods.parse(jsonFileData)
//    parsedJson.extract[JobMaster]
//  }

  def getFilePath(head:String, tail:String*):String ={
    if (tail.isEmpty) {
      return head.trim
    }else {
      val headFolder = if(head.trim.endsWith("/"))  head else head.trim + "/"
      return headFolder + "/" + tail.reduce( (x,y) => x.trim +  "/" + y.trim )
    }
  }


  def readJsonAsObject(jsonFilePath: String, sparkSession: SparkSession): JValue = {
    val jsonFileData: String = readFileContentSpark(jsonFilePath, sparkSession)
    //println(s"Parsed Content from $jsonFilePath :  $jsonFileData")
    JsonMethods.parse(jsonFileData)
  }

  // This is only to read Small files as this will read all the json into the memory
  def readFileContentWithOciSDK(filePath: String, region: String): String = {
    println("Reading File from FilePath: " + filePath)
    if (!filePath.contains("://")){
      return scala.io.Source.fromFile(filePath).mkString
    }
    val ociPattern = """oci:\/\/([a-zA-Z0-9_-]+)@([a-zA-Z0-9_-]+)\/([a-z.A-Z0-9_-]+)\/{0,1}""".r
    filePath.trim match {
      case ociPattern(ociBucket,ociNamespace,objectPrefix) => fetchOCIObject(ociBucket,ociNamespace,objectPrefix,region)
      case _ => ""
    }
  }


  def readFileContentSpark(filePath: String, spark : SparkSession): String = {
    println("Reading File from FilePath: " + filePath)
    val sparktextRDDD = spark.sparkContext.wholeTextFiles(filePath).first()._2
    return sparktextRDDD
  }


}

