package me.adapa;

import me.adapa.executables.{Basedata, PipelineApplication, Transform}
import me.adapa.utilities.ValidationUtil.getFilePath
import me.adapa.utilities.{BloomFilterUtils, DataFlowSparkSession}

import scala.collection.immutable
import scala.concurrent.{Await, ExecutionContext, Future}

object PipeLineEntryPoint {

  def main(args: Array[String]) = {
    // Fetch Job Data
    //if (args.length != 4) throw new RuntimeException("No of Arguments Required to run the job are not present")
    // Process the Config And stages
    val jobconfigLocation = args(0)
    val jobStages = args(1).split(",").map(_.trim).toList
    if (jobStages.length == 0) throw new RuntimeException("Nothing to Process")
    println("Reading jobJsonLocation from : " + jobconfigLocation)
    val spark = DataFlowSparkSession.getSparkSession("DataFlowApplication")
    //Initialize Global Utils
//    val jobMasterData: List[String] = jobStages.map(stage => getFilePath(jobconfigLocation,stage))
    println("Processing Following Stages: " + jobStages.foreach(println(_)))
    // process the stages SeQuntially
    val sparkJobs: immutable.Seq[PipelineApplication] = jobStages.map {
      case "Basedata" => Basedata(getFilePath(jobconfigLocation), spark)
      case "Transform" => Transform(getFilePath(jobconfigLocation), spark)
      case _ => throw new RuntimeException("Invalid Stage Name")
    }


    // Implicit ExecutionContext for executing Futures
    implicit val ec: ExecutionContext = ExecutionContext.global
    sparkJobs.foreach(pipelineApplication => {
      pipelineApplication.execute()
    })

    // Using Future.sequence to wait for all Futures to complete



    //        for (datasetName <- jobMasterData.datasetName.split(",")){
    //            println(s"Generating DataSet : " + datasetName)
    //            FakeDataGenerateUtil.generateData(datasetName, InputDataSets(datasetName), jobMasterData.datasetOutputPath, spark, jobMasterData.noOfFiles)
    //
    //        }

  }
}
