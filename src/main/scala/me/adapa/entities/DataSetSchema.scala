package me.adapa.entities

case class Columns(colName:String, datatype: String, length: Option[Int], mandatory: Option[Boolean])
case class DataSetSchema(name:String, schema: List[Columns],primaryKeyCols:String)
case class DataSetStateJson(jobid: String, dataFiles: List[String], bloomFilters: Map[String,List[String]],
                            rowCounts: Option[me.adapa.utilities.ExtractRowCounts] = None)
