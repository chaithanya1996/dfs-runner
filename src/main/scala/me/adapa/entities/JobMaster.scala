package me.adapa.entities

case class BaseDataLoaderConfig (
                                 tenantId: Option[String] = None,
                                 fawInternalJobId: Option[String] = None,
                                 essId: Option[String] = None,
                                 jobType: Option[String] = None,
                                 jobAction: Option[String] = None,
                                 runParallelJobs: Option[String] = None,
                                 maxJobRetryAttempts: Option[String] = None,
                                 modelObjectFile: Option[String] = None,
                                 fawOpsBucket: Option[String] = None,
                                 fawExtractsBucket: Option[String] = None,
                                 targetColumnsTypes: Option[Map[String, String]] = None,
                                 inputDataSets: Option[Seq[InputDataSet]] = None,
                                 fawDWHBucket: Option[String] = None,
                                 fawDWHBaseBucket: Option[String] = None,
                                 useFSS: Option[Boolean] = None,
                                 fawAppsBucket: Option[String] = None,
                                 processName: Option[String] = None,
                                 functionalAreaName: Option[String] = None,
                                 functionalAreaCode: Option[String] = None,
                                 cadwUser: Option[String] = None,
                                 tnsName: Option[String] = None,
                                 walletPath: Option[String] = None,
                                 cadwPasswordOcid: Option[String] = None,
                                 maxRecordsPerFile: Option[String] = None,
                                 ignoreDqChecks: Option[String] = None,
                                 skipDqChecks: Option[String] = None,
                                 datasourceId: Option[String] = None,
                                 dataSourceType: Option[String] = None,
                                 connectionId: Option[String] = None,
                                 globalJmcProperties: Option[Map[String,String]] = None,
                                 objectModelVersion: Option[String] = None,
                                 checkInvalidRecords: Option[Boolean] = None,
                                 asOfDateTime: Option[Long] = None,
                                 pruneInSeconds: Option[Long] = None,
                                 isAsOfDateFeatureEnabled: Option[Boolean] = None,
                                 isJobLoCodeInteractive: Option[Boolean] = None
                               )
case class InputDataSet(
                         name: String,
                         data: String,
                         stats : stats
                       )
case class stats (rowCount: String)


