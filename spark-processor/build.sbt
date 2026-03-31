name         := "datapulse-processor"
version      := "1.0.0"
scalaVersion := "2.13.12"

val sparkVersion = "3.5.1"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql"  % sparkVersion
)

// META-INF/services va concatenato (non scartato): Spark usa ServiceLoader
// per registrare i driver CSV/JSON/Parquet. Se eliminati → DATA_SOURCE_NOT_FOUND.
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case "application.conf"                   => MergeStrategy.concat
  case "reference.conf"                     => MergeStrategy.concat
  case _                                    => MergeStrategy.first
}

assembly / assemblyJarName := "datapulse-processor.jar"
