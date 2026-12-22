name := "fraude"
version := "1.0"
scalaVersion := "2.12.18"

// "provided" : ces bibliothèques sont fournies par spark-submit (voir docker/spark.Dockerfile)
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"            % "3.5.6" % "provided",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.6" % "provided"
)
