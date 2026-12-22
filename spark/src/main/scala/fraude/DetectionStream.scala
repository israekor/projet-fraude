package fraude

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Étape TRAITEMENT TEMPS RÉEL : Kafka -> Spark Structured Streaming -> HDFS + Cassandra. */
object DetectionStream {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("DetectionStream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", Config.kafka)
      .option("subscribe", Config.topic)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "20000") // évite de saturer la mémoire au démarrage
      .load()

    val transactions = Detection.decoder(messages)
    val scorees = Detection.scorer(transactions)

    // 1. Toutes les transactions -> HDFS, en Parquet partitionné par jour
    versParquet(Detection.pourHdfs(scorees), s"${Config.racine}/flux", s"${Config.racine}/checkpoints/flux", "30 seconds")

    // 2. Les alertes -> Cassandra, pour une lecture immédiate
    versCassandra(Detection.pourCassandra(scorees), "alertes_par_jour")

    // 3. Les comptes mules (calcul par fenêtre glissante) -> Cassandra
    versCassandra(Detection.comptesMules(transactions), "comptes_mules")

    spark.streams.awaitAnyTermination()
  }

  def versParquet(df: DataFrame, chemin: String, checkpoint: String, intervalle: String): StreamingQuery =
    df.writeStream
      .format("parquet")
      .partitionBy("jour")
      .option("path", chemin)
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime(intervalle))
      .start()

  /** Une réécriture après panne remplace la même ligne (même clé primaire) : pas de doublon. */
  private def versCassandra(df: DataFrame, table: String): StreamingQuery =
    df.writeStream
      .outputMode("update")
      .option("checkpointLocation", s"${Config.racine}/checkpoints/$table")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch { (lot: DataFrame, _: Long) =>
        lot.write
          .format("org.apache.spark.sql.cassandra")
          .options(Map("keyspace" -> "fraude", "table" -> table))
          .mode("append")
          .save()
      }
      .start()
}
