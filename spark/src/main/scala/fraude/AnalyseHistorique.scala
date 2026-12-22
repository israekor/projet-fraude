package fraude

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** Étape TRAITEMENT BATCH : montre RDD, DataFrame et Spark SQL sur l'historique,
  * puis l'écrit dans HDFS en Parquet partitionné pour Impala. */
object AnalyseHistorique {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("AnalyseHistorique").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    // ---------- 1. RDD ----------
    val rdd = charger(spark).persist(StorageLevel.MEMORY_AND_DISK)
    println("\n=== RDD : volume par type d'opération ===")
    rdd
      .map(t => (t.type_op, (1L, t.montant, t.est_fraude.toLong)))
      .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3))
      .sortBy(-_._2._1)
      .collect()
      .foreach { case (typeOp, (nb, total, fraudes)) =>
        println(f"$typeOp%-10s $nb%,12d opérations  total $total%,22.2f  fraudes $fraudes%,8d")
      }

    // ---------- 2. DataFrame ----------
    val scorees = Detection.scorer(rdd.toDF())
    println("\n=== DataFrame : heures de la journée où la part de fraude est la plus forte ===")
    scorees
      .groupBy((col("etape") % 24).as("heure"))
      .agg(count(lit(1)).as("nb"), sum("est_fraude").as("fraudes"))
      .withColumn("taux_pct", round(col("fraudes") * 100 / col("nb"), 3))
      .orderBy(desc("taux_pct"))
      .show(5)

    // ---------- 3. Spark SQL ----------
    scorees.createOrReplaceTempView("transactions")
    println("=== Spark SQL : qualité des règles (précision et rappel) ===")
    spark.sql("""
      WITH m AS (
        SELECT SUM(IF(est_alerte AND est_fraude = 1, 1, 0))     AS vrais_positifs,
               SUM(IF(est_alerte AND est_fraude = 0, 1, 0))     AS faux_positifs,
               SUM(IF(NOT est_alerte AND est_fraude = 1, 1, 0)) AS fraudes_manquees
        FROM transactions)
      SELECT *,
             ROUND(vrais_positifs / (vrais_positifs + faux_positifs), 4)    AS precision,
             ROUND(vrais_positifs / (vrais_positifs + fraudes_manquees), 4) AS rappel
      FROM m""").show(false)

    // ---------- 4. Stockage HDFS ----------
    // L'ordre des colonnes doit rester le même que dans impala/01_tables.sql
    val chemin = s"${Config.racine}/historique"
    scorees
      .select("etape", "montant", "client", "solde_client_avant", "solde_client_apres", "beneficiaire",
        "solde_benef_avant", "solde_benef_apres", "est_fraude", "score", "regles", "est_alerte", "type_op")
      .write.mode("overwrite").partitionBy("type_op").parquet(chemin)
    println(s"Historique écrit dans $chemin")
    spark.stop()
  }

  private def charger(spark: SparkSession): RDD[Transaction] = {
    val sc = spark.sparkContext
    if (new java.io.File(Config.fichierCsv).exists()) {
      println(s"Source : ${Config.fichierCsv}")
      sc.textFile("file://" + Config.fichierCsv).flatMap(l => Transaction.depuisCsv(l))
    } else {
      val partitions = 8
      val parPartition = Config.lignesSimulees / partitions
      println(s"Source : ${parPartition * partitions} transactions simulées (data/paysim.csv absent)")
      sc.parallelize(1 to partitions, partitions).flatMap { graine =>
        val g = new Generateur(graine)
        Iterator.fill(parPartition)(g.suivante())
      }
    }
  }
}
