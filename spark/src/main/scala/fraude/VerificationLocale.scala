package fraude

import java.nio.file.Files
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.execution.streaming.MemoryStream

/** Vérifie les règles et le streaming sans Kafka, HDFS ni Cassandra (données en mémoire). */
object VerificationLocale {

  private var echecs = 0
  private def verifier(nom: String, attendu: Any, obtenu: Any): Unit = {
    val ok = attendu == obtenu
    if (!ok) echecs += 1
    println(s"${if (ok) "OK    " else "ECHEC "} $nom : attendu=$attendu obtenu=$obtenu")
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("VerificationLocale").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._
    implicit val ctx: org.apache.spark.sql.SQLContext = spark.sqlContext

    val vide = Transaction(1, "TRANSFER", 500000, "C1", 500000, 0, "C2", 0, 0, 1)
    val normale = Transaction(1, "TRANSFER", 1000, "C3", 5000, 4000, "C4", 10, 1010, 0)
    val elevee = Transaction(1, "CASH_OUT", 300000, "C5", 900000, 600000, "C6", 5, 300005, 0)
    val paiement = Transaction(1, "PAYMENT", 80, "C7", 80, 0, "M1", 0, 0, 0)
    val versMule = (1 to 6).map(i => Transaction(1, "TRANSFER", 100, s"D$i", 900, 800, "MULE", 0, 100, 1))

    verifier("lecture CSV", Some(vide),
      Transaction.depuisCsv("1,TRANSFER,500000.0,C1,500000.0,0.0,C2,0.0,0.0,1,0"))
    verifier("en-tête CSV ignoré", None,
      Transaction.depuisCsv("step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud"))

    val flux = MemoryStream[String]
    val transactions = Detection.decoder(flux.toDF())
    val scorees = Detection.scorer(transactions)
    val dossier = Files.createTempDirectory("fraude").toString

    val qParquet = DetectionStream.versParquet(Detection.pourHdfs(scorees), s"$dossier/flux", s"$dossier/cp", "1 second")
    val qAlertes = Detection.pourCassandra(scorees).writeStream.format("memory").queryName("alertes").start()
    val qMules = Detection.comptesMules(transactions).writeStream.format("memory")
      .queryName("mules").outputMode("complete").start()

    val messages = (Seq(vide, normale, elevee, paiement) ++ versMule).zipWithIndex
      .map { case (t, i) => t.versJson(s"id$i", "2026-01-15T10:00:30Z") }
    flux.addData(messages :+ "message illisible")
    Seq(qParquet, qAlertes, qMules).foreach(_.processAllAvailable())

    verifier("alertes", Seq(Row("id0", 110, "COMPTE_VIDE,MONTANT_ELEVE,SOLDE_BENEF_INCOHERENT")),
      spark.sql("SELECT transaction_id, score, regles FROM alertes").collect().toSeq)
    verifier("compte mule", Seq(Row("MULE", 6L)),
      spark.sql("SELECT DISTINCT beneficiaire, nb_virements FROM mules").collect().toSeq)

    val ecrites = spark.read.parquet(s"$dossier/flux")
    verifier("lignes Parquet (message illisible écarté)", 10L, ecrites.count())
    verifier("partition", Seq("2026-01-15"),
      ecrites.selectExpr("CAST(jour AS STRING)").distinct().as[String].collect().toSeq)

    spark.streams.active.foreach(_.stop())
    spark.stop()
    println(if (echecs == 0) "Toutes les vérifications passent." else s"$echecs échec(s).")
    if (echecs > 0) sys.exit(1)
  }
}
