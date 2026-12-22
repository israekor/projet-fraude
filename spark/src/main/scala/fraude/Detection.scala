package fraude

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Une règle métier : un nom, un poids, et une condition sur les colonnes. */
case class Regle(nom: String, poids: Int, condition: Column)

/** Logique de détection. Les mêmes fonctions servent au batch et au streaming. */
object Detection {

  val SeuilAlerte = 60
  val SeuilMule = 5 // virements reçus par un même compte dans une fenêtre de 5 minutes

  private val typesARisque = col("type_op").isin("TRANSFER", "CASH_OUT")

  val regles: Seq[Regle] = Seq(
    Regle("COMPTE_VIDE", 60,
      typesARisque && col("solde_client_avant") > 0 &&
        abs(col("montant") - col("solde_client_avant")) < 0.01),
    Regle("MONTANT_ELEVE", 25, typesARisque && col("montant") >= 200000),
    Regle("SOLDE_BENEF_INCOHERENT", 25,
      typesARisque && col("montant") > 0 &&
        col("solde_benef_avant") === 0 && col("solde_benef_apres") === 0)
  )

  val schemaJson: StructType = new StructType()
    .add("transaction_id", StringType)
    .add("date_evenement", StringType)
    .add("etape", IntegerType)
    .add("type_op", StringType)
    .add("montant", DoubleType)
    .add("client", StringType)
    .add("solde_client_avant", DoubleType)
    .add("solde_client_apres", DoubleType)
    .add("beneficiaire", StringType)
    .add("solde_benef_avant", DoubleType)
    .add("solde_benef_apres", DoubleType)
    .add("est_fraude", IntegerType)

  /** Messages Kafka (colonne « value ») -> colonnes typées. Les messages illisibles sont écartés. */
  def decoder(messages: DataFrame): DataFrame =
    messages
      .select(from_json(col("value").cast("string"), schemaJson).as("t"))
      .select("t.*")
      .withColumn("date_evenement", to_timestamp(col("date_evenement")))
      .where(col("transaction_id").isNotNull && col("date_evenement").isNotNull && col("montant").isNotNull)

  /** Ajoute : score (0-110), regles déclenchées, est_alerte. */
  def scorer(transactions: DataFrame): DataFrame = {
    val score = regles.map(r => when(r.condition, r.poids).otherwise(0)).reduce(_ + _)
    val noms = concat_ws(",", regles.map(r => when(r.condition, r.nom)): _*)
    transactions
      .withColumn("score", score)
      .withColumn("regles", noms)
      .withColumn("est_alerte", col("score") >= SeuilAlerte)
  }

  /** Comptes recevant beaucoup de virements : fenêtre de 5 min glissant chaque minute. */
  def comptesMules(transactions: DataFrame): DataFrame =
    transactions
      .where(col("type_op") === "TRANSFER")
      .withWatermark("date_evenement", "2 minutes")
      .groupBy(window(col("date_evenement"), "5 minutes", "1 minute"), col("beneficiaire"))
      .agg(count(lit(1)).as("nb_virements"), round(sum("montant"), 2).as("montant_total"))
      .where(col("nb_virements") >= SeuilMule)
      .select(
        date_format(col("window.start"), "yyyy-MM-dd").as("jour"),
        col("window.start").as("debut_fenetre"),
        col("beneficiaire"), col("nb_virements"), col("montant_total"))

  /** Colonnes de la table Impala « flux » : l'ordre doit rester le même que dans impala/01_tables.sql. */
  def pourHdfs(scorees: DataFrame): DataFrame =
    scorees
      .withColumn("jour", date_format(col("date_evenement"), "yyyy-MM-dd"))
      .select("transaction_id", "date_evenement", "etape", "type_op", "montant", "client",
        "solde_client_avant", "solde_client_apres", "beneficiaire", "solde_benef_avant",
        "solde_benef_apres", "est_fraude", "score", "regles", "est_alerte", "jour")

  def pourCassandra(scorees: DataFrame): DataFrame =
    scorees
      .where(col("est_alerte"))
      .select(date_format(col("date_evenement"), "yyyy-MM-dd").as("jour"),
        col("date_evenement"), col("transaction_id"), col("type_op"), col("montant"),
        col("client"), col("beneficiaire"), col("score"), col("regles"))
}
