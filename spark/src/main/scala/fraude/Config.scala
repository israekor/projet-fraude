package fraude

/** Paramètres lus dans les variables d'environnement (définies dans docker-compose.yml). */
object Config {
  private def env(nom: String, defaut: String) = sys.env.get(nom).filter(_.nonEmpty).getOrElse(defaut)

  val kafka: String = env("KAFKA_SERVEURS", "kafka:9092")
  val topic: String = env("KAFKA_TOPIC", "transactions")
  val racine: String = env("RACINE_HDFS", "hdfs://namenode:8020/fraude")
  val fichierCsv: String = env("FICHIER_CSV", "/data/paysim.csv")
  val debit: Int = env("DEBIT_PAR_SECONDE", "50").toInt
  val nombreMax: Long = env("NOMBRE_MAX", "0").toLong // 0 = sans limite
  val lignesSimulees: Int = env("LIGNES_SIMULEES", "1000000").toInt
}
