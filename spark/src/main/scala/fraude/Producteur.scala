package fraude

import java.time.Instant
import java.util.{Properties, UUID}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import scala.io.Source

/** Étape INGESTION : envoie des transactions dans Kafka, à débit constant. */
object Producteur {

  def main(args: Array[String]): Unit = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.kafka)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all") // attend l'accusé de réception du broker
    val producteur = new KafkaProducer[String, String](props)
    sys.addShutdownHook(producteur.close())

    val transactions = source()
    val limitees =
      if (Config.nombreMax > 0) transactions.zipWithIndex.takeWhile(_._2 < Config.nombreMax).map(_._1)
      else transactions

    var envoyees = 0L
    limitees.grouped(Config.debit).foreach { lot =>
      val debut = System.currentTimeMillis()
      lot.foreach { t =>
        val json = t.versJson(UUID.randomUUID().toString, Instant.now().toString)
        // Clé = bénéficiaire : ses messages vont tous dans la même partition, donc restent ordonnés
        producteur.send(new ProducerRecord(Config.topic, t.beneficiaire, json))
      }
      producteur.flush()
      envoyees += lot.size
      println(s"$envoyees transactions envoyées")
      Thread.sleep(math.max(0L, 1000L - (System.currentTimeMillis() - debut)))
    }
  }

  private def source(): Iterator[Transaction] =
    if (new java.io.File(Config.fichierCsv).exists()) {
      println(s"Source : ${Config.fichierCsv}")
      Source.fromFile(Config.fichierCsv, "UTF-8").getLines().flatMap(l => Transaction.depuisCsv(l))
    } else {
      println("Source : transactions simulées (data/paysim.csv absent)")
      val generateur = new Generateur(System.nanoTime())
      Iterator.continually(generateur.suivante())
    }
}
