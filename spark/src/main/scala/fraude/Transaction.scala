package fraude

import java.util.Locale
import scala.util.Try

/** Une transaction de paiement mobile (mêmes informations que le jeu PaySim). */
case class Transaction(
    etape: Int, // heure de simulation (1 étape = 1 heure)
    type_op: String, // PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT
    montant: Double,
    client: String,
    solde_client_avant: Double,
    solde_client_apres: Double,
    beneficiaire: String,
    solde_benef_avant: Double,
    solde_benef_apres: Double,
    est_fraude: Int // étiquette réelle : sert UNIQUEMENT à évaluer la détection
) {

  /** Message JSON envoyé dans Kafka. */
  def versJson(id: String, dateIso: String): String = {
    def n(x: Double) = String.format(Locale.US, "%.2f", Double.box(x))
    s"""{"transaction_id":"$id","date_evenement":"$dateIso","etape":$etape,"type_op":"$type_op",""" +
      s""""montant":${n(montant)},"client":"$client","solde_client_avant":${n(solde_client_avant)},""" +
      s""""solde_client_apres":${n(solde_client_apres)},"beneficiaire":"$beneficiaire",""" +
      s""""solde_benef_avant":${n(solde_benef_avant)},"solde_benef_apres":${n(solde_benef_apres)},""" +
      s""""est_fraude":$est_fraude}"""
  }
}

object Transaction {

  /** Lit une ligne du CSV PaySim. Retourne None pour l'en-tête ou une ligne invalide.
    * Colonnes : step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,
    *            oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud */
  def depuisCsv(ligne: String): Option[Transaction] = {
    val c = ligne.split(',')
    if (c.length < 10) None
    else
      Try(
        Transaction(c(0).toInt, c(1), c(2).toDouble, c(3), c(4).toDouble, c(5).toDouble,
          c(6), c(7).toDouble, c(8).toDouble, c(9).toInt)
      ).toOption
  }
}
