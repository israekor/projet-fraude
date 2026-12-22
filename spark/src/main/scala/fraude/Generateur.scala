package fraude

import scala.util.Random

/** Générateur de transactions simulées, utilisé quand data/paysim.csv est absent.
  *
  * Les proportions sont choisies pour la démonstration, pas mesurées sur des données réelles.
  * Certaines fraudes ne vident pas le compte, et certains clients honnêtes le vident :
  * la détection ne peut donc pas être parfaite. */
class Generateur(graine: Long) {
  private val alea = new Random(graine)
  private var enAttente: List[Transaction] = Nil

  private def arrondi(x: Double) = math.round(x * 100) / 100.0
  private def compte(prefixe: String) = prefixe + (100000000 + alea.nextInt(900000000))
  private def montantAleatoire(moyenne: Double) =
    arrondi(math.max(1.0, moyenne * math.exp(alea.nextGaussian() - 0.5)))

  def suivante(): Transaction = enAttente match {
    case tete :: reste =>
      enAttente = reste
      tete
    case Nil =>
      val tirage = alea.nextDouble()
      if (tirage < 0.010) fraude()
      else if (tirage < 0.0105) { enAttente = rafale(); suivante() }
      else normale()
  }

  private def normale(): Transaction = {
    val tirage = alea.nextDouble()
    val (typeOp, moyenne) =
      if (tirage < 0.34) ("PAYMENT", 1300.0)
      else if (tirage < 0.69) ("CASH_OUT", 17000.0)
      else if (tirage < 0.91) ("CASH_IN", 16000.0)
      else if (tirage < 0.99) ("TRANSFER", 60000.0)
      else ("DEBIT", 500.0)
    val avant = arrondi(montantAleatoire(moyenne * 3))
    // 0,2 % des clients honnêtes retirent exactement tout leur solde
    val videCompte = typeOp == "CASH_OUT" && alea.nextDouble() < 0.002
    val montant = if (videCompte) avant else montantAleatoire(moyenne)
    val apres =
      if (typeOp == "CASH_IN") arrondi(avant + montant) else arrondi(math.max(0.0, avant - montant))
    val versMarchand = typeOp == "PAYMENT"
    val benefAvant = if (versMarchand) 0.0 else montantAleatoire(80000)
    val benefApres =
      if (versMarchand) 0.0
      else if (typeOp == "CASH_IN") arrondi(math.max(0.0, benefAvant - montant))
      else arrondi(benefAvant + montant)
    Transaction(etape(), typeOp, montant, compte("C"), avant, apres,
      compte(if (versMarchand) "M" else "C"), benefAvant, benefApres, 0)
  }

  /** Fraude : le compte est vidé (90 %) ou seulement ponctionné (10 %, plus difficile à voir). */
  private def fraude(): Transaction = {
    val avant = montantAleatoire(300000)
    val montant = if (alea.nextDouble() < 0.9) avant else arrondi(avant * 0.7)
    val typeOp = if (alea.nextBoolean()) "TRANSFER" else "CASH_OUT"
    val benefVide = typeOp == "TRANSFER"
    val benefAvant = if (benefVide) 0.0 else montantAleatoire(80000)
    Transaction(etape(), typeOp, montant, compte("C"), avant, arrondi(avant - montant),
      compte("C"), benefAvant, if (benefVide) 0.0 else arrondi(benefAvant + montant), 1)
  }

  /** Compte « mule » : 8 virements de clients différents vers le même bénéficiaire. */
  private def rafale(): List[Transaction] = {
    val mule = compte("C")
    val heure = etape()
    var solde = 0.0
    List.fill(8) {
      val avant = montantAleatoire(40000)
      val montant = arrondi(avant * 0.6)
      val soldeAvant = solde
      solde = arrondi(solde + montant)
      Transaction(heure, "TRANSFER", montant, compte("C"), avant, arrondi(avant - montant),
        mule, soldeAvant, solde, 1)
    }
  }

  private def etape() = 1 + alea.nextInt(743)
}
