CREATE KEYSPACE IF NOT EXISTS fraude
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Clé de partition = jour ; dans un jour, les alertes sont triées de la plus récente à la plus ancienne
CREATE TABLE IF NOT EXISTS fraude.alertes_par_jour (
  jour text, date_evenement timestamp, transaction_id text, type_op text, montant double,
  client text, beneficiaire text, score int, regles text,
  PRIMARY KEY ((jour), date_evenement, transaction_id)
) WITH CLUSTERING ORDER BY (date_evenement DESC, transaction_id ASC);

CREATE TABLE IF NOT EXISTS fraude.comptes_mules (
  jour text, debut_fenetre timestamp, beneficiaire text, nb_virements bigint, montant_total double,
  PRIMARY KEY ((jour), debut_fenetre, beneficiaire)
) WITH CLUSTERING ORDER BY (debut_fenetre DESC, beneficiaire ASC);
