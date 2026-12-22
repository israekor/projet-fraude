-- Tables EXTERNES : Impala lit les fichiers Parquet écrits par Spark, sans les copier.
-- Supprimer une table externe ne supprime pas les données dans HDFS.
CREATE DATABASE IF NOT EXISTS fraude;

CREATE EXTERNAL TABLE IF NOT EXISTS fraude.historique (
  etape INT, montant DOUBLE, client STRING, solde_client_avant DOUBLE, solde_client_apres DOUBLE,
  beneficiaire STRING, solde_benef_avant DOUBLE, solde_benef_apres DOUBLE,
  est_fraude INT, score INT, regles STRING, est_alerte BOOLEAN
) PARTITIONED BY (type_op STRING)
STORED AS PARQUET LOCATION 'hdfs://namenode:8020/fraude/historique';

CREATE EXTERNAL TABLE IF NOT EXISTS fraude.flux (
  transaction_id STRING, date_evenement TIMESTAMP, etape INT, type_op STRING, montant DOUBLE,
  client STRING, solde_client_avant DOUBLE, solde_client_apres DOUBLE,
  beneficiaire STRING, solde_benef_avant DOUBLE, solde_benef_apres DOUBLE,
  est_fraude INT, score INT, regles STRING, est_alerte BOOLEAN
) PARTITIONED BY (jour STRING)
STORED AS PARQUET LOCATION 'hdfs://namenode:8020/fraude/flux';
