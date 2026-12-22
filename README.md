# Détection de fraude dans les paiements mobiles

Pipeline : ingestion → stockage → traitement → requêtes SQL.

```
                                         ┌─► HDFS (Parquet, partitionné) ─► Impala (SQL)
Producteur Scala ─► Kafka ─► Spark ──────┤
                    (3 partitions)       └─► Cassandra (alertes, comptes mules)
```

| Outil | Rôle ici | Pourquoi lui |
|---|---|---|
| Kafka | Reçoit les transactions | Sépare l'envoi du traitement et garde les messages si Spark s'arrête |
| Spark (Scala) | Applique les règles, en batch et en streaming | Même code pour les deux modes |
| HDFS | Garde toutes les transactions | Fichiers volumineux, format Parquet en colonnes |
| Impala | Requêtes SQL sur HDFS | Lit les fichiers sur place par tables externes |
| Cassandra | Garde les alertes | Lecture rapide des alertes les plus récentes d'un jour |

## Où trouver chaque notion demandée

| Notion | Fichier |
|---|---|
| RDD, DataFrame, Spark SQL | `AnalyseHistorique.scala` |
| Spark Streaming (Structured Streaming, fenêtres, watermark) | `DetectionStream.scala`, `Detection.scala` |
| Scala : classes, fonctions, transformations | `Transaction.scala`, `Generateur.scala`, `Detection.scala` |
| Kafka : topic, producer, consumer | `docker-compose.yml`, `Producteur.scala`, `DetectionStream.scala` |
| Impala : tables externes, partitions | dossier `impala/` |

## Règles de détection

Une transaction est une alerte si son score atteint 60.

| Règle | Points | Condition (TRANSFER ou CASH_OUT) |
|---|---|---|
| COMPTE_VIDE | 60 | le montant est égal à tout le solde du client |
| MONTANT_ELEVE | 25 | montant d'au moins 200 000 |
| SOLDE_BENEF_INCOHERENT | 25 | solde du bénéficiaire à 0 avant et après |

En plus, un compte « mule » est signalé s'il reçoit au moins 5 virements en 5 minutes.
La colonne `est_fraude` n'est jamais utilisée pour détecter, seulement pour mesurer le résultat.

## Préparation

1. Installer Docker Desktop.
2. Sous Windows, donner 12 Go à Docker : créer `C:\Users\VOTRE_NOM\.wslconfig` avec le contenu
   ci-dessous, puis exécuter `wsl --shutdown` et relancer Docker Desktop.
   ```
   [wsl2]
   memory=12GB
   ```
3. Prévoir environ 20 Go de disque et une bonne connexion pour le premier téléchargement.
4. Facultatif : télécharger PaySim sur Kaggle et le placer dans `data/paysim.csv`.
   Sans ce fichier, des transactions sont simulées.

Les images Impala n'existent que pour processeurs Intel/AMD (pas pour Mac M1 ou plus récent).

## Lancement

Toutes les commandes se tapent dans ce dossier.

```bash
# 1. Compiler le code Scala et vérifier les règles (sans Kafka ni HDFS)
docker compose build verification
docker compose run --rm verification

# 2. Démarrer l'infrastructure, puis attendre 2 à 3 minutes
docker compose up -d
docker compose ps -a        # kafka-init et cassandra-init doivent être « Exited (0) »

# 3. Batch : RDD, DataFrame, Spark SQL, écriture dans HDFS
docker compose run --rm historique

# 4. Temps réel : la détection, puis le producteur (Ctrl+C pour l'arrêter)
docker compose up -d detection
docker compose run --rm producteur

# 5. Voir les alertes dans Cassandra (second terminal)
docker compose exec cassandra cqlsh -e "SELECT * FROM fraude.alertes_par_jour LIMIT 10"
docker compose exec cassandra cqlsh -e "SELECT * FROM fraude.comptes_mules LIMIT 10"

# 6. Interroger avec Impala
docker compose run --rm impala-shell -f /sql/01_tables.sql
docker compose run --rm impala-shell -f /sql/02_actualiser.sql
docker compose run --rm impala-shell -f /sql/03_requetes.sql

# Arrêter (les données HDFS, Cassandra et Impala sont gardées)
docker compose --profile jobs down
# Tout remettre à zéro (EFFACE les données)
docker compose --profile jobs down -v
```

Kafka ne garde pas ses messages après `down`. Avant de relancer la détection, utilisez donc
la remise à zéro. Pour une simple pause, préférez `docker compose stop` puis `start`.

## Interfaces web (à capturer pour le rapport)

- HDFS : http://localhost:9870 (menu Utilities > Browse the file system)
- Spark : http://localhost:4040 (onglet Structured Streaming, pendant la détection)
- Impala : http://localhost:25000 (onglet Queries)

## En cas de problème

`docker compose logs NOM_DU_SERVICE --tail 50`, par exemple `docker compose logs impalad --tail 50`.
