-- 1. Taux de fraude par type d'opération
SELECT type_op, COUNT(*) AS nb, SUM(est_fraude) AS fraudes,
       ROUND(100 * SUM(est_fraude) / COUNT(*), 3) AS taux_pct,
       ROUND(SUM(IF(est_fraude = 1, montant, 0)), 2) AS montant_fraude
FROM fraude.historique GROUP BY type_op ORDER BY taux_pct DESC;

-- 2. Partitions : le plan doit afficher « partitions=1/5 », une seule partition est lue
EXPLAIN SELECT COUNT(*) FROM fraude.historique WHERE type_op = 'TRANSFER' AND montant > 200000;

-- 3. Fonction de fenêtrage : les 3 plus grosses fraudes de chaque type
SELECT * FROM (
  SELECT type_op, client, montant,
         RANK() OVER (PARTITION BY type_op ORDER BY montant DESC) AS rang
  FROM fraude.historique WHERE est_fraude = 1) t
WHERE rang <= 3 ORDER BY type_op, rang;

-- 4. Temps réel : transactions et alertes par minute
SELECT jour, DATE_TRUNC('minute', date_evenement) AS minute_utc, COUNT(*) AS transactions,
       SUM(IF(est_alerte, 1, 0)) AS alertes
FROM fraude.flux GROUP BY 1, 2 ORDER BY 2 DESC LIMIT 10;
