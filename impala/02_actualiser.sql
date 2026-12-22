-- À relancer quand Spark a écrit de nouveaux fichiers
ALTER TABLE fraude.historique RECOVER PARTITIONS;
REFRESH fraude.historique;
ALTER TABLE fraude.flux RECOVER PARTITIONS;
REFRESH fraude.flux;
COMPUTE STATS fraude.historique;
