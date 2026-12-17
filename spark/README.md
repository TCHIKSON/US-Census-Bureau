# Cluster Spark et traitements (Personne 3)

Traitement distribué des données Census : lecture des données **depuis HDFS**,
nettoyage / normalisation / jointures / **agrégations pondérées**, et construction de la
**couche Silver** du Data Lake.

## Cluster

| Service | Rôle |
|---|---|
| `spark-master` | Spark Master (standalone). Interface : <http://localhost:8089> |
| `spark-worker-1`, `spark-worker-2` | deux Workers (2 cœurs / 2 Go chacun) |

Branchés sur le réseau `census-net`, ils lisent HDFS sur `hdfs://namenode:9000`
(configuré dans [`config/spark-defaults.conf`](config/spark-defaults.conf)).

## Pipeline

```
/data/raw/pums/*.zip  ──(extract_pums.py : streaming ZIP → CSV)──►  HDFS /datalake/bronze/pums/{person,housing}
        │  lecture CSV (silver_pums.py)
        ▼
/datalake/silver/pums_person , pums_housing     ← typées, normalisées (vide/-666666666 → null)
        │  jointure sur SERIALNO (join_pums.py)
        ▼
/datalake/silver/pums_joined
        │  agrégations pondérées (aggregate_inequality.py)
        ▼
/datalake/gold/inegalites_par_etat (parquet + csv pour le dashboard)
```

* **Source HDFS, pas Kafka** : le PUMS est de la donnée **historique statique** ; router du
  batch par Kafka ne se justifie pas. Les ZIP ne sont pas lisibles en CSV par Spark, donc
  `extract_pums.py` extrait les CSV **en flux** (mémoire constante, OK même sur le national
  2,2 Go) vers HDFS Bronze, et les jobs lisent le CSV. Kafka reste réservé au temps réel.
* **Normalisation** : typage ; `""` et `-666666666` (estimation Census indisponible) → `null`.
* **Jointure** : `person ⋈ housing` sur `SERIALNO`.
* **Pondération** : le PUMS est un échantillon ; chaque ligne porte un poids `PWGTP`
  (personnes) / `WGTP` (logements) = nombre de personnes réelles représentées. Les moyennes
  et taux sont **pondérés** (`Σ(valeur×poids)/Σ(poids)`), sinon les résultats sont biaisés.
* **Agrégations** par État : population (effectif pondéré), revenu moyen, taux de pauvreté,
  écart de salaire femmes/hommes, taux de couverture santé, taux de diplômés du supérieur.

## Lancer

```bash
# HDFS + cluster Spark + téléchargement des données (profil small par défaut)
DATA_PROFILE=small docker compose up -d \
  data-init namenode datanode-1 datanode-2 hdfs-init spark-master spark-worker-1 spark-worker-2

# Pipeline batch : extract → Silver → jointure → agrégats Gold
docker compose --profile spark-batch run --rm spark-pipeline

# Lire un résultat
docker compose exec -T namenode hdfs dfs -ls -R /datalake/silver /datalake/gold
```

Jobs ([`jobs/`](jobs)) : `extract_pums.py`, `silver_pums.py <person|housing>`,
`join_pums.py`, `aggregate_inequality.py`.

## Tests

```bash
bash spark/tests/run-tests.sh
```

1. **Unitaire** (`test_silver.py`, local, sans infra) : normalisation `""` / `-666666666`
   → `null` et **moyenne pondérée**.
2. **Intégration** (`test_cluster.sh`) : les deux Workers sont enregistrés, un job est soumis
   au Master et exécuté, le résultat est écrit dans HDFS.
3. **Volume > RAM** (`test_volume_over_ram.py`) : tout le PUMS est lu depuis HDFS et agrégé
   avec des executors à mémoire réduite (`spark.executor.memory=512m`) — jamais chargé en
   entier en mémoire. Avec le profil `full` (PUMS national > 3 Go), cela démontre le traitement
   d'un volume supérieur à la RAM.

## Choix technique

**PySpark** plutôt que Java/Scala : le sujet laisse le choix de la stack (en le justifiant).
PySpark donne des jobs courts et lisibles, l'API DataFrame est identique à celle de Scala, et
l'écosystème Python facilite l'intégration avec la partie Analytics / ML. Spark est exécuté
sur le **cluster** (`spark://spark-master:7077`), jamais en local.
