# Cluster Spark et traitements (Personne 3)

Traitement distribué des données Census : **consommation Kafka en streaming**, lecture
des données depuis **HDFS**, nettoyage / normalisation / jointures / agrégations, et
construction de la **couche Silver** du Data Lake.

## Cluster

| Service | Rôle |
|---|---|
| `spark-master` | Spark Master (standalone). Interface : <http://localhost:8089> |
| `spark-worker-1`, `spark-worker-2` | deux Workers (2 cœurs / 2 Go chacun) |

Branchés sur le réseau `census-net`, ils lisent Kafka sur `kafka:9092` et HDFS sur
`hdfs://namenode:9000` (configuré dans [`config/spark-defaults.conf`](config/spark-defaults.conf)).
Le connecteur Spark ↔ Kafka est intégré à l'image (téléchargé à la construction).

## Pipeline

```
Kafka (census.pums.person / housing)
        │  Structured Streaming (ou batch)
        ▼
/datalake/silver/pums_person , pums_housing     ← nettoyées, typées, normalisées, dédoublonnées
        │  jointure sur SERIALNO
        ▼
/datalake/silver/pums_joined
        │  agrégations distribuées
        ▼
/datalake/gold/inegalites_par_etat (parquet + csv pour le dashboard)
```

* **Enveloppe → données** : `from_json(value, ENVELOPE)` puis lecture du champ `data`
  (une map texte→texte, valeurs brutes du Census).
* **Normalisation** : typage des colonnes ; `""` et `-666666666` (estimation Census
  indisponible) deviennent `null`.
* **Dédoublonnage** : sur `record_id` (garantie d'ingestion *at-least-once*).
* **Jointure** : `person ⋈ housing` sur `SERIALNO` — même clé Kafka et même nombre de
  partitions côté ingestion, donc une personne et son logement sont dans la même partition.
* **Agrégations** par État : revenu moyen / médian, taux de pauvreté, écart de salaire
  femmes/hommes, taux de couverture santé, taux de diplômés du supérieur.

## Lancer

```bash
# Tout le stack (ingestion + HDFS + cluster Spark Master/Workers)
docker compose up -d --build

# A) Streaming temps réel : Kafka -> Silver (reste allumé)
docker compose --profile spark up -d spark-silver-person spark-silver-housing

# B) Ou pipeline batch en une passe : Silver -> jointure -> agrégats Gold
docker compose --profile spark-batch run --rm spark-pipeline

# Lire un résultat
docker compose exec -T namenode hdfs dfs -ls -R /datalake/silver /datalake/gold
```

Jobs ([`jobs/`](jobs)) : `silver_stream.py <person|housing> [stream|batch]`,
`join_pums.py`, `aggregate_inequality.py`.

## Tests

```bash
bash spark/tests/run-tests.sh
```

1. **Unitaire** (`test_silver.py`, local, sans infra) : parsing de l'enveloppe et
   normalisation `""` / `-666666666` → `null`.
2. **Intégration** (`test_cluster.sh`) : les deux Workers sont enregistrés, un job est
   soumis au Master et exécuté, le résultat est écrit dans HDFS.
3. **Volume > RAM** (`test_volume_over_ram.py`) : tout le topic PUMS est lu et agrégé avec
   des executors à mémoire réduite (`spark.executor.memory=512m`) — le dataset n'est jamais
   chargé entièrement en mémoire. Avec le profil `full` (PUMS national > 3 Go), cela démontre
   le traitement d'un volume supérieur à la RAM.

## Choix technique

**PySpark** plutôt que Java/Scala : le sujet laisse le choix de la stack (en le justifiant).
PySpark donne des jobs courts et lisibles, l'API DataFrame/Structured Streaming est identique
à celle de Scala, et l'écosystème Python facilite l'intégration avec la partie Analytics /
Machine Learning (Personne 4). Spark reste exécuté sur le **cluster** (`spark://spark-master:7077`),
jamais en local.
