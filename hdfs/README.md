# Contribution HDFS — raccordée à l'ingestion de Kevin

Ce module est développé dans le **même dépôt** que `kafka/`, sur la branche
`feat/hdfs`. Les producteurs et le script `init.sh` de Kevin sont conservés.

## Architecture actuellement exécutable

```text
init.sh / producteurs API -> census_data:/data/raw
                                    |
                             hdfs-raw-sync (Java)
                                    |
                             HDFS Bronze/files

producteurs Python -> Kafka 4.3.2 -> hdfs-kafka-sink (Java)
                                    |
                             HDFS Bronze/kafka
```

Les services HDFS utilisent **`census-net`**, le réseau existant de l'équipe.
Le stockage comporte un NameNode et deux DataNodes, avec trois volumes
persistants et une réplication explicite de **2**. Une cible de 3 demanderait
un troisième DataNode pour disposer de trois copies effectives.
Cette configuration est distribuée entre conteneurs sur un même PC, sans HA
du NameNode ni protection contre une panne du disque physique de ce PC.

## Lancement du projet commun

```powershell
docker compose up -d --build
docker compose ps
docker compose logs -f hdfs-raw-sync hdfs-kafka-sink
```

Le téléchargement utilise le profil `small` par défaut, comme chez Kevin.
Les producteurs, l'archivage des originaux et la consommation HDFS démarrent
selon leurs dépendances. Les API Census restent activées par `--profile api`
avec la clé demandée dans le README principal.

Interface NameNode : **http://localhost:19870**.
URI interne pour les autres services : **`hdfs://namenode:9000`**.
Le port hôte est modifiable avec `HDFS_HTTP_PORT` dans `.env`.
Les clients WebHDFS doivent être sur le réseau Docker pour suivre les
redirections vers les DataNodes. La CLI Docker fonctionne aussi sous Windows.

Pour ne démarrer que le stockage et Kafka, sans télécharger ni rejouer le dataset :

```powershell
docker compose up -d --build namenode datanode-1 datanode-2 kafka kafka-init
docker compose run --rm hdfs-init
```

## Arborescence dans HDFS

```text
/datalake/
  bronze/
    files/source=census/dataset=pums/ingestion_date=.../format=zip/sha256=.../pums/2023/5-Year/original.zip
    files/source=census/dataset=api/ingestion_date=.../format=json/sha256=.../api/acs5/2023/original.json
    kafka/topic=census.pums.person/ingestion_date=.../partition=N/offset-DEBUT-FIN.jsonl
    _manifests/source=census/...
    _source_manifests/sha256=.../_manifest.tsv
    _staging/
  silver/
  gold/
  checkpoints/
  _tests/
```

### Originaux du volume commun

`hdfs-raw-sync` monte **`census_data:/data:ro`**, le volume utilisé par Kevin.
Il démarre après le succès de `data-init`, puis surveille `/data/raw` toutes
les 60 secondes pour archiver également les réponses API ajoutées ensuite.

Les fichiers sont copiés byte pour byte, sans extraction des ZIP, conversion
d'encodage ou typage. Un SHA-256 est calculé pendant la copie puis comparé
à celui des octets relus depuis HDFS avant publication par renommage.
Les fichiers `.part` et `.tmp`, les liens symboliques et `_SUCCESS` sont ignorés.
Le manifeste de téléchargement est conservé séparément et n'augmente pas
artificiellement le volume de données originales déclaré.

Le chemin relatif d'origine est préservé. Le hash dans le chemin conserve
plusieurs versions lorsqu'une réponse API au même nom est remplacée.
L'état de synchronisation persiste dans `hdfs_sync_state`. Un fichier inchangé
déjà archivé n'est pas recopié ; si sa cible HDFS a disparu, il est recopié.
Une source modifiée pendant la copie est refusée et sera retentée au passage
suivant. Aucun original publié n'est supprimé automatiquement.

Pour un dépôt ponctuel, le script manuel reste disponible :

```powershell
docker compose exec -T namenode upload-bronze.sh /data/raw/docs/PUMS_Data_Dictionary_2019-2023.csv pums-docs csv census
```

Ce dépôt manuel conserve le nom et refuse d'écraser un original différent
au même chemin. L'archivage automatique ci-dessus utilise en plus des versions
par hash pour les mises à jour régulières.

### Messages Kafka

Le sink consomme les huit topics de `kafka/config/topics.yaml` : PUMS
personnes/logements, popest, CBP, ACS, EITS, événements et DLQ.
La liste peut être restreinte par `HDFS_KAFKA_TOPICS` ; le groupe est configurable
avec `HDFS_KAFKA_GROUP_ID`. Le broker est **`kafka:9092`**.

Une ligne Bronze contient `topic`, `partition`, `offset`, `kafka_timestamp_ms`,
`key_base64`, `value_base64` et les headers sous forme de tableau.
Le Base64 préserve les octets UTF-8 ou binaires, les valeurs vides et les
tombstones. Les segments sont fermés et renommés avant validation des offsets.
La garantie est **au moins une fois**, avec possibilité de doublons après panne.
Les petits polls peuvent produire de petits fichiers, à compacter si nécessaire.

## Contrat pour Spark / Erwann

```scala
val spark = SparkSession.builder()
  .appName("census-silver")
  .master("spark://spark-master:7077")
  .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
  .config("spark.hadoop.dfs.replication", "2")
  .getOrCreate()
```

Identité du laboratoire pour les clients : `HADOOP_USER_NAME=hadoop`.
Les XML dans `hdfs/config/` peuvent être intégrés à leurs images.
La sécurité simple de ce laboratoire ne remplace pas Kerberos en production.

Deux routes de lecture sont possibles :

- Kafka directement : `value` est déjà l'enveloppe JSON documentée par Kevin.
- Bronze Kafka dans HDFS : appliquer `unbase64(value_base64)`, décoder en UTF-8
  pour les messages Census, puis parser cette **même enveloppe** ; les champs
  `schema_version`, `source`, `dataset`, `record_id`, `origin` et `data` sont intacts.

Dédupliquer d'abord les relectures du sink par `(topic, partition, offset)` ;
les doublons de producteurs sont identifiables par le `record_id` de Kevin.
Les archives originales dans `bronze/files` restent disponibles pour le batch.

Lorsqu'une nouvelle liste de variables ACS republie une année, une enveloppe
peut conserver le même `record_id` avec des champs supplémentaires. Pour
Silver, conserver la version la plus récente par clé pour l'état courant ;
au sein d'une partition, l'offset Kafka permet d'ordonner ces versions.
Bronze conserve leurs octets et les versions des réponses brutes.

Silver, Gold et les checkpoints sont préparés, mais leurs traitements restent
à développer et tester par les membres responsables.

## Tests

Avant les tests HDFS qui redémarrent le cluster, arrêter les consommateurs :

```powershell
docker compose stop hdfs-raw-sync hdfs-kafka-sink
powershell -ExecutionPolicy Bypass -File hdfs/tests/run-tests.ps1 -IncludeKafka
```

La suite vérifie lecture/écriture et SHA-256, idempotence, refus d'écrasement,
réplication réelle, archivage CSV/binaire/JSON, versions API, exclusion des
téléchargements partiels, persistance après recréation des conteneurs, puis
consommation Java et reprise des offsets contre le broker de Kevin.
Les topics de test et fichiers HDFS sont isolés des données métier.
`producer_roundtrip.py` est une fixture de test exécutée dans l'image de Kevin :
elle utilise son vrai `IngestionProducer` et son format d'enveloppe.

Tests ingestion existants, conservés :

```powershell
docker compose --profile test run --rm kafka-tests
```

Contrôle du stockage et de la volumétrie :

```powershell
docker compose exec -T namenode check-storage.sh
docker compose exec -T namenode check-storage.sh --require-min-bytes 2147483648
```

La réplication et le Base64 Kafka ne comptent pas dans le seuil des originaux.
Le profil `small` ne permet pas de revendiquer 2 Go de données : passer à
`DATA_PROFILE=full` pour la validation Big Data du groupe.
Les tests du profil API en direct nécessitent une clé ; les tests unitaires
de Kevin vérifient ses réponses API avec des fixtures.

## Persistance et intégration Git

```powershell
docker compose stop
docker compose start
```

`down` conserve les volumes ; `down -v` les détruit. Ne pas supprimer le volume
NameNode en conservant uniquement ceux des DataNodes. Le démarrage ne formate
le NameNode que si son stockage est vide.

La contribution comprend `hdfs/` **et les ajouts HDFS au Compose commun**,
à `.env.example`, aux règles Git et au README. Ces ajouts sont nécessaires
pour fonctionner avec Kevin. Ne plus recopier l'ancienne version de `Projet final`
par-dessus cette branche adaptée.
