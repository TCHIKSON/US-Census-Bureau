# US Census Bureau : architecture Big Data distribuée

Projet Big Data (IPSSI) : ingestion, stockage, traitement et visualisation des données du
[US Census Bureau](https://data.census.gov/).

> Ce README couvre l'**ingestion Kafka** et son **stockage HDFS Bronze**.
> La documentation HDFS détaillée se trouve dans [hdfs/README.md](hdfs/README.md).
> Les traitements Spark et le dashboard analytics utilisent les mêmes conventions.

## Démarrage rapide

Prérequis : Docker Desktop (Compose v2). Sous Windows, si `docker compose` n'est pas
reconnu, utiliser `docker-compose`, c'est la même chose.

```bash
cp .env.example .env            # optionnel : profil de données, clé API, ports
docker compose up -d            # broker + topics + téléchargement + producteurs fichiers
docker compose logs -f producer-pums-person
docker compose run --rm kafka-init stats      # nombre de messages par topic
```

* Interface Kafka : <http://localhost:8085> (topics, messages, consumer groups)
* Broker depuis l'hôte : `localhost:9094` ; depuis les conteneurs : `kafka:9092`

### Avec les producteurs de l'API Census

1. Demander une clé gratuite sur <https://api.census.gov/data/key_signup.html>, puis la
   mettre dans `.env` (pas dans `.env.example`, qui est versionné) :
   `CENSUS_API_KEY=ta_cle`.
2. Tout démarrer, producteurs API compris :

   ```bash
   docker compose --profile api up -d
   ```

3. Suivre les producteurs API (`Ctrl+C` pour quitter les logs, les conteneurs continuent) :

   ```bash
   docker compose logs -f producer-acs-api producer-eits-stream
   ```

   * `producer-acs-api` récupère les années 2015 à 2024 (environ 3 200 comtés par an),
     puis s'arrête de lui-même. C'est normal.
   * `producer-eits-stream` reste allumé et interroge l'API toutes les 5 minutes
     (`EITS_POLL_INTERVAL` dans `.env`, par ex. `60` pour une démo). Le premier passage
     publie l'historique depuis 2020, les suivants seulement les nouvelles valeurs et les
     révisions.

4. Vérifier que `census.acs.county` et `census.eits.indicators` ne sont plus à 0 :

   ```bash
   docker compose run --rm kafka-init stats
   ```

   ou sur <http://localhost:8085>.

Sans clé, ces deux producteurs s'arrêtent avec un message explicite (code de sortie 2).

### Arrêter

```bash
docker compose --profile api --profile test down      # arrête tout, garde les données et les points de reprise
docker compose --profile api --profile test down -v   # arrête tout et supprime les volumes (tout sera retéléchargé et réingéré)
```

Les options `--profile` sont nécessaires : sans elles, `down` ignore les producteurs API
(`producer-eits-stream` continue de tourner) et `down -v` échoue avec « Resource is still in
use » sur le volume `census_data` et le réseau `census-net`.

Après un `down` sans `-v`, un nouveau `up` ne renvoie pas ce qui a déjà été ingéré : les
producteurs fichiers voient que tout est déjà envoyé et s'arrêtent tout de suite.

## Ce que fait la partie ingestion

```
                    init.sh (conteneur data-init)
 www2.census.gov ─────────────────────────────────► volume census_data:/data/raw  ──► (HDFS)
                                                            │
                                    producer-pums-person ───┤
                                    producer-pums-housing ──┤──► Kafka (KRaft) ──► (Spark)
                                    producer-reference ─────┘        ▲
 api.census.gov  ──► producer-acs-api ───────────────────────────────┤
                 ──► producer-eits-stream (polling continu) ─────────┘
```

### Sources et formats gérés

| Source | Format d'origine | Volume | Topic |
|---|---|---|---|
| ACS PUMS 5 ans, personnes | CSV dans un ZIP (plusieurs CSV par archive) | 2,2 Go zippé (national) | `census.pums.person` |
| ACS PUMS 5 ans, logements | CSV dans un ZIP | 0,9 Go zippé (national) | `census.pums.housing` |
| Estimations de population par comté | CSV encodé en **Latin-1** | 1,7 Mo | `census.popest.county` |
| County Business Patterns (économie) | CSV entre guillemets dans un ZIP | 1,1 M lignes | `census.cbp.county` |
| API ACS 5 ans par comté (2015 à 2024) | JSON (tableau de tableaux) | ~3 200 comtés/an | `census.acs.county` |
| API Economic Indicators (EITS) | JSON, interrogé en continu | flux | `census.eits.indicators` |
| Shapefiles comtés/états, dictionnaire PUMS | binaire (ZIP) / CSV | ~15 Mo | *(HDFS uniquement)* |

Profils de téléchargement (`DATA_PROFILE` dans `.env`) :

* `small` (par défaut) : PUMS de 3 petits États (VT, DE, WY), ~50 Mo. Pour développer.
* `full` : PUMS national, **plus de 3 Go zippés** (le seuil Big Data de 2 Go est dépassé
  avec un seul millésime ; `PUMS_YEARS=2019 2024` le double : 2015-2019 et 2020-2024, deux
  périodes sans chevauchement. Éviter deux millésimes consécutifs comme `2022 2023`, qui
  partagent 4 années de répondants. Millésimes supportés : 2017 à 2024).

`init.sh` est idempotent : il ne retélécharge pas un fichier déjà complet, reprend un
téléchargement interrompu (`curl -C -`), vérifie les CRC des ZIP avant de les publier, et
écrit un manifeste (`/data/raw/_manifest.tsv` : URL, taille, sha256) plus un marqueur
`_SUCCESS`.

### Données sur les inégalités sociales

Le sujet d'analyse est couvert à deux niveaux :

* **individuel** (PUMS, une ligne par personne ou par logement) : revenu (`PINCP`), salaire
  (`WAGP`), ratio de pauvreté (`POVPIP`), origine (`RAC1P`, `HISP`), sexe (`SEX`), âge
  (`AGEP`), diplôme (`SCHL`), emploi (`ESR`), assurance santé (`HICOV`), handicap (`DIS`) ;
  côté logement : revenu du ménage (`HINCP`), taux d'effort loyer (`GRPIP`) ou propriétaire
  (`OCPIP`), statut d'occupation (`TEN`), valeur du bien (`VALP`). Toutes les colonnes sont
  conservées. Leur signification est dans le dictionnaire PUMS téléchargé par `init.sh`.
* **par comté, de 2015 à 2024** (`census.acs.county`, 37 variables, liste dans
  [`sources.yaml`](kafka/config/sources.yaml)) :

  | Thème | Champs du message |
  |---|---|
  | Inégalité de revenu | `gini_index` (0 = égalité parfaite, 1 = inégalité maximale) |
  | Revenu par origine | `median_household_income_white_non_hispanic`, `_white`, `_black`, `_hispanic` |
  | Pauvreté par origine | `below_poverty_*` / `poverty_universe_*` (`white`, `black`, `hispanic`) pour calculer les taux |
  | Écart hommes / femmes | `median_earnings_male`, `median_earnings_female` |
  | Accès à la santé | `uninsured_*` (4 tranches d'âge) / `health_insurance_universe` |
  | Contexte | population, revenu médian et par habitant, chômage, diplômés, loyers, propriétaires/locataires, composition ethnique |

  Toutes les valeurs arrivent sous forme de **texte** : il faut les convertir côté Spark. Une
  valeur vide ou négative (`-666666666`) signifie « estimation indisponible ». Par exemple, le
  revenu médian des ménages noirs manque pour environ 1 200 comtés sur 3 220, où il y a trop
  peu de ménages noirs dans l'échantillon. Il faut filtrer ces valeurs avant de calculer une
  moyenne.

Pour ajouter une variable ACS, il suffit de modifier `variables` dans `sources.yaml` (50 au
maximum), puis de lancer `docker compose --profile api up -d --build producer-acs-api`. Le
producteur détecte que la liste a changé et republie toutes les années. Comme le topic est
compacté, les nouveaux messages remplacent les anciens.

### Topics

Définis dans [`kafka/config/topics.yaml`](kafka/config/topics.yaml), créés par le service
`kafka-init` (idempotent, auto-création désactivée sur le broker).

| Topic | Partitions | Clé | Politique |
|---|---|---|---|
| `census.pums.person` | 12 | `SERIALNO` (ménage) | 7 j, 2 Go/partition |
| `census.pums.housing` | 12 | `SERIALNO` | 7 j, 2 Go/partition |
| `census.popest.county` | 3 | `STATE`+`COUNTY` | **compactée** |
| `census.cbp.county` | 6 | `fipstate`+`fipscty` | 7 j |
| `census.acs.county` | 3 | `année:GEOID` | **compactée** |
| `census.eits.indicators` | 3 | `jeu\|niveau géo\|catégorie\|type\|cvs\|créneau\|période` | **compactée** |
| `census.ingestion.events` | 1 | source | 30 j |
| `census.ingestion.dlq` | 1 | source | 30 j |

* Même clé `SERIALNO` et même nombre de partitions pour person et housing : une personne
  et son logement tombent dans la même partition, ce qui facilite la jointure côté Spark.
* La compaction des topics de référence ne garde que la dernière valeur par clé ; une
  révision d'un indicateur économique remplace la précédente.

### Format des messages

Valeur JSON UTF-8 (en-têtes Kafka : `source`, `event_type`, `schema_version`, `content_type`) :

```json
{
  "schema_version": 1,
  "event_type": "record",
  "source": "pums_person",
  "dataset": "acs/pums/person",
  "record_id": "pums_person:/data/raw/pums/2023/5-Year/csv_pde.zip!psam_p10.csv:5",
  "ingested_at": "2026-12-15T16:13:48.178Z",
  "origin": {"file": "...csv_pde.zip!psam_p10.csv", "survey_year": "2023", "span": "5-Year", "line": 5},
  "data": {"SERIALNO": "2019GQ0001217", "STATE": "10", "AGEP": "32", "SEX": "1", "WAGP": "0", "...": "..."}
}
```

* `data` contient l'enregistrement d'origine **sans transformation** (valeurs en texte).
  Le typage et la normalisation sont faits par Spark. Pour PUMS, les colonnes vides ne sont
  pas envoyées (`drop_empty`), ce qui réduit fortement la taille des messages.
* `record_id` est stable : il sert à dédoublonner côté consommateur (voir garanties ci-dessous).
* EITS : `event_type` vaut `new_observation` ou `revision`.

### Fiabilité et continuité de l'ingestion

| Mécanisme | Rôle |
|---|---|
| `acks=all` + `enable.idempotence` | pas de perte, pas de doublon lors des retry internes, ordre conservé par partition |
| Checkpoints (`/data/state/producers/*.json`) | reprise à la dernière ligne **confirmée par le broker** après crash, `docker stop` ou redémarrage |
| `restart: on-failure` | un producteur en échec redémarre seul et reprend au checkpoint |
| Arrêt propre (SIGTERM/SIGINT) | flush + checkpoint avant de sortir |
| Empreinte des fichiers (taille + date) | un fichier remplacé est réingéré depuis le début |
| Dead Letter Queue | ligne mal formée ou clé manquante : publiée dans `census.ingestion.dlq` avec la raison, l'ingestion continue |
| API : retry + backoff exponentiel | erreurs 429/5xx/réseau ; une année ou un jeu en erreur n'arrête pas les autres |
| Clé API absente ou invalide | message clair, code de sortie 2 (pas de boucle de redémarrage) |

Garantie de bout en bout : **at-least-once**. Au pire, les lignes envoyées après le dernier
checkpoint sont renvoyées une fois après un crash, et `record_id` permet de les filtrer.

### Choix techniques

* **Apache Kafka 4.3 en mode KRaft** (image officielle `apache/kafka`) : ZooKeeper n'existe
  plus dans Kafka 4, d'où un conteneur en moins. Un seul nœud broker+controller suffit pour
  la démo ; en production on passerait à 3 brokers avec un facteur de réplication de 3
  (seul `topics.yaml` change).
* **Python + `confluent-kafka`** (librdkafka) : client C performant (environ 30 000 msg/s mesurés
  sur CBP en local), avec idempotence, compression et callbacks de livraison natifs.
* **zstd + batching** (`linger.ms=50`, lots de 1 Mo) : le JSON PUMS est très répétitif et
  se compresse environ 10 fois, ce qui réduit disque et réseau.
* **Lecture en flux dans les ZIP** : les 2,2 Go du PUMS ne sont jamais décompressés sur
  disque, et la mémoire reste constante quelle que soit la taille du fichier.
* **JSON plutôt qu'Avro/Schema Registry** : il est lisible dans kafka-ui, lu directement par
  `spark.readStream.format("kafka")` + `from_json`, et ne demande pas de service en plus.
  Le champ `schema_version` permet de faire évoluer le format.
* **kafka-ui (kafbat)** pour montrer les topics et les messages en démo.

## Commandes utiles

```bash
# Simuler un flux temps réel : rejouer PUMS à 200 messages/s
PUMS_RATE=200 docker compose up -d producer-pums-person

# Reprise après interruption (démo de la continuité)
docker compose run --rm producer-pums-person files --source pums_person --max-records 10000
docker compose run --rm producer-pums-person files --source pums_person   # reprend à 10 001

docker compose run --rm kafka-init checkpoints          # état des points de reprise
docker compose run --rm kafka-init checkpoints --reset  # tout réingérer
docker compose run --rm kafka-init files --all --reset

# Lire quelques messages
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic census.pums.person --from-beginning --max-messages 3
```

Sous Git Bash (Windows), préfixer la commande `exec` par `MSYS_NO_PATHCONV=1`.

## Tests

```bash
docker compose --profile test run --rm kafka-tests                # unitaires + intégration
docker compose run --rm --entrypoint pytest kafka-init tests/unit  # unitaires seuls, sans broker
```

* **Unitaires** (`kafka/tests/unit`) : lecture CSV/ZIP/Latin-1/BOM, lignes mal formées,
  clés, DLQ, checkpoints, reprise sans perte ni doublon, échec de livraison (le checkpoint
  n'avance pas), file locale pleine, client API (clé manquante, retry, 4xx, 204), détection
  des nouveautés et révisions EITS. L'API et Kafka y sont simulés.
* **Intégration** (`kafka/tests/integration`, broker réel, topics temporaires supprimés
  après chaque test) : topics créés avec le bon nombre de partitions et la compaction,
  messages reçus intacts et bien clés, **plusieurs producteurs en parallèle sur plusieurs
  topics**, **continuité après redémarrage** (1 000 lignes, aucun trou, aucun doublon),
  DLQ et événements de cycle de vie.

## Points d'intégration pour les autres briques

* **Réseau Docker** : `census-net`. Bootstrap Kafka : `kafka:9092`.
* **Fichiers bruts** (pour HDFS) : volume `census_data`, dossier `/data/raw/` (PUMS, popest,
  CBP, shapefiles, dictionnaire, réponses brutes de l'API dans `/data/raw/api/`). Le
  marqueur `/data/raw/_SUCCESS` indique que le téléchargement est terminé.
* **Spark Structured Streaming** : `subscribe = "census.pums.person"` (ou un motif
  `census\.(pums|acs)\..*`), puis `from_json(col("value").cast("string"), schema)` et lecture
  du champ `data`. Dédoublonnage possible sur `record_id`.
* **Supervision** : `census.ingestion.events` publie `unit_started`, `unit_completed`,
  `poll_completed` et `api_request_failed` avec des compteurs.

## Structure (partie ingestion)

```
docker-compose.yml        services kafka, kafka-init, kafka-ui, data-init, producteurs, tests
init.sh                   récupération des données brutes (exécuté par data-init)
kafka/
├── Dockerfile            image census-ingestion (producteurs + init.sh + tests)
├── config/
│   ├── broker.env        configuration du broker KRaft
│   ├── topics.yaml       topics, partitions, rétention, compaction
│   └── sources.yaml      sources fichiers / API et leur mapping vers les topics
├── producers/            code Python (python -m producers --help)
│   ├── readers.py        lecture CSV / ZIP en flux
│   ├── file_producer.py  fichiers -> Kafka (DLQ, checkpoints, débit)
│   ├── census_api.py     client API Census (retry, gestion de la clé)
│   ├── api_producers.py  ACS par comté + flux EITS
│   ├── kafka_utils.py    producteur fiable, création des topics, statistiques
│   ├── checkpoint.py     points de reprise atomiques
│   └── envelope.py       format des messages
└── tests/                unitaires + intégration
```


## Stockage HDFS intégré

La contribution HDFS utilise le réseau existant `census-net` et le volume
`census_data`, sans modifier les producteurs ni le téléchargement ci-dessus.

- `namenode`, `datanode-1`, `datanode-2` : HDFS avec réplication effective de 2.
- `hdfs-init` : crée Bronze, Silver, Gold et les espaces de checkpoints.
- `hdfs-raw-sync` : archive les originaux de `/data/raw` dans HDFS, contrôle
  leur SHA-256 et conserve les versions des réponses API remplacées.
- `hdfs-kafka-sink` : consomme les huit topics Census et conserve les octets
  des messages avec leurs clés, headers et offsets.

`docker compose up -d --build` lance également ces services. Interface HDFS :
<http://localhost:19870>. L'adresse des clients Docker est `hdfs://namenode:9000`.

```powershell
docker compose logs -f hdfs-raw-sync hdfs-kafka-sink
docker compose exec -T namenode hdfs dfs -ls -R /datalake/bronze
docker compose exec -T namenode check-storage.sh
```

Tests HDFS et contrat avec les vrais producteurs de cette partie :

```powershell
docker compose stop hdfs-raw-sync hdfs-kafka-sink
powershell -ExecutionPolicy Bypass -File hdfs/tests/run-tests.ps1 -IncludeKafka
docker compose up -d hdfs-raw-sync hdfs-kafka-sink
```

La suite HDFS recrée les conteneurs pour tester la persistance : arrêter les
consommateurs avant son lancement. Les tests utilisent des topics et chemins
isolés. Le profil `small` valide l'intégration, pas le seuil Big Data de 2 Go.

Voir [la documentation HDFS](hdfs/README.md),
[les résultats de validation](hdfs/tests/VALIDATION.md) et
[le relevé des données réelles vérifiées](hdfs/tests/verification.json).

## Personne 4 — Analytics, Machine Learning et Dashboard

Le profil analytics lance le pipeline Silver/Gold, les indicateurs pondérés, le clustering de comtés avec Spark MLlib et le dashboard Streamlit :

~~~powershell
docker compose --profile analytics up -d --build
~~~

Le dépôt est configuré localement en DATA_PROFILE=full dans .env : les fichiers PUMS nationaux 2023 dépassent 3 Go compressés. Les tables Gold et les indicateurs développés sont décrits dans [analytics/README.md](analytics/README.md). Dashboard : <http://localhost:8501>.
