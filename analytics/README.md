# Personne 4 — Analytics, Machine Learning et Dashboard

Le dashboard Streamlit lit les exports CSV des tables Gold dans HDFS via WebHDFS. Les calculs lourds restent exécutés par Spark sur le cluster ; le navigateur ne charge que des tables agrégées (50 États et environ 3 200 comtés).

## Analyses produites

- **Personnes et ménages par État** : population estimée par les poids PUMS, pauvreté, couverture santé, handicap, emploi, niveau d’études, répartition par âge, revenus, rémunérations femmes/hommes, effort de loyer et occupation du logement.
- **Écarts entre groupes** : taux de pauvreté et revenu moyen par origine déclarée dans PUMS.
- **Comtés** : population estimée, emplois, établissements, densité d’emploi et masse salariale, à partir de Population Estimates et County Business Patterns.
- **ACS county optionnel** : revenus, pauvreté, Gini et non-assurance provenant de census.acs.county. Ce jeu est disponible quand producer-acs-api a été exécuté avec une clé Census valide.
- **Machine Learning** : KMeans Spark MLlib (k=4) regroupe les comtés selon population, emplois et établissements par habitant et masse salariale par emploi. Les variables de volume subissent log(1+x) puis StandardScaler. Le score silhouette (distance euclidienne au carré), les centres et le modèle sont conservés dans HDFS.

L’implémentation du modèle est isolée dans [`machine_learning/`](machine_learning/), tandis que le pipeline Spark reste dans `spark/jobs/analytics_pipeline.py`.

Les poids ACS PWGTP et WGTP servent aux sommes, moyennes et taux. Les médianes et le ratio P90/P10 sont calculés sur l’échantillon PUMS non pondéré et sont étiquetés comme tels. Les PUMS n’identifient pas le comté : les mesures d’inégalités basées sur les microdonnées sont donc affichées par État. Le clustering décrit des profils économiques et ne prédit pas la pauvreté.

## Démarrage avec plus de 2 Go

Le profil full télécharge les fichiers PUMS nationaux 2023 : environ 2,2 Go pour les personnes et 0,9 Go pour les logements, soit plus de 3 Go d’originaux compressés. Les volumes existants ne sont pas supprimés. Les anciens fichiers small peuvent rester présents ; le pipeline analytics déduplique les lignes PUMS par identifiant de personne (SERIALNO, SPORDER) et les ménages par SERIALNO.

Dans .env, mettre :

~~~dotenv
DATA_PROFILE=full
PUMS_YEARS=2023
PUMS_STATES=vt de wy
~~~

Le nom des services impose l’ordre complet des dépendances : téléchargement, producteurs, pipeline Silver/Gold Spark, calcul Analytics/ML puis Dashboard.

~~~powershell
docker compose --profile analytics up -d --build
docker compose ps
docker compose logs -f data-init producer-pums-person producer-pums-housing
~~~

L’ingestion PUMS nationale peut prendre un moment. Le dashboard démarre après la fin des producteurs et la publication des tables Gold.

- Dashboard : <http://localhost:8501>
- Spark Master : <http://localhost:8089>
- NameNode : <http://localhost:19870>
- Kafka UI : <http://localhost:8085>

Vérifier que les originaux, sans réplication HDFS, dépassent le seuil de 2 Gio :

~~~powershell
docker compose exec -T namenode check-storage.sh --require-min-bytes 2147483648
~~~

Pour ajouter les indicateurs ACS par comté : demander une clé gratuite sur le site Census, l’inscrire uniquement dans le .env local, lancer docker compose --profile api up -d producer-acs-api, attendre la fin du téléchargement API, puis relancer docker compose --profile analytics run --rm spark-analytics et le dashboard.

## Tables Gold

Les Parquet distribués et les CSV utilisés par le dashboard sont écrits sous /datalake/gold/analytics :

| Table | Contenu |
|---|---|
| states | indicateurs pondérés par État et mesures de médiane non pondérées |
| race_groups, age_groups, income_bands | distributions et comparaisons démographiques |
| counties | population, emploi, entreprises et champs ACS optionnels |
| county_clusters, cluster_profiles | affectation KMeans et résumés des profils |
| model_evaluation | algorithme, variables, k et silhouette |
| data_quality | volumes observés pendant la production des tables |

Le modèle est sérialisé sous /datalake/gold/analytics/models/county_kmeans.

## Tests

~~~powershell
docker compose --profile analytics up -d --build
docker compose exec -T analytics-dashboard python -m unittest discover -s /app/tests -v
Invoke-WebRequest http://localhost:8501/_stcore/health
docker compose exec -T namenode hdfs dfs -ls -R /datalake/gold/analytics
~~~

Les tests unitaires couvrent les poids d’enquête, les taux, l’écart salarial et la normalisation FIPS. Le job Analytics entraîne le modèle et calcule son score silhouette avant de marquer les exports Gold terminés ; le Dashboard dépend de la réussite du job.
