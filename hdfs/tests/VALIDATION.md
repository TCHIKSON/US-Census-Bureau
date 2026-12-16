# Validation de l'intégration Kafka / HDFS

Exécution locale du 15 décembre 2026, sur la branche `feat/hdfs`, à partir
du travail de Kevin présent dans `main` au commit `36356fe`.

| Vérification | Résultat observé |
|---|---|
| Tests existants de Kevin | **51 tests réussis**, unitaires et intégration contre le broker réel |
| Broker commun | Image de Kevin `apache/kafka:4.3.2`, réseau `census-net` |
| HDFS | NameNode + deux DataNodes vivants, safe mode OFF |
| Réplication effective | `fsck` : `Live_repl=2`, pas de blocs manquants ou sous-répliqués |
| Intégrité | CSV et binaire relus avec les mêmes SHA-256 |
| Relance du dépôt | Idempotence au même chemin et refus d'écrasement d'un original différent |
| Archivage automatique | CSV, binaire et JSON préservés ; `.part` ignorés ; ancienne et nouvelle version API conservées |
| Persistance | Arrêt et recréation des trois conteneurs HDFS ; même contenu et deux répliques conservés |
| Kafka Java → HDFS | JSON, CSV UTF-8, binaire, vide et tombstone conservés avec headers et offsets |
| Reprise Kafka | Deuxième lancement du même groupe : zéro message relu après commit |
| Vrai producteur de Kevin → HDFS | **12 enveloppes intactes sur 3 partitions**, avec clés, headers, UTF-8 et `record_id` |
| Téléchargement réel | `init.sh` de Kevin termine avec code 0 sur le profil `small` |
| Originaux réels dans HDFS | **11 fichiers, 54 409 580 octets**, vérifiés byte pour byte par SHA-256 ; manifeste source archivé séparément |
| Fichiers réellement rejoués | **25 observations par source**, PUMS personnes, PUMS logements, popest et CBP, retrouvées dans HDFS |

Les producteurs, leurs configurations et le script `init.sh` de Kevin ne
sont pas modifiés. Les services HDFS sont ajoutés au Compose existant et
partagent son réseau et son volume de téléchargement.

Les fixtures techniques sont isolées dans `/datalake/_tests`. Les 100
observations Census ci-dessus proviennent des vrais fichiers téléchargés,
pas des fixtures. Le relevé machine est dans [verification.json](verification.json).

## Limites de ce qui est validé

- Le profil `small` représente environ 54 Mo d'originaux : le seuil de 2 Go
  n'est pas revendiqué. La validation Big Data nécessite le profil `full`.
- Les producteurs API en direct nécessitent une clé Census ; leurs tests
  unitaires passent avec des fixtures, mais aucun appel API authentifié
  réel n'est déclaré testé ici.
- Spark, ML et le dashboard analytique ne sont pas encore fournis dans ce
  dépôt : leur intégration sera à tester lorsqu'ils seront ajoutés.
- Le sink garantit une livraison au moins une fois ; les doublons éventuels
  doivent être traités par les identifiants documentés pour Silver.
- Les DataNodes sont des conteneurs sur le même PC : la réplication ne
  constitue pas une protection contre la panne du disque physique de l'hôte.

Interface Kafka : HTTP 200, cluster `census` ONLINE. Le second passage de
l’archivage automatique confirme `scanned=12 archived=0 errors=0`.


## Revalidation du 16 décembre 2026 après les changements de Kevin

Version vérifiée : fusion locale de `origin/main` au commit **87d1a70**
avec la contribution HDFS **a8ee5da**. Aucun conflit de fusion et aucune
correction du code Kafka ou HDFS nécessaire.

- **57 tests ingestion réussis**, incluant les nouvelles variables ACS,
  la réingestion après enrichissement et les clés régionales EITS.
- Test croisé des vrais producteurs : **12 enveloppes intactes sur trois
  partitions** jusqu'à HDFS, avec clés et headers conservés.
- Test d'archivage : CSV, JSON et binaire intacts ; téléchargements partiels
  ignorés ; ancienne et nouvelle version d'une réponse API conservées.
- Quatre producteurs relancés sur les vrais fichiers : **25 nouvelles
  observations chacun**, aucun échec. **50 identifiants distincts par source**
  sont maintenant présents dans HDFS, soit 200 observations cumulées.
- Les **11 originaux**, totalisant **54 409 580 octets**, ont de nouveau
  été vérifiés par SHA-256 depuis HDFS.
- `fsck /datalake/bronze` : **HEALTHY**, deux DataNodes, réplication
  moyenne de 2, zéro bloc manquant, corrompu ou sous-répliqué.
- La commande `stats` de la nouvelle version termine avec le code 0.

Cette validation reste celle du profil `small`, sans appel API Census
authentifié en direct et sans les modules Spark/ML encore absents.
La fusion est préparée localement sur `feat/hdfs`, sans commit ni push automatique.
