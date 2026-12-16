from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = "kafka:9092"
HDFS = "hdfs://namenode:9000"
SILVER = HDFS + "/datalake/silver"
GOLD = HDFS + "/datalake/gold"
CHECKPOINTS = HDFS + "/datalake/checkpoints"
# Sources chargees vers HDFS Bronze (voir extract_sources.py). Les jobs lisent ici,
# pas Kafka : donnees historiques statiques, un Data Lake batch suffit.
BRONZE_PUMS = HDFS + "/datalake/bronze/pums"
BRONZE_POPEST = HDFS + "/datalake/bronze/popest"
BRONZE_CBP = HDFS + "/datalake/bronze/cbp"

# Enveloppe JSON des messages (voir README ingestion). Le champ data garde les
# valeurs brutes en texte : une map clef -> texte, le typage se fait ici.
ENVELOPE = T.StructType([
    T.StructField("schema_version", T.IntegerType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("dataset", T.StringType()),
    T.StructField("record_id", T.StringType()),
    T.StructField("ingested_at", T.StringType()),
    T.StructField("data", T.MapType(T.StringType(), T.StringType())),
])


def session(app):
    return SparkSession.builder.appName(app).getOrCreate()


def texte(cle):
    return F.col("data")[cle]


# Texte -> nombre. Vide ou -666666666 (estimation Census indisponible) -> null.
def nombre(cle):
    v = F.col("data")[cle]
    return F.when(v.isin("", "-666666666"), F.lit(None)).otherwise(v.cast("double"))


# Colonnes retenues pour la couche Silver, par source. ("colonne_census", type).
PUMS_PERSON = {
    "serialno": ("SERIALNO", "txt"), "sporder": ("SPORDER", "num"),
    "state": ("STATE", "txt"),
    "person_weight": ("PWGTP", "num"),
    "age": ("AGEP", "num"), "sex": ("SEX", "num"), "wage": ("WAGP", "num"),
    "income": ("PINCP", "num"), "poverty_ratio": ("POVPIP", "num"),
    "education": ("SCHL", "num"), "employment": ("ESR", "num"),
    "health_cov": ("HICOV", "num"), "disability": ("DIS", "num"),
    "race": ("RAC1P", "num"), "hispanic": ("HISP", "num"),
}

PUMS_HOUSING = {
    "serialno": ("SERIALNO", "txt"), "state": ("STATE", "txt"),
    "household_weight": ("WGTP", "num"),
    "hh_income": ("HINCP", "num"), "rent_burden": ("GRPIP", "num"),
    "owner_cost": ("OCPIP", "num"), "tenure": ("TEN", "num"),
    "home_value": ("VALP", "num"),
}

SOURCES = {
    "person": ("census.pums.person", PUMS_PERSON),
    "housing": ("census.pums.housing", PUMS_HOUSING),
}


# Colonne CSV (texte) -> nombre ; vide ou -666666666 (indisponible) -> null.
def nombre_col(colonne):
    c = F.col(colonne)
    return F.when(c.isin("", "-666666666"), F.lit(None)).otherwise(c.cast("double"))


# Lit les CSV PUMS depuis HDFS et ne garde que les colonnes typees de la couche Silver.
def lire_pums_hdfs(spark, source):
    _, colonnes = SOURCES[source]
    brut = spark.read.option("header", True).csv(BRONZE_PUMS + "/" + source)
    cols = []
    for nom, (cle, typ) in colonnes.items():
        cols.append((nombre_col(cle) if typ == "num" else F.col(cle)).alias(nom))
    return brut.select(*cols)
