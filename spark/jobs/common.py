from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:9000"
SILVER = HDFS + "/datalake/silver"
GOLD = HDFS + "/datalake/gold"
# Sources chargees vers HDFS Bronze (voir extract_sources.py). Les jobs lisent ici,
# pas Kafka : donnees historiques statiques, un Data Lake batch suffit.
BRONZE_PUMS = HDFS + "/datalake/bronze/pums"
BRONZE_POPEST = HDFS + "/datalake/bronze/popest"
BRONZE_CBP = HDFS + "/datalake/bronze/cbp"
BRONZE_ACS = HDFS + "/datalake/bronze/acs"


def session(app):
    return SparkSession.builder.appName(app).getOrCreate()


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

# Correction d'inflation (dollars constants). Un fichier PUMS 5 ans melange 5 millesimes :
# chaque montant est exprime dans les dollars de son annee d'enquete. Sans ajustement, on
# additionne des dollars de pouvoir d'achat different -> biais d'inflation. Le PUMS fournit
# des facteurs 7 chiffres : ADJINC pour les revenus, ADJHSG pour le logement (ex. 1010145
# -> x1,010145). On multiplie chaque montant par son facteur / 1e6 pour tout ramener en
# dollars de l'annee de reference du fichier.
# Limite : ces facteurs ramenent aux dollars de l'annee de reference DU fichier (2023 pour
# le millesime 2019-2023). On n'utilise qu'un seul fichier PUMS, donc c'est coherent ;
# comparer plusieurs millesimes exigerait une correction CPI supplementaire vers une annee
# commune (hors perimetre ici).
AJUSTEMENTS = {
    "person": {"wage": "ADJINC", "income": "ADJINC"},
    "housing": {"hh_income": "ADJINC", "home_value": "ADJHSG"},
}


# Colonne CSV (texte) -> nombre ; vide ou -666666666 (indisponible) -> null.
def nombre_col(colonne):
    c = F.col(colonne)
    return F.when(c.isin("", "-666666666"), F.lit(None)).otherwise(c.cast("double"))


# Convertit les montants en dollars constants puis retire les facteurs du schema.
# `df` doit contenir les montants (numeriques) et les facteurs bruts ADJINC/ADJHSG (texte).
def appliquer_inflation(df, source):
    ajust = AJUSTEMENTS.get(source, {})
    facteurs = sorted(set(ajust.values()))
    for fac in facteurs:
        df = df.withColumn("_f_" + fac, nombre_col(fac) / F.lit(1000000.0))
    for montant, fac in ajust.items():
        df = df.withColumn(montant, F.col(montant) * F.col("_f_" + fac))
    return df.drop(*(["_f_" + fac for fac in facteurs] + facteurs))


# Lit les CSV PUMS depuis HDFS, type les colonnes de la couche Silver et convertit les
# montants en dollars constants (facteurs ADJINC/ADJHSG).
def lire_pums_hdfs(spark, source):
    _, colonnes = SOURCES[source]
    brut = spark.read.option("header", True).csv(BRONZE_PUMS + "/" + source)
    cols = [(nombre_col(cle) if typ == "num" else F.col(cle)).alias(nom)
            for nom, (cle, typ) in colonnes.items()]
    # colonnes de facteur brutes, necessaires a l'ajustement (retirees ensuite du schema)
    cols += [F.col(fac).alias(fac) for fac in sorted(set(AJUSTEMENTS.get(source, {}).values()))]
    return appliquer_inflation(brut.select(*cols), source)
