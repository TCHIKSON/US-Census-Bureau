from pyspark.sql import functions as F
from common import session, SILVER, GOLD

# Indicateurs d'inegalite par Etat, sur les microdonnees PUMS (couche Silver).
# PUMS est un echantillon : chaque ligne porte un poids PWGTP = nombre de personnes
# reelles representees. Les moyennes et taux sont donc PONDERES par ce poids,
# sinon les resultats seraient biaises.
spark = session("aggregate_inequality")
spark.sparkContext.setLogLevel("WARN")

p = spark.read.parquet(SILVER + "/pums_person")
w = F.col("person_weight")


def moyenne(col):
    c = F.col(col)
    return F.sum(c * w) / F.sum(F.when(c.isNotNull(), w))


def taux(col, condition):
    c = F.col(col)
    return F.sum(F.when(condition, w)) / F.sum(F.when(c.isNotNull(), w))


def salaire_moyen(sexe):
    return (F.sum(F.when(F.col("sex") == sexe, F.col("wage") * w)) /
            F.sum(F.when((F.col("sex") == sexe) & F.col("wage").isNotNull(), w)))


agg = (p.groupBy("state").agg(
    F.round(F.sum(w), 0).alias("population"),
    F.round(moyenne("income"), 0).alias("revenu_moyen"),
    F.round(taux("poverty_ratio", F.col("poverty_ratio") < 100), 3).alias("taux_pauvrete"),
    F.round(salaire_moyen(1), 0).alias("salaire_moyen_hommes"),
    F.round(salaire_moyen(2), 0).alias("salaire_moyen_femmes"),
    F.round(taux("health_cov", F.col("health_cov") == 1), 3).alias("taux_couverture_sante"),
    F.round(taux("education", F.col("education") >= 21), 3).alias("taux_diplome_sup"))
    .withColumn("ecart_salaire_femmes_hommes",
                F.round(1 - F.col("salaire_moyen_femmes") / F.col("salaire_moyen_hommes"), 3))
    .orderBy("state"))

agg.write.mode("overwrite").parquet(GOLD + "/inegalites_par_etat")
# version CSV pour le dashboard (Personne 4)
agg.coalesce(1).write.mode("overwrite").option("header", True).csv(GOLD + "/inegalites_par_etat_csv")

agg.show(60, truncate=False)
spark.stop()
