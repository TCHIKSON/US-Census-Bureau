from pyspark.sql import functions as F
from common import session, SILVER, GOLD

# Indicateurs d'inegalite par Etat, calcules sur les microdonnees PUMS (couche Silver).
spark = session("aggregate_inequality")
spark.sparkContext.setLogLevel("WARN")

p = spark.read.parquet(SILVER + "/pums_person")

adultes = p.where("age >= 16")
agg = (p.groupBy("state").agg(
    F.count("*").alias("personnes"),
    F.round(F.avg("income"), 0).alias("revenu_moyen"),
    F.round(F.expr("percentile_approx(income, 0.5)"), 0).alias("revenu_median"),
    F.round(F.avg((F.col("poverty_ratio") < 100).cast("double")), 3).alias("taux_pauvrete"),
    F.round(F.avg(F.when(F.col("sex") == 1, F.col("wage"))), 0).alias("salaire_moyen_hommes"),
    F.round(F.avg(F.when(F.col("sex") == 2, F.col("wage"))), 0).alias("salaire_moyen_femmes"),
    F.round(F.avg((F.col("health_cov") == 1).cast("double")), 3).alias("taux_couverture_sante"),
    F.round(F.avg((F.col("education") >= 21).cast("double")), 3).alias("taux_diplome_sup"))
    .withColumn("ecart_salaire_femmes_hommes",
                F.round(1 - F.col("salaire_moyen_femmes") / F.col("salaire_moyen_hommes"), 3))
    .orderBy("state"))

agg.write.mode("overwrite").parquet(GOLD + "/inegalites_par_etat")
# version CSV pour le dashboard (Personne 4)
agg.coalesce(1).write.mode("overwrite").option("header", True).csv(GOLD + "/inegalites_par_etat_csv")

agg.show(60, truncate=False)
spark.stop()
