"""Build compact Gold tables and a reproducible county clustering model for Person 4."""

from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

from machine_learning.county_clustering import fit_county_model

from common import BRONZE_ACS, BRONZE_CBP, BRONZE_POPEST, GOLD, SILVER, session

BASE = GOLD + "/analytics"
EXPORT = BASE + "/export"


def weighted_percentiles(df, group, value, weight, specs):
    # Percentiles PONDERES par le poids d'echantillonnage (PWGTP/WGTP) : pour chaque
    # groupe, la plus petite valeur dont le poids cumule atteint q * poids total. Sans
    # ca, une mediane brute compte les repondants, pas les habitants representes.
    d = (df.where(F.col(value).isNotNull() & (F.col(weight) > 0))
         .select(F.col(group).alias("_g"), F.col(value).alias("_v"),
                 F.col(weight).cast("double").alias("_w")))
    ordre = Window.partitionBy("_g").orderBy("_v")
    d = (d.withColumn("_cum", F.sum("_w").over(ordre))
           .withColumn("_tot", F.sum("_w").over(Window.partitionBy("_g"))))
    aggs = [F.min(F.when(F.col("_cum") >= F.col("_tot") * F.lit(q), F.col("_v"))).alias(alias)
            for q, alias in specs]
    return d.groupBy("_g").agg(*aggs).withColumnRenamed("_g", group)


def lire_csv(spark, chemin):
    # Lecture des sources depuis HDFS Bronze (chargees par extract_sources.py), pas Kafka.
    return spark.read.option("header", True).option("encoding", "latin1").csv(chemin)


def col_any(df, *noms):
    presents = [n for n in noms if n in df.columns]
    return F.coalesce(*[F.col(n) for n in presents]) if presents else F.lit(None)


def num_any(df, *noms):
    return F.regexp_replace(col_any(df, *noms), ",", "").cast("double")


def save_table(frame, name):
    frame.write.mode("overwrite").parquet(f"{BASE}/{name}")
    # Dashboard tables are aggregated to at most a few thousand rows.
    (frame.coalesce(1).write.mode("overwrite").option("header", True)
     .option("emptyValue", "").csv(f"{EXPORT}/{name}"))


def build_state_tables(spark):
    # Full national PUMS exceeds the local executor heap when the deduplicated
    # frame occupies memory alongside percentile and shuffle aggregations.
    # Keep the reusable source on local disk so execution memory remains free.
    people = (spark.read.parquet(SILVER + "/pums_person")
              .dropDuplicates(["serialno", "sporder"]).persist(StorageLevel.DISK_ONLY))
    housing = (spark.read.parquet(SILVER + "/pums_housing")
               .dropDuplicates(["serialno"]).persist(StorageLevel.DISK_ONLY))

    people = people.withColumn(
        "race_group",
        F.when(F.col("hispanic") > 1, "Hispanic or Latino")
        .when(F.col("race") == 1, "White, non-Hispanic")
        .when(F.col("race") == 2, "Black")
        .when(F.col("race") == 3, "American Indian or Alaska Native")
        .when(F.col("race") == 4, "Asian")
        .when(F.col("race") == 5, "Native Hawaiian or Pacific Islander")
        .when(F.col("race") == 6, "Other race")
        .when(F.col("race") == 7, "Two or more races")
        .otherwise("Not reported"))

    state = (people.groupBy("state").agg(
        F.count("*").alias("population_sample"),
        F.round(F.sum(F.when(F.col("income").isNotNull() & (F.col("person_weight") > 0),
                            F.col("income") * F.col("person_weight"))) /
                F.sum(F.when(F.col("income").isNotNull() & (F.col("person_weight") > 0),
                             F.col("person_weight"))), 0).alias("mean_income"),
        F.round(F.sum("person_weight"), 0).alias("population_estimate"),
        F.round(F.sum(F.when(F.col("poverty_ratio").isNotNull(),
                             F.col("person_weight") * (F.col("poverty_ratio") < 100).cast("double"))) /
                F.sum(F.when(F.col("poverty_ratio").isNotNull(), F.col("person_weight"))), 4).alias("poverty_rate"),
        F.round(F.sum(F.when(F.col("health_cov").isNotNull(),
                             F.col("person_weight") * (F.col("health_cov") == 2).cast("double"))) /
                F.sum(F.when(F.col("health_cov").isNotNull(), F.col("person_weight"))), 4).alias("uninsured_rate"),
        F.round(F.sum(F.when(F.col("disability").isNotNull(),
                             F.col("person_weight") * (F.col("disability") == 1).cast("double"))) /
                F.sum(F.when(F.col("disability").isNotNull(), F.col("person_weight"))), 4).alias("disability_rate"),
        F.round(F.sum(F.when(F.col("age").isNotNull(),
                             F.col("person_weight") * (F.col("age") < 18).cast("double"))) /
                F.sum(F.when(F.col("age").isNotNull(), F.col("person_weight"))), 4).alias("under_18_share"),
        F.round(F.sum(F.when(F.col("age").isNotNull(),
                             F.col("person_weight") * (F.col("age") >= 65).cast("double"))) /
                F.sum(F.when(F.col("age").isNotNull(), F.col("person_weight"))), 4).alias("age_65_plus_share"),
        F.round(F.sum(F.when((F.col("age") >= 25) & F.col("education").isNotNull(),
                             F.col("person_weight") * (F.col("education") >= 21).cast("double"))) /
                F.sum(F.when((F.col("age") >= 25) & F.col("education").isNotNull(),
                             F.col("person_weight"))), 4).alias("bachelors_plus_rate"),
        F.round(F.sum(F.when(F.col("employment").isin(1, 2, 3),
                             F.col("person_weight") * F.col("employment").isin(1, 2).cast("double"))) /
                F.sum(F.when(F.col("employment").isin(1, 2, 3), F.col("person_weight"))), 4).alias("employment_rate"),
    ))

    income_pct = weighted_percentiles(people, "state", "income", "person_weight",
                                      [(0.1, "income_p10"), (0.5, "median_income"), (0.9, "income_p90")])
    income_pct = income_pct.select(
        "state", F.round("income_p10", 0).alias("income_p10"),
        F.round("median_income", 0).alias("median_income"),
        F.round("income_p90", 0).alias("income_p90"))
    state = (state.join(income_pct, "state", "left")
             .withColumn("income_p90_p10_ratio",
                         F.round(F.col("income_p90") / F.when(F.col("income_p10") > 0, F.col("income_p10")), 3)))

    wage = (people.where((F.col("wage") > 0) & (F.col("person_weight") > 0) & F.col("sex").isin(1, 2))
            .groupBy("state").agg(
                F.round(F.sum(F.when(F.col("sex") == 1, F.col("wage") * F.col("person_weight"))) /
                        F.sum(F.when(F.col("sex") == 1, F.col("person_weight"))), 0).alias("mean_wage_men"),
                F.round(F.sum(F.when(F.col("sex") == 2, F.col("wage") * F.col("person_weight"))) /
                        F.sum(F.when(F.col("sex") == 2, F.col("person_weight"))), 0).alias("mean_wage_women")))
    state = (state.join(wage, "state", "left")
             .withColumn("gender_wage_gap",
                         F.round((F.col("mean_wage_men") - F.col("mean_wage_women")) /
                                 F.when(F.col("mean_wage_men") > 0, F.col("mean_wage_men")), 4)))

    homes = (housing.groupBy("state").agg(
        F.count("*").alias("household_sample"),
        F.round(F.sum(F.when(F.col("rent_burden").isNotNull(),
                             F.col("household_weight") * (F.col("rent_burden") > 30).cast("double"))) /
                F.sum(F.when(F.col("rent_burden").isNotNull(), F.col("household_weight"))), 4)
        .alias("rent_burden_over_30_share"),
        F.round(F.sum(F.when(F.col("tenure").isNotNull(),
                             F.col("household_weight") * F.col("tenure").isin(1, 2).cast("double"))) /
                F.sum(F.when(F.col("tenure").isNotNull(), F.col("household_weight"))), 4)
        .alias("owner_occupied_share"),
    ))
    # Medianes logement PONDEREES par le poids des menages (WGTP).
    hh_med = weighted_percentiles(housing, "state", "hh_income", "household_weight", [(0.5, "median_household_income")])
    rent_med = weighted_percentiles(housing, "state", "rent_burden", "household_weight", [(0.5, "median_rent_burden")])
    val_med = weighted_percentiles(housing, "state", "home_value", "household_weight", [(0.5, "median_home_value")])
    homes = (homes
             .join(hh_med.select("state", F.round("median_household_income", 0).alias("median_household_income")), "state", "left")
             .join(rent_med.select("state", F.round("median_rent_burden", 1).alias("median_rent_burden")), "state", "left")
             .join(val_med.select("state", F.round("median_home_value", 0).alias("median_home_value")), "state", "left"))
    state = state.join(homes, "state", "left")
    save_table(state.orderBy("state"), "states")

    race = (people.groupBy("state", "race_group").agg(
        F.count("*").alias("sample_people"),
        F.round(F.sum(F.when(F.col("income").isNotNull() & (F.col("person_weight") > 0),
                             F.col("income") * F.col("person_weight"))) /
                F.sum(F.when(F.col("income").isNotNull() & (F.col("person_weight") > 0),
                             F.col("person_weight"))), 0).alias("mean_income"),
        F.sum("person_weight").alias("group_population_estimate"),
        F.round(F.sum(F.when(F.col("poverty_ratio").isNotNull(),
                             F.col("person_weight") * (F.col("poverty_ratio") < 100).cast("double"))) /
                F.sum(F.when(F.col("poverty_ratio").isNotNull(), F.col("person_weight"))), 4).alias("poverty_rate"))
        .join(state.select("state", F.col("population_estimate").alias("state_population_estimate")),
              "state", "left")
        .withColumn("population_share", F.round(F.col("group_population_estimate") /
                                                  F.col("state_population_estimate"), 4)))
    save_table(race.orderBy("state", "race_group"), "race_groups")

    age = (people.withColumn("age_group", F.when(F.col("age") < 18, "Under 18")
                            .when(F.col("age") < 35, "18–34")
                            .when(F.col("age") < 65, "35–64")
                            .otherwise("65+"))
           .where(F.col("age").isNotNull()).groupBy("state", "age_group")
           .agg(F.count("*").alias("sample_people"), F.sum("person_weight").alias("population_estimate")))
    save_table(age.orderBy("state", "age_group"), "age_groups")

    income = (people.where(F.col("income").isNotNull())
              .withColumn("income_band", F.when(F.col("income") < 15000, "Under $15k")
                          .when(F.col("income") < 35000, "$15k–$35k")
                          .when(F.col("income") < 75000, "$35k–$75k")
                          .when(F.col("income") < 150000, "$75k–$150k")
                          .otherwise("$150k+"))
              .groupBy("state", "income_band").agg(
                  F.count("*").alias("sample_people"), F.sum("person_weight").alias("population_estimate")))
    save_table(income.orderBy("state", "income_band"), "income_bands")
    people_count, household_count = people.count(), housing.count()
    people.unpersist()
    housing.unpersist()
    return people_count, household_count


def build_counties(spark):
    pop = lire_csv(spark, BRONZE_POPEST)
    population = (pop.select(
            F.lpad(F.trim(col_any(pop, "STATE", "state")), 2, "0").alias("state_fips"),
            F.lpad(F.trim(col_any(pop, "COUNTY", "county")), 3, "0").alias("county_fips"),
            col_any(pop, "CTYNAME", "NAME", "name").alias("county_name"),
            num_any(pop, "POPESTIMATE2024", "POPESTIMATE2023", "POPESTIMATE2022").alias("population"))
        .withColumn("geoid", F.concat("state_fips", "county_fips"))
        .where((F.length("geoid") == 5) & (F.col("county_fips") != "000") & F.col("population").isNotNull())
        .dropDuplicates(["geoid"])
        .select("geoid", "state_fips", "county_fips", "county_name", "population"))

    cbp = lire_csv(spark, BRONZE_CBP)
    business_raw = (cbp.select(
            F.lpad(F.trim(col_any(cbp, "fipstate", "FIPSTATE")), 2, "0").alias("state_fips"),
            F.lpad(F.trim(col_any(cbp, "fipscty", "FIPSCTY")), 3, "0").alias("county_fips"),
            F.trim(col_any(cbp, "naics", "NAICS")).alias("naics"),
            num_any(cbp, "emp", "EMP").alias("jobs"),
            num_any(cbp, "est", "ESTAB", "EST").alias("establishments"),
            num_any(cbp, "ap", "PAYANN", "AP").alias("payroll_thousand_dollars"))
        .withColumn("geoid", F.concat("state_fips", "county_fips"))
        .where((F.length("geoid") == 5) & (F.col("county_fips") != "000") &
               F.col("naics").isin("------", "00")))
    business = (business_raw.groupBy("geoid").agg(
        F.sum("jobs").alias("jobs"),
        F.sum("establishments").alias("establishments"),
        F.sum("payroll_thousand_dollars").alias("payroll_thousand_dollars")))

    counties = (population.join(business, "geoid", "left")
                .withColumn("jobs", F.coalesce("jobs", F.lit(0.0)))
                .withColumn("establishments", F.coalesce("establishments", F.lit(0.0)))
                .withColumn("payroll_thousand_dollars", F.coalesce("payroll_thousand_dollars", F.lit(0.0)))
                .withColumn("jobs_per_1000_people", F.round(1000 * F.col("jobs") / F.col("population"), 2))
                .withColumn("establishments_per_1000_people",
                            F.round(1000 * F.col("establishments") / F.col("population"), 2))
                .withColumn("payroll_per_job_thousand_dollars",
                            F.round(F.col("payroll_thousand_dollars") /
                                    F.when(F.col("jobs") > 0, F.col("jobs")), 2)))

    # Indicateurs ACS 5 ans par comte (telecharges par data-init -> Bronze par extract_sources).
    # Si l'ACS n'a pas pu etre recupere (API injoignable), on laisse les colonnes a null.
    acs_cols = ["acs_year", "acs_population", "median_household_income_acs",
                "gini_index", "acs_poverty_rate", "acs_uninsured_rate"]
    try:
        acs = lire_csv(spark, BRONZE_ACS)
        acs = (acs.select(
                F.concat(F.lpad(F.trim(col_any(acs, "state")), 2, "0"),
                         F.lpad(F.trim(col_any(acs, "county")), 3, "0")).alias("geoid"),
                *[num_any(acs, c).alias(c) for c in acs_cols])
               .where(F.length("geoid") == 5).dropDuplicates(["geoid"]))
        counties = counties.join(acs, "geoid", "left")
    except Exception as err:
        print("ACS indisponible, colonnes laissees a null:", err)
        for c in acs_cols:
            counties = counties.withColumn(c, F.lit(None).cast("double"))

    save_table(counties.orderBy("geoid"), "counties")
    return counties


def run_county_model(spark, counties):
    predictions, profile, evaluation, model, county_count, silhouette = fit_county_model(spark, counties)
    save_table(predictions.orderBy("geoid"), "county_clusters")
    save_table(profile.orderBy("cluster_id"), "cluster_profiles")
    save_table(evaluation, "model_evaluation")
    model.write().overwrite().save(f"{BASE}/models/county_kmeans")
    return county_count, silhouette


def main():
    spark = session("census_analytics_gold")
    spark.sparkContext.setLogLevel("WARN")
    people_count, household_count = build_state_tables(spark)
    counties = build_counties(spark)
    county_count, silhouette = run_county_model(spark, counties)
    quality = spark.createDataFrame([
        ("PUMS people (deduplicated by household + person)", str(people_count)),
        ("PUMS households (deduplicated by household ID)", str(household_count)),
        ("County profiles", str(counties.count())),
        ("Counties used by KMeans", str(county_count)),
        ("KMeans silhouette (squared Euclidean)", f"{silhouette:.6f}"),
    ], ["indicator", "value"])
    save_table(quality, "data_quality")
    print(f"ANALYTICS_GOLD_READY people={people_count} households={household_count} "
          f"counties={counties.count()} model_counties={county_count} silhouette={silhouette:.6f}")
    spark.stop()


if __name__ == "__main__":
    main()
