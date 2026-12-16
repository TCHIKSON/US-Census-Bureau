"""Build compact Gold tables and a reproducible county clustering model for Person 4."""

from pyspark.sql import Window, functions as F
from pyspark.storagelevel import StorageLevel

from machine_learning.county_clustering import fit_county_model

from common import ENVELOPE, GOLD, HDFS, SILVER, session

BASE = GOLD + "/analytics"
EXPORT = BASE + "/export"
# A rank accuracy of 1,000 (0.1%) is sufficient for dashboard percentiles and
# keeps Spark's per-key quantile buffers within the local executor heap on full PUMS.
PERCENTILE_ACCURACY = 1000


def topic_records(spark, topic):
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), ENVELOPE).alias("m"))
            .select("m.event_type", "m.record_id", "m.data")
            .where(F.col("event_type") == "record"))


def value(*keys):
    return F.coalesce(*[F.element_at(F.col("data"), key) for key in keys])


def number(*keys):
    return F.regexp_replace(value(*keys), ",", "").cast("double")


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
        F.round(F.expr(f"percentile_approx(income, 0.5, {PERCENTILE_ACCURACY})"), 0).alias("median_income"),
        F.round(F.expr(f"percentile_approx(income, 0.1, {PERCENTILE_ACCURACY})"), 0).alias("income_p10"),
        F.round(F.expr(f"percentile_approx(income, 0.9, {PERCENTILE_ACCURACY})"), 0).alias("income_p90"),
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
    ).withColumn("income_p90_p10_ratio",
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
        F.round(F.expr(f"percentile_approx(hh_income, 0.5, {PERCENTILE_ACCURACY})"), 0).alias("median_household_income"),
        F.round(F.expr(f"percentile_approx(rent_burden, 0.5, {PERCENTILE_ACCURACY})"), 1).alias("median_rent_burden"),
        F.round(F.sum(F.when(F.col("rent_burden").isNotNull(),
                             F.col("household_weight") * (F.col("rent_burden") > 30).cast("double"))) /
                F.sum(F.when(F.col("rent_burden").isNotNull(), F.col("household_weight"))), 4)
        .alias("rent_burden_over_30_share"),
        F.round(F.expr(f"percentile_approx(home_value, 0.5, {PERCENTILE_ACCURACY})"), 0).alias("median_home_value"),
        F.round(F.sum(F.when(F.col("tenure").isNotNull(),
                             F.col("household_weight") * F.col("tenure").isin(1, 2).cast("double"))) /
                F.sum(F.when(F.col("tenure").isNotNull(), F.col("household_weight"))), 4)
        .alias("owner_occupied_share"),
    ))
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
    population = (topic_records(spark, "census.popest.county")
                  .select("data")
                  .withColumn("state_fips", F.lpad(F.trim(value("STATE", "state")), 2, "0"))
                  .withColumn("county_fips", F.lpad(F.trim(value("COUNTY", "county")), 3, "0"))
                  .withColumn("geoid", F.concat("state_fips", "county_fips"))
                  .withColumn("county_name", value("CTYNAME", "NAME", "name"))
                  .withColumn("population", number("POPESTIMATE2024", "POPESTIMATE2023", "POPESTIMATE2022"))
                  .where((F.length("geoid") == 5) & (F.col("county_fips") != "000") &
                         F.col("population").isNotNull())
                  .dropDuplicates(["geoid"])
                  .select("geoid", "state_fips", "county_fips", "county_name", "population"))

    business_raw = (topic_records(spark, "census.cbp.county").select("data")
                    .withColumn("state_fips", F.lpad(F.trim(value("fipstate", "FIPSTATE")), 2, "0"))
                    .withColumn("county_fips", F.lpad(F.trim(value("fipscty", "FIPSCTY")), 3, "0"))
                    .withColumn("geoid", F.concat("state_fips", "county_fips"))
                    .withColumn("naics", F.trim(value("naics", "NAICS")))
                    .withColumn("jobs", number("emp", "EMP"))
                    .withColumn("establishments", number("est", "ESTAB", "EST"))
                    .withColumn("payroll_thousand_dollars", number("ap", "PAYANN", "AP"))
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

    acs_source = topic_records(spark, "census.acs.county").select("data")
    acs = (acs_source.withColumn("geoid", F.trim(value("geoid")))
           .withColumn("acs_year", number("year"))
           .withColumn("acs_population", number("total_population"))
           .withColumn("median_household_income_acs", number("median_household_income"))
           .withColumn("poverty_people", number("population_below_poverty"))
           .withColumn("poverty_universe", number("poverty_universe"))
           .withColumn("gini_index", number("gini_index"))
           .withColumn("uninsured_people", sum([F.coalesce(number(k), F.lit(0.0)) for k in
                                                  ("uninsured_under_19", "uninsured_19_to_34",
                                                   "uninsured_35_to_64", "uninsured_65_plus")]))
           .withColumn("health_insurance_universe", number("health_insurance_universe"))
           .where(F.col("geoid").rlike("^[0-9]{5}$")))
    latest = Window.partitionBy("geoid").orderBy(F.col("acs_year").desc_nulls_last())
    acs = (acs.withColumn("row_number", F.row_number().over(latest)).where("row_number = 1")
           .drop("row_number")
           .withColumn("acs_poverty_rate", F.round(F.col("poverty_people") /
                                                    F.when(F.col("poverty_universe") > 0,
                                                           F.col("poverty_universe")), 4))
           .withColumn("acs_uninsured_rate", F.round(F.col("uninsured_people") /
                                                      F.when(F.col("health_insurance_universe") > 0,
                                                             F.col("health_insurance_universe")), 4))
           .select("geoid", "acs_year", "acs_population", "median_household_income_acs",
                   "acs_poverty_rate", "gini_index", "acs_uninsured_rate"))
    counties = counties.join(acs, "geoid", "left")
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
