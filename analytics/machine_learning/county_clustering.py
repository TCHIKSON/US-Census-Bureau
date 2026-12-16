"""Train and evaluate the county-level economic profile model with Spark MLlib."""

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

CLUSTER_COUNT = 4
FEATURE_COLUMNS = [
    "log_population",
    "log_establishments_per_1000",
    "log_jobs_per_1000",
    "log_payroll_per_job",
]


def fit_county_model(spark, counties):
    """Return predictions, profiles, metrics, model, eligible count, and silhouette."""
    data = (
        counties.where((F.col("population") > 0) & (F.col("establishments") > 0))
        .withColumn("log_population", F.log1p("population"))
        .withColumn("log_establishments_per_1000", F.log1p("establishments_per_1000_people"))
        .withColumn("log_jobs_per_1000", F.log1p("jobs_per_1000_people"))
        .withColumn("log_payroll_per_job", F.log1p("payroll_per_job_thousand_dollars"))
        .na.fill(0.0, [
            "log_establishments_per_1000",
            "log_jobs_per_1000",
            "log_payroll_per_job",
        ])
    )
    assembled = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="raw_features",
        handleInvalid="skip",
    ).transform(data)
    county_count = assembled.count()
    if county_count < CLUSTER_COUNT:
        raise ValueError(
            f"Le clustering KMeans attend au moins {CLUSTER_COUNT} comtés avec établissements; "
            f"trouvé : {county_count}. Vérifiez la ligne NAICS total dans CBP."
        )

    scaled = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True,
    ).fit(assembled).transform(assembled)
    model = KMeans(
        k=CLUSTER_COUNT,
        seed=42,
        featuresCol="features",
        predictionCol="cluster_id",
        initMode="k-means||",
    ).fit(scaled)
    predictions = model.transform(scaled).drop("raw_features", "features")
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster_id",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    silhouette = evaluator.evaluate(model.transform(scaled))

    profiles = (
        predictions.groupBy("cluster_id")
        .agg(
            F.count("*").alias("county_count"),
            F.round(F.avg("population"), 0).alias("mean_population"),
            F.round(F.avg("jobs_per_1000_people"), 2).alias("mean_jobs_per_1000"),
            F.round(F.avg("establishments_per_1000_people"), 2)
            .alias("mean_establishments_per_1000"),
            F.round(F.avg("payroll_per_job_thousand_dollars"), 2)
            .alias("mean_payroll_per_job_thousand_dollars"),
            F.round(F.avg("acs_poverty_rate"), 4).alias("mean_acs_poverty_rate"),
        )
        .withColumn("model", F.lit("Spark MLlib KMeans"))
        .withColumn("k", F.lit(CLUSTER_COUNT))
        .withColumn("silhouette", F.lit(float(silhouette)))
    )
    evaluation = spark.createDataFrame(
        [
            ("algorithm", "Spark MLlib KMeans"),
            ("clusters_k", str(CLUSTER_COUNT)),
            ("county_count", str(county_count)),
            ("silhouette_squared_euclidean", f"{silhouette:.6f}"),
            ("seed", "42"),
            ("features", ", ".join(FEATURE_COLUMNS)),
        ],
        ["metric", "value"],
    )
    return predictions, profiles, evaluation, model, county_count, silhouette
