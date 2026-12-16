from common import session, SILVER

# Jointure personnes x logements sur SERIALNO (meme menage).
# person et housing partagent la clef Kafka SERIALNO (meme partition) : jointure locale.
spark = session("join_pums")
spark.sparkContext.setLogLevel("WARN")

person = spark.read.parquet(SILVER + "/pums_person")
housing = spark.read.parquet(SILVER + "/pums_housing").drop("state", "ingested_at", "record_id")

joined = person.join(housing, "serialno")
joined.write.mode("overwrite").parquet(SILVER + "/pums_joined")

print("personnes :", person.count(), "| logements :", housing.count(),
      "| jointure :", joined.count())
spark.stop()
