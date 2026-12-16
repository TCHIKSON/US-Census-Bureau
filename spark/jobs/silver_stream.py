import sys
from pyspark.sql import functions as F
from common import session, ENVELOPE, texte, nombre, BOOTSTRAP, SILVER, CHECKPOINTS, SOURCES

# Usage : silver_stream.py <person|housing> [stream|batch]
source = sys.argv[1]
mode = sys.argv[2] if len(sys.argv) > 2 else "stream"
topic, colonnes = SOURCES[source]

spark = session("silver_" + source)
spark.sparkContext.setLogLevel("WARN")

lecteur = (spark.readStream if mode == "stream" else spark.read).format("kafka") \
    .option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", topic)
if mode == "stream":
    lecteur = lecteur.option("startingOffsets", "latest")
else:
    lecteur = lecteur.option("startingOffsets", "earliest").option("endingOffsets", "latest")

msg = (lecteur.load()
       .select(F.from_json(F.col("value").cast("string"), ENVELOPE).alias("m")).select("m.*")
       .where("event_type = 'record'"))

cols = [F.col("record_id"), F.to_timestamp("ingested_at").alias("ingested_at")]
for nom, (cle, typ) in colonnes.items():
    cols.append((nombre(cle) if typ == "num" else texte(cle)).alias(nom))
silver = msg.select(*cols)

out = SILVER + "/pums_" + source
if mode == "stream":
    requete = (silver.withWatermark("ingested_at", "1 hour").dropDuplicates(["record_id"])
               .writeStream.format("parquet").option("path", out)
               .option("checkpointLocation", CHECKPOINTS + "/pums_" + source)
               .outputMode("append").start())
    requete.awaitTermination()
else:
    silver.dropDuplicates(["record_id"]).write.mode("overwrite").parquet(out)
    print(source, "->", spark.read.parquet(out).count(), "lignes ecrites dans", out)
    spark.stop()
