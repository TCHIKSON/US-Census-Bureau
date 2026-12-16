import json
from pyspark.sql import SparkSession, functions as F
from common import ENVELOPE, nombre, texte

# Test unitaire local (sans Kafka ni cluster) des transformations de la couche Silver.
spark = SparkSession.builder.master("local[2]").appName("test_silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

messages = [
    json.dumps({"event_type": "record", "record_id": "r1", "ingested_at": "2026-12-15T10:00:00Z",
                "data": {"SERIALNO": "A1", "STATE": "50", "AGEP": "40", "SEX": "1",
                         "WAGP": "50000", "PINCP": "52000", "POVPIP": "350"}}),
    json.dumps({"event_type": "record", "record_id": "r2", "ingested_at": "2026-12-15T10:00:01Z",
                "data": {"SERIALNO": "A2", "STATE": "50", "AGEP": "30", "SEX": "2",
                         "WAGP": "", "PINCP": "-666666666", "POVPIP": "80"}}),
]
df = spark.createDataFrame([(m,) for m in messages], "value string")
msg = df.select(F.from_json("value", ENVELOPE).alias("m")).select("m.*")
silver = msg.select(F.col("record_id"), texte("SERIALNO").alias("serialno"),
                    nombre("WAGP").alias("wage"), nombre("PINCP").alias("income"),
                    nombre("POVPIP").alias("poverty_ratio"))
rows = {r["record_id"]: r for r in silver.collect()}

assert rows["r1"]["serialno"] == "A1"
assert rows["r1"]["wage"] == 50000.0
assert rows["r1"]["poverty_ratio"] == 350.0
assert rows["r2"]["wage"] is None, "valeur vide -> null"
assert rows["r2"]["income"] is None, "-666666666 (indisponible) -> null"
print("test_silver OK : parsing enveloppe + normalisation vide/-666666666 -> null validee")
spark.stop()
