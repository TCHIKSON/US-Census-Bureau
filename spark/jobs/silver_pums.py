import sys
from common import session, SILVER, lire_pums_hdfs

# Usage : silver_pums.py <person|housing>
# Lit les CSV PUMS depuis HDFS (pas Kafka : donnee historique statique), type et
# normalise les colonnes, ecrit la couche Silver.
source = sys.argv[1]
spark = session("silver_" + source)
spark.sparkContext.setLogLevel("WARN")

out = SILVER + "/pums_" + source
lire_pums_hdfs(spark, source).write.mode("overwrite").parquet(out)
print(source, "->", spark.read.parquet(out).count(), "lignes ecrites dans", out)
spark.stop()
