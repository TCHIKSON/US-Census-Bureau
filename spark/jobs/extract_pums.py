import glob
import zipfile
from pyspark.sql import SparkSession

# Extrait les CSV PUMS des ZIP (volume /data/raw, deposes par data-init) vers HDFS
# /datalake/bronze/pums/. Ecriture en flux (memoire constante) : marche aussi sur le
# PUMS national (2,2 Go zippe). Spark ne sait pas lire un CSV dans un ZIP, d'ou cette etape.
spark = SparkSession.builder.appName("extract_pums").getOrCreate()
hadoop = spark._jvm.org.apache.hadoop
fs = hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())

SOURCES = {
    "person": ("/data/raw/pums/*/*/csv_p*.zip", "psam_p"),
    "housing": ("/data/raw/pums/*/*/csv_h*.zip", "psam_h"),
}


def vers_hdfs(flux, chemin):
    sortie = fs.create(hadoop.fs.Path(chemin), True)
    try:
        while True:
            bloc = flux.read(1 << 20)
            if not bloc:
                break
            sortie.write(bytearray(bloc))
    finally:
        sortie.close()


for source, (motif, prefixe) in SOURCES.items():
    base = "/datalake/bronze/pums/" + source
    fs.delete(hadoop.fs.Path(base), True)
    n = 0
    for zip_path in sorted(glob.glob(motif)):
        with zipfile.ZipFile(zip_path) as z:
            for membre in z.namelist():
                nom = membre.lower()
                if nom.startswith(prefixe) and nom.endswith(".csv"):
                    with z.open(membre) as f:
                        vers_hdfs(f, base + "/" + membre.split("/")[-1])
                    n += 1
    print("extrait", source, ":", n, "CSV ->", base)

spark.stop()
