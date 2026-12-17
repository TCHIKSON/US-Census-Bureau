import glob
import zipfile
from pyspark.sql import SparkSession

# Charge les sources Census depuis /data/raw (deposees par data-init) vers HDFS Bronze,
# en flux (memoire constante). Remplace l'ingestion Kafka : les donnees sont statiques,
# un Data Lake batch suffit. Spark ne lit pas un CSV dans un ZIP, d'ou l'extraction.
spark = SparkSession.builder.appName("extract_sources").getOrCreate()
hadoop = spark._jvm.org.apache.hadoop
fs = hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())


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


def vider(base):
    fs.delete(hadoop.fs.Path(base), True)


def extraire_zip(motif, garder, base):
    vider(base)
    n = 0
    for zip_path in sorted(glob.glob(motif)):
        with zipfile.ZipFile(zip_path) as z:
            for membre in z.namelist():
                if garder(membre.lower()):
                    cible = base + "/" + membre.split("/")[-1]
                    if not cible.endswith(".csv"):
                        cible += ".csv"
                    with z.open(membre) as f:
                        vers_hdfs(f, cible)
                    n += 1
    return n


def copier_csv(motif, base):
    vider(base)
    n = 0
    for chemin in sorted(glob.glob(motif)):
        with open(chemin, "rb") as f:
            vers_hdfs(f, base + "/" + chemin.split("/")[-1])
        n += 1
    return n


print("pums person :", extraire_zip("/data/raw/pums/*/*/csv_p*.zip",
      lambda m: m.startswith("psam_p") and m.endswith(".csv"), "/datalake/bronze/pums/person"))
print("pums housing :", extraire_zip("/data/raw/pums/*/*/csv_h*.zip",
      lambda m: m.startswith("psam_h") and m.endswith(".csv"), "/datalake/bronze/pums/housing"))
print("popest :", copier_csv("/data/raw/popest/*.csv", "/datalake/bronze/popest"))
print("cbp :", extraire_zip("/data/raw/cbp/*.zip", lambda m: m.endswith(".txt"), "/datalake/bronze/cbp"))
print("acs :", copier_csv("/data/raw/acs/*.csv", "/datalake/bronze/acs"))

spark.stop()
