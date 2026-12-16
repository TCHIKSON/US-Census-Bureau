from pyspark.sql import SparkSession

SparkSession.builder.appName("warmup").getOrCreate().stop()
print("warmup ok")
