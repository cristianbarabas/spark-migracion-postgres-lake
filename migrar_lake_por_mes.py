"""Migracion Postgres -> lake en Parquet, particionado por mes (una conexion JDBC)."""
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import date_format, col

PG_URL = os.environ.get("PG_URL", "jdbc:postgresql://localhost:5433/taxis")
PG_USER = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("migrar_lake_por_mes")
    .config("spark.driver.memory", "2g")
    .config("spark.jars", "postgresql-42.7.4.jar")
    .getOrCreate()
)

inicio = time.perf_counter()

df = (
    spark.read.format("jdbc")
    .option("url", PG_URL)
    .option("dbtable", "viajes")
    .option("user", PG_USER)
    .option("password", PG_PASSWORD)
    .option("driver", "org.postgresql.Driver")
    .option("fetchsize", 10000)
    .load()
)

df = df.withColumn("mes", date_format(col("tpep_pickup_datetime"), "yyyy-MM"))
df.write.mode("overwrite").partitionBy("mes").parquet("lake/viajes_por_mes")

seg = time.perf_counter() - inicio
print(f"Migracion CON partitionBy: {seg:.1f} s ({seg/60:.1f} min)")

print("Filas en el lake por mes:", spark.read.parquet("lake/viajes_por_mes").count())
spark.stop()
