"""Carga idempotente de los Parquet de NYC (enero a septiembre 2026) en Postgres.

Simula la base transaccional (OLTP). Usa overwrite + truncate: se puede
re-ejecutar sin duplicar filas.
"""
import os
from pyspark.sql import SparkSession

PG_URL = os.environ.get("PG_URL", "jdbc:postgresql://localhost:5433/taxis")
PG_USER = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("cargar_viajes")
    .config("spark.driver.memory", "2g")
    .config("spark.jars", "postgresql-42.7.4.jar")
    .getOrCreate()
)

archivos = [f"data/yellow_tripdata_2026-{m:02d}.parquet" for m in range(1, 10)]
df = spark.read.parquet(*archivos)
print("Filas a cargar:", df.count())

(
    df.write.format("jdbc")
    .option("url", PG_URL)
    .option("dbtable", "viajes")
    .option("user", PG_USER)
    .option("password", PG_PASSWORD)
    .option("driver", "org.postgresql.Driver")
    .option("batchsize", 10000)
    .option("truncate", "true")
    .mode("overwrite")
    .save()
)

spark.stop()
