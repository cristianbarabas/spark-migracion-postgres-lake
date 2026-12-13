"""Misma consulta de enero sobre los dos lakes, cronometrada (3 intentos cada uno)."""
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("medir_enero")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)


def medir(nombre, df):
    for intento in range(1, 4):
        inicio = time.perf_counter()
        fila = df.agg(count("*").alias("viajes"), _sum("total_amount").alias("facturado")).collect()[0]
        seg = time.perf_counter() - inicio
        print(f"{nombre} | intento {intento} | {seg:.2f} s | viajes={fila['viajes']} | facturado={fila['facturado']:.2f}")


sin_particion = (
    spark.read.parquet("lake/viajes")
    .where((col("tpep_pickup_datetime") >= "2026-01-01") & (col("tpep_pickup_datetime") < "2026-02-01"))
)

por_mes = (
    spark.read.parquet("lake/viajes_por_mes")
    .where(col("mes") == "2026-01")
)

medir("SIN partitionBy", sin_particion)
medir("CON partitionBy", por_mes)

spark.stop()
