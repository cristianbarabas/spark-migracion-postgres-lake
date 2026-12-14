## English summary

Practice project: migrating 33.6 million NYC taxi trips from PostgreSQL (transactional database) to a Parquet data lake with PySpark, and measuring which optimizations actually pay off.

| Metric | Result |
|---|---|
| Storage (January) | 613 MB in Postgres → 83 MB in Parquet (~7x smaller) |
| Migration without / with monthly partitioning | 111 s / 145 s (+30%) |
| One-month query, unpartitioned → partitioned | 0.84 s → 0.10 s (~8x faster) |

- Partitioning slows the write down once but speeds up every read.
- The bottleneck is the single-connection JDBC read; next step is parallel JDBC reads.
- Idempotent load into Postgres (overwrite + truncate).
- Partitioning exposed invalid dates in the source (taximeter clock errors), kept raw and flagged for cleanup.

**Stack:** PySpark 3.5 · PostgreSQL 16 · Docker · Parquet · Ubuntu (WSL)

**Status:** done

*The full documentation and setup steps below are in Spanish.*

---

# Migración de una base transaccional a un data lake con PySpark

Proyecto de práctica: migrar 33,6 millones de viajes de taxi desde PostgreSQL (base transaccional) a un data lake en Parquet, y medir dónde está el beneficio real de cada optimización.

## Problema

Las consultas analíticas sobre la base transaccional compiten con la aplicación que la usa, y el almacenamiento en una base relacional es caro para datos históricos. El objetivo es mover los datos a un lake en Parquet y comprobar con números qué mejora y qué no.

## Arquitectura

```
Parquet NYC ──(carga idempotente)──> PostgreSQL 16 ──(JDBC, PySpark)──> lake/ (Parquet)
                                     "OLTP" (RDS)                       "S3"
```

- **PostgreSQL en Docker** simula la base transaccional (en producción, RDS).
- **`lake/`** simula el data lake (en producción, S3).
- El mismo código corre en Databricks cambiando la URL de la base y la ruta de salida.

## Resultados

Datos: yellow taxi NYC, enero a septiembre 2026 — **33.579.399 filas**. Entorno: `local[2]`, 2 GB de memoria de driver.

| Métrica | Resultado |
|---|---|
| Almacenamiento (enero) | 613 MB en Postgres → 83 MB en Parquet snappy (~7x menos) |
| Lake completo (9 meses) | 745 MB |
| Migración sin `partitionBy` | 111 s |
| Migración con `partitionBy` por mes | 145 s (+30%) |
| Consulta de un mes, sin particionar | 0,84 s |
| Consulta de un mes, particionado | 0,10 s (~8x más rápido) |

Con 2 meses cargados la mejora en la consulta era ~3x; con 9 meses, ~8x. **La ventaja crece con cada mes que se agrega**, porque la versión particionada sigue leyendo solo una carpeta.

## Aprendizajes

- **`partitionBy` no acelera la migración, la hace más lenta.** Spark ordena las filas por mes antes de escribir. Se paga una vez al escribir y se gana en cada lectura.
- **El cuello de botella de la migración es la lectura JDBC.** Sin opciones de partición, Spark lee la tabla con una sola conexión, una sola tarea y un solo núcleo.
- **`fetchsize` evita quedarse sin memoria.** Sin él, el driver de Postgres intenta traer la tabla entera de una vez.
- **La carga a Postgres es idempotente** (`overwrite` + `truncate`): si falla, se re-ejecuta sin duplicar datos.
- **El particionado expuso datos inválidos:** aparecieron carpetas `mes=2001-01`, `mes=2008-12`, `mes=2009-01`, etc. Son viajes reales con el reloj del taxímetro desconfigurado (algunos con duraciones de 19 horas para 2 millas). Se guardan tal cual en esta capa cruda y quedan como candidatos a limpieza en una capa posterior.

## Próximo paso

Leer Postgres con varias conexiones JDBC en paralelo (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) para atacar el cuello de botella de la migración.

## Cómo reproducirlo

Probado en Windows con Ubuntu en WSL. Todos los comandos se corren en la terminal de Ubuntu, dentro de la carpeta del proyecto.

### 1. Requisitos

- Ubuntu (nativo o WSL) con **Java 17**: `sudo apt install openjdk-17-jdk`
- **Docker** (Docker Desktop con integración WSL activada, o Docker Engine)
- **Python 3.12** (yo usé [uv](https://docs.astral.sh/uv/)). PySpark 3.5 no soporta Python 3.14.

### 2. Entorno de Python

```bash
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

### 3. Credenciales

```bash
export PG_USER=taxi
export PG_PASSWORD=elegí_una_password
```

Las usan tanto Docker como los scripts. Nunca van escritas en el código.

### 4. PostgreSQL en Docker

```bash
docker compose up -d
```

Levanta PostgreSQL 16 con la base `taxis` en `localhost:5433`, limitado a 3 GB de memoria.

### 5. Driver JDBC

```bash
wget https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
```

### 6. Datos

Descargar los Parquet de *Yellow Taxi Trip Records* de enero a septiembre 2026 desde [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) y guardarlos en `data/` con su nombre original (`yellow_tripdata_2026-01.parquet`, …). En WSL conviene copiarlos al disco de Linux: leer desde `/mnt/c` es mucho más lento.

### 7. Ejecutar en orden

```bash
python 01_cargar_viajes.py       # Parquet -> Postgres (simula la base transaccional)
python 02_migrar_lake.py         # Postgres -> lake sin particionar
python 03_migrar_lake_por_mes.py # Postgres -> lake particionado por mes
python 04_medir_enero.py         # misma consulta en los dos lakes
```

Verificación rápida en Postgres:

```bash
docker compose exec postgres psql -U $PG_USER -d taxis -c "SELECT count(*) FROM viajes;"
```

### Configuración de Spark

`local[2]` y `spark.driver.memory = 2g`, con `fetchsize = 10000` en la lectura JDBC y `batchsize = 10000` en la escritura. Con menos memoria o sin `fetchsize`, la migración se cae por memoria en WSL.

## Stack

PySpark 3.5 · PostgreSQL 16 · Docker · Parquet · Ubuntu (WSL)
