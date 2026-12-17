# Databricks notebook source
# MAGIC %md
# MAGIC # 1.Nb_Bronce_Telemetria · Bronce del producto Telemetría (real time)
# MAGIC
# MAGIC **Qué hace:** lee el volumen de llegada como un *stream* de archivos CSV, con esquema explícito (`StructType`), y escribe cada lectura en `bronce.lecturas` tal como llega (todo como texto) más dos columnas de control: `_archivo` y `_fecha_ingesta`.
# MAGIC
# MAGIC **Qué lee:** `/Volumes/<catalogo>/landing/eventos/` (archivos `lecturas_NNN.csv`).
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.bronce.lecturas` y el checkpoint en `/Volumes/<catalogo>/bronce/checkpoints/bronce_lecturas`.
# MAGIC
# MAGIC **Trigger:** `availableNow=True` procesa los archivos nuevos y termina (es el único trigger continuo que admite serverless; `processingTime` falla con `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`).
# MAGIC
# MAGIC **Idempotencia:** el checkpoint recuerda qué archivos ya leyó; aunque el job corra muchas veces, cada archivo entra una sola vez.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
ORIGEN = f"/Volumes/{CATALOGO}/landing/eventos/"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronce/checkpoints/bronce_lecturas"
DESTINO = f"{CATALOGO}.bronce.lecturas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Esquema explícito (todo texto: bronce guarda el dato como llega)

# COMMAND ----------

lecturas_schema = StructType([
    StructField("lectura_id", StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura", StringType(), nullable=True),
    StructField("temperatura", StringType(), nullable=True),
    StructField("humedad", StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream de archivos → bronce (availableNow)

# COMMAND ----------

(spark.readStream.format("csv")
    .option("header", "true")
    .schema(lecturas_schema)
    .load(ORIGEN)
    .withColumn("_archivo", F.col("_metadata.file_name"))
    .withColumn("_fecha_ingesta", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(DESTINO)
    .awaitTermination())

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS FilasEnBronce, COUNT(DISTINCT _archivo) AS Archivos, MAX(_archivo) AS UltimoArchivo
    FROM {DESTINO}
"""))
