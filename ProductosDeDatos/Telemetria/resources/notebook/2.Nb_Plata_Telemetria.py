# Databricks notebook source
# MAGIC %md
# MAGIC # 2.Nb_Plata_Telemetria · Plata de telemetría
# MAGIC
# MAGIC **Qué hace:** lee `bronce.lecturas` como stream (`availableNow`, con su propio checkpoint) y, en cada micro-batch (`foreachBatch`), limpia, descarta lecturas inválidas, quita duplicados y hace `MERGE` contra `plata.lecturas`.
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.bronce.lecturas`.
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.plata.lecturas` (creada en el notebook 0 con esquema explícito: el *schema enforcement* de Delta rechaza cualquier escritura que no coincida) y el checkpoint `/Volumes/<catalogo>/bronce/checkpoints/plata_lecturas`.
# MAGIC
# MAGIC **Reglas:**
# MAGIC * `DispositivoId` en minúscula y sin espacios · `FechaLectura` a TIMESTAMP · `Temperatura` y `Humedad` a DOUBLE.
# MAGIC * Se descartan temperaturas vacías o fuera de −40 a 80 °C.
# MAGIC * Duplicados: dentro del micro-batch, una fila por `LecturaId`; contra la tabla, `MERGE … WHEN NOT MATCHED THEN INSERT` por `LecturaId` (una lectura reenviada en otro archivo no se duplica).
# MAGIC * `EstadoTermico` = `Alerta` si la temperatura pasa de 30 °C; si no, `Normal`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
ORIGEN = f"{CATALOGO}.bronce.lecturas"
DESTINO = f"{CATALOGO}.plata.lecturas"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronce/checkpoints/plata_lecturas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lógica de cada micro-batch

# COMMAND ----------

def procesar_lote(micro_df, batch_id):
    sesion = micro_df.sparkSession

    limpio = micro_df.select(
        F.trim("lectura_id").alias("LecturaId"),
        F.lower(F.regexp_replace("dispositivo_id", r"\s+", "")).alias("DispositivoId"),
        F.to_timestamp(F.trim("fecha_lectura")).alias("FechaLectura"),
        # try_cast: una temperatura vacía o rara da NULL en lugar de error (modo ANSI)
        F.expr("try_cast(trim(temperatura) AS DOUBLE)").alias("Temperatura"),
        F.expr("try_cast(trim(humedad) AS DOUBLE)").alias("Humedad"),
        F.col("_archivo").alias("ArchivoOrigen"),
    )
    validas = limpio.where(
        F.col("LecturaId").isNotNull() & (F.col("LecturaId") != "")
        & F.col("Temperatura").isNotNull()
        & F.col("Temperatura").between(-40, 80)
    )
    # Una fila por LecturaId dentro del micro-batch
    ventana = Window.partitionBy("LecturaId").orderBy(F.col("ArchivoOrigen"), F.col("FechaLectura"))
    unicas = (validas.withColumn("_n", F.row_number().over(ventana)).where("_n = 1").drop("_n")
              .withColumn("EstadoTermico", F.when(F.col("Temperatura") > 30, "Alerta").otherwise("Normal")))
    unicas.createOrReplaceTempView("src_lecturas")

    # Contra la tabla: solo se insertan las lecturas que aún no existen
    sesion.sql(f"""
        MERGE INTO {DESTINO} AS t
        USING src_lecturas AS s
        ON t.LecturaId = s.LecturaId
        WHEN NOT MATCHED THEN INSERT
          (LecturaId, DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico, ArchivoOrigen)
          VALUES (s.LecturaId, s.DispositivoId, s.FechaLectura, s.Temperatura, s.Humedad, s.EstadoTermico, s.ArchivoOrigen)
    """)
    print(f"Lote {batch_id}: leídas={limpio.count()} · válidas={validas.count()} · únicas en el lote={unicas.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream bronce → plata (availableNow)

# COMMAND ----------

(spark.readStream.table(ORIGEN)
    .writeStream
    .foreachBatch(procesar_lote)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS Lecturas,
           COUNT_IF(EstadoTermico = 'Alerta') AS EnAlerta,
           COUNT(DISTINCT DispositivoId) AS Sensores
    FROM {DESTINO}
"""))
display(spark.sql(f"SELECT DispositivoId, COUNT(*) AS Lecturas FROM {DESTINO} GROUP BY DispositivoId ORDER BY DispositivoId"))
