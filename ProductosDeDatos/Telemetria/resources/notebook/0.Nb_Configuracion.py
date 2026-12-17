# Databricks notebook source
# MAGIC %md
# MAGIC # 0.Nb_Configuracion · Producto Telemetría (real time)
# MAGIC
# MAGIC **Qué hace:** prepara el producto de datos *Telemetría*: catálogo, schemas (`landing`, `bronce`, `plata`, `oro`), el volumen de llegada de archivos, el volumen de checkpoints y la tabla de plata con esquema explícito.
# MAGIC
# MAGIC **Qué lee:** nada (solo el parámetro `catalogo`).
# MAGIC
# MAGIC **Qué escribe:** catálogo `telemetria` · volúmenes `telemetria.landing.eventos` y `telemetria.bronce.checkpoints` · tabla `plata.lecturas`.
# MAGIC
# MAGIC Es **idempotente** (`IF NOT EXISTS`).

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
print("Catálogo:", CATALOGO)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Catálogo, schemas y volúmenes

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO} COMMENT 'Producto de datos Telemetría (real time): lecturas de sensores'")
for schema, comentario in [
    ("landing", "Zona de llegada de archivos CSV (volumen)"),
    ("bronce", "Dato como llega, con columnas de control"),
    ("plata", "Lecturas limpias, únicas y válidas"),
    ("oro", "Métricas por sensor con funciones de ventana"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.landing.eventos COMMENT 'Llegada de archivos lecturas_NNN.csv (dispara el job)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronce.checkpoints COMMENT 'Checkpoints de Structured Streaming: hasta dónde leyó cada stream'")

display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.landing"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronce"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Plata: esquema explícito
# MAGIC
# MAGIC PascalCase, tipos y `COMMENT` en cada columna. El *schema enforcement* de Delta rechaza cualquier escritura que no coincida.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.plata.lecturas (
  LecturaId      STRING    COMMENT 'Identificador único de la lectura (lectura_id)',
  DispositivoId  STRING    COMMENT 'Sensor que midió, en minúscula y sin espacios (sensor-01 a sensor-04)',
  FechaLectura   TIMESTAMP COMMENT 'Fecha y hora de la lectura',
  Temperatura    DOUBLE    COMMENT 'Temperatura en grados Celsius; válida entre -40 y 80',
  Humedad        DOUBLE    COMMENT 'Humedad relativa en porcentaje',
  EstadoTermico  STRING    COMMENT 'Alerta si la temperatura supera 30 °C; si no, Normal',
  ArchivoOrigen  STRING    COMMENT 'Archivo de bronce del que salió la lectura'
)
COMMENT 'Lecturas de sensores únicas y válidas'
""")

display(spark.sql(f"DESCRIBE TABLE {CATALOGO}.plata.lecturas"))
