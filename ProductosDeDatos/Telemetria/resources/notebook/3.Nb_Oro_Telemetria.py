# Databricks notebook source
# MAGIC %md
# MAGIC # 3.Nb_Oro_Telemetria · Oro del producto Telemetría
# MAGIC
# MAGIC **Qué hace:** recalcula completas, desde plata, las tres tablas de oro con funciones de ventana (`CREATE OR REPLACE TABLE … AS SELECT`, idempotente).
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.plata.lecturas`.
# MAGIC
# MAGIC **Qué escribe:** `oro.ultima_lectura_dispositivo` (`ROW_NUMBER` + `QUALIFY`) · `oro.tendencia_lecturas` (`LAG` y media móvil con `ROWS BETWEEN 3 PRECEDING AND CURRENT ROW`) · `oro.resumen_10_minutos` (`GROUP BY` con `window(…, '10 minutes')`). Columnas en PascalCase con `COMMENT`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
PL = f"{CATALOGO}.plata.lecturas"

def comentar(tabla, comentario_tabla, comentarios_columnas):
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{comentario_tabla}'")
    for col, txt in comentarios_columnas.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {col} COMMENT '{txt}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ultima_lectura_dispositivo · la lectura más reciente de cada sensor

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.ultima_lectura_dispositivo
COMMENT 'Última lectura de cada sensor'
AS
SELECT DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico
FROM {PL}
QUALIFY ROW_NUMBER() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC) = 1
""")
comentar(f"{CATALOGO}.oro.ultima_lectura_dispositivo", "Última lectura de cada sensor", {
    "DispositivoId": "Sensor", "FechaLectura": "Fecha y hora de su lectura más reciente",
    "Temperatura": "Temperatura de esa lectura (°C)", "Humedad": "Humedad de esa lectura (%)",
    "EstadoTermico": "Alerta si la temperatura supera 30 °C; si no, Normal"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.ultima_lectura_dispositivo ORDER BY DispositivoId"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.tendencia_lecturas · temperatura anterior, cambio y media móvil de las últimas 4 lecturas

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.tendencia_lecturas
COMMENT 'Por lectura: temperatura anterior, cambio y media móvil de las últimas 4 lecturas del sensor'
AS
SELECT LecturaId, DispositivoId, FechaLectura, Temperatura,
       LAG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura) AS TemperaturaAnterior,
       ROUND(Temperatura - LAG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura), 2) AS CambioTemperatura,
       ROUND(AVG(Temperatura) OVER (PARTITION BY DispositivoId ORDER BY FechaLectura
                                    ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 2) AS MediaMovil4
FROM {PL}
""")
comentar(f"{CATALOGO}.oro.tendencia_lecturas", "Por lectura: temperatura anterior, cambio y media móvil de las últimas 4 lecturas del sensor", {
    "LecturaId": "Identificador de la lectura", "DispositivoId": "Sensor", "FechaLectura": "Fecha y hora de la lectura",
    "Temperatura": "Temperatura de la lectura (°C)", "TemperaturaAnterior": "Temperatura de la lectura anterior del mismo sensor (NULL en la primera)",
    "CambioTemperatura": "Temperatura menos TemperaturaAnterior",
    "MediaMovil4": "Promedio de la temperatura de las últimas 4 lecturas del sensor (incluida la actual)"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.tendencia_lecturas ORDER BY DispositivoId, FechaLectura LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.resumen_10_minutos · por sensor y bloque de 10 minutos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.resumen_10_minutos
COMMENT 'Resumen por sensor y bloque de 10 minutos'
AS
SELECT DispositivoId,
       window.start AS InicioBloque,
       window.end   AS FinBloque,
       COUNT(*)                       AS Lecturas,
       ROUND(AVG(Temperatura), 2)     AS TemperaturaPromedio,
       MAX(Temperatura)               AS TemperaturaMaxima,
       COUNT_IF(EstadoTermico = 'Alerta') AS LecturasEnAlerta
FROM {PL}
GROUP BY DispositivoId, window(FechaLectura, '10 minutes')
""")
comentar(f"{CATALOGO}.oro.resumen_10_minutos", "Resumen por sensor y bloque de 10 minutos", {
    "DispositivoId": "Sensor", "InicioBloque": "Inicio del bloque de 10 minutos", "FinBloque": "Fin del bloque de 10 minutos",
    "Lecturas": "Número de lecturas en el bloque", "TemperaturaPromedio": "Temperatura promedio del bloque (°C)",
    "TemperaturaMaxima": "Temperatura máxima del bloque (°C)", "LecturasEnAlerta": "Lecturas del bloque con temperatura mayor a 30 °C"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.resumen_10_minutos ORDER BY DispositivoId, InicioBloque"))
