# Databricks notebook source
# MAGIC %md
# MAGIC # 2.1.Nb_Plata_Clientes_SCD2 · Plata de clientes con historial (SCD tipo 2)
# MAGIC
# MAGIC **Qué hace:** limpia los clientes de bronce, quita duplicados y guarda su historial: cada cambio en un atributo crea una versión nueva y cierra la anterior.
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.bronce.clientes` (y la marca de agua `<catalogo>.plata.control_procesamiento`).
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.plata.clientes` (SCD2) y registra en la tabla de control cada archivo procesado.
# MAGIC
# MAGIC **Reglas:** `trim` a todo · `initcap` en nombre, ciudad y segmento · email en minúscula (NULL si no tiene `@`) · se descartan filas sin `cliente_id` · dentro de un archivo gana la fila con la `fecha_actualizacion` más reciente.
# MAGIC
# MAGIC **Idempotencia:** solo procesa archivos de bronce que no estén en la tabla de control, **en orden** (el historial SCD2 depende del orden). Si no hay archivos pendientes, no cambia nada.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
DESTINO = f"{CATALOGO}.plata.clientes"
CONTROL = f"{CATALOGO}.plata.control_procesamiento"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Archivos de bronce pendientes (marca de agua)

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT _archivo
    FROM {CATALOGO}.bronce.clientes
    WHERE _archivo NOT IN (SELECT Archivo FROM {CONTROL} WHERE Tabla = 'clientes')
    ORDER BY _archivo
""").collect()]
print("Archivos pendientes:", pendientes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Procesar cada archivo, en orden: limpiar → quitar duplicados → MERGE SCD2

# COMMAND ----------

COMPARA = "NOT (a.Nombre <=> s.Nombre AND a.Email <=> s.Email AND a.Ciudad <=> s.Ciudad AND a.Segmento <=> s.Segmento)"

for archivo in pendientes:
    bronce = spark.table(f"{CATALOGO}.bronce.clientes").where(F.col("_archivo") == archivo)

    limpio = bronce.select(
        F.trim("cliente_id").alias("ClienteId"),
        F.initcap(F.trim("nombre")).alias("Nombre"),
        F.when(F.instr(F.lower(F.trim("email")), "@") > 0, F.lower(F.trim("email"))).alias("Email"),
        F.initcap(F.trim("ciudad")).alias("Ciudad"),
        F.initcap(F.trim("segmento")).alias("Segmento"),
        F.to_timestamp(F.trim("fecha_actualizacion")).alias("FechaInicio"),
        F.col("_archivo").alias("ArchivoOrigen"),
    )
    validas = limpio.where(F.col("ClienteId").isNotNull() & (F.col("ClienteId") != ""))
    # Un cliente por archivo: gana la fila con la fecha_actualizacion más reciente
    ventana = Window.partitionBy("ClienteId").orderBy(F.col("FechaInicio").desc())
    unicas = validas.withColumn("_n", F.row_number().over(ventana)).where("_n = 1").drop("_n")
    unicas.createOrReplaceTempView("src_clientes")

    leidas, validas_n, unicas_n = limpio.count(), validas.count(), unicas.count()

    spark.sql(f"""
        MERGE INTO {DESTINO} AS t
        USING (
          -- fila 1: cierra la versión vigente (o inserta si el cliente es nuevo)
          SELECT s.ClienteId AS ClaveMerge, s.* FROM src_clientes s
          UNION ALL
          -- fila 2 (llave NULL): inserta la versión nueva de los clientes que cambiaron
          SELECT CAST(NULL AS STRING) AS ClaveMerge, s.*
          FROM src_clientes s
          JOIN {DESTINO} a ON a.ClienteId = s.ClienteId AND a.EsActual = true
          WHERE {COMPARA}
        ) AS u
        ON t.ClienteId = u.ClaveMerge AND t.EsActual = true
        WHEN MATCHED AND NOT (t.Nombre <=> u.Nombre AND t.Email <=> u.Email
                              AND t.Ciudad <=> u.Ciudad AND t.Segmento <=> u.Segmento)
          THEN UPDATE SET t.FechaFin = u.FechaInicio, t.EsActual = false
        WHEN NOT MATCHED THEN INSERT
          (ClienteId, Nombre, Email, Ciudad, Segmento, FechaInicio, FechaFin, EsActual, ArchivoOrigen)
          VALUES (u.ClienteId, u.Nombre, u.Email, u.Ciudad, u.Segmento, u.FechaInicio, NULL, true, u.ArchivoOrigen)
    """)

    spark.sql(f"INSERT INTO {CONTROL} VALUES ('clientes', '{archivo}', current_timestamp())")
    print(f"{archivo}: leídas={leidas} · descartadas sin cliente_id={leidas - validas_n} · "
          f"duplicadas en el archivo={validas_n - unicas_n} · procesadas={unicas_n}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Resultado

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS Versiones, COUNT_IF(EsActual) AS Vigentes, COUNT(DISTINCT ClienteId) AS Clientes
    FROM {DESTINO}
"""))
display(spark.sql(f"SELECT * FROM {DESTINO} ORDER BY ClienteId, FechaInicio"))
