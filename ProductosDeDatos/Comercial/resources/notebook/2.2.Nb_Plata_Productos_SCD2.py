# Databricks notebook source
# MAGIC %md
# MAGIC # 2.2.Nb_Plata_Productos_SCD2 · Plata de productos con historial (SCD tipo 2)
# MAGIC
# MAGIC **Qué hace:** limpia los productos de bronce, descarta precios inválidos, quita duplicados y guarda el historial de cambios (precio, nombre, categoría y marca).
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.bronce.productos` (y la marca de agua `<catalogo>.plata.control_procesamiento`).
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.plata.productos` (SCD2) y registra cada archivo procesado.
# MAGIC
# MAGIC **Reglas:** `trim` · `initcap` en nombre, categoría y marca · `precio` a `DECIMAL(12,2)` · se descartan filas sin `producto_id` o con precio ≤ 0 · dentro de un archivo gana la `fecha_actualizacion` más reciente.
# MAGIC
# MAGIC **Marca (día 6):** la columna `marca` llega desde el día 6. Antes de ese día bronce no la tiene y plata la guarda en NULL; cuando aparece con dato, es un cambio y crea una versión nueva.
# MAGIC
# MAGIC **Idempotencia:** solo procesa archivos pendientes, en orden.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
DESTINO = f"{CATALOGO}.plata.productos"
CONTROL = f"{CATALOGO}.plata.control_procesamiento"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Archivos de bronce pendientes

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT _archivo
    FROM {CATALOGO}.bronce.productos
    WHERE _archivo NOT IN (SELECT Archivo FROM {CONTROL} WHERE Tabla = 'productos')
    ORDER BY _archivo
""").collect()]
print("Archivos pendientes:", pendientes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Procesar cada archivo, en orden

# COMMAND ----------

COMPARA = ("NOT (a.Nombre <=> s.Nombre AND a.Categoria <=> s.Categoria "
           "AND a.Precio <=> s.Precio AND a.Marca <=> s.Marca)")

for archivo in pendientes:
    bronce = spark.table(f"{CATALOGO}.bronce.productos").where(F.col("_archivo") == archivo)
    # Antes del día 6 la columna marca no existe en bronce
    marca = (F.nullif(F.initcap(F.trim("marca")), F.lit(""))
             if "marca" in bronce.columns else F.lit(None).cast("string"))

    limpio = bronce.select(
        F.trim("producto_id").alias("ProductoId"),
        F.initcap(F.trim("nombre")).alias("Nombre"),
        F.initcap(F.trim("categoria")).alias("Categoria"),
        F.trim("precio").cast("decimal(12,2)").alias("Precio"),
        marca.alias("Marca"),
        F.to_timestamp(F.trim("fecha_actualizacion")).alias("FechaInicio"),
        F.col("_archivo").alias("ArchivoOrigen"),
    )
    validas = limpio.where(
        F.col("ProductoId").isNotNull() & (F.col("ProductoId") != "")
        & F.col("Precio").isNotNull() & (F.col("Precio") > 0)
    )
    ventana = Window.partitionBy("ProductoId").orderBy(F.col("FechaInicio").desc())
    unicas = validas.withColumn("_n", F.row_number().over(ventana)).where("_n = 1").drop("_n")
    unicas.createOrReplaceTempView("src_productos")

    leidas, validas_n, unicas_n = limpio.count(), validas.count(), unicas.count()

    spark.sql(f"""
        MERGE INTO {DESTINO} AS t
        USING (
          SELECT s.ProductoId AS ClaveMerge, s.* FROM src_productos s
          UNION ALL
          SELECT CAST(NULL AS STRING) AS ClaveMerge, s.*
          FROM src_productos s
          JOIN {DESTINO} a ON a.ProductoId = s.ProductoId AND a.EsActual = true
          WHERE {COMPARA}
        ) AS u
        ON t.ProductoId = u.ClaveMerge AND t.EsActual = true
        WHEN MATCHED AND NOT (t.Nombre <=> u.Nombre AND t.Categoria <=> u.Categoria
                              AND t.Precio <=> u.Precio AND t.Marca <=> u.Marca)
          THEN UPDATE SET t.FechaFin = u.FechaInicio, t.EsActual = false
        WHEN NOT MATCHED THEN INSERT
          (ProductoId, Nombre, Categoria, Precio, Marca, FechaInicio, FechaFin, EsActual, ArchivoOrigen)
          VALUES (u.ProductoId, u.Nombre, u.Categoria, u.Precio, u.Marca, u.FechaInicio, NULL, true, u.ArchivoOrigen)
    """)

    spark.sql(f"INSERT INTO {CONTROL} VALUES ('productos', '{archivo}', current_timestamp())")
    print(f"{archivo}: leídas={leidas} · descartadas (sin id o precio<=0)={leidas - validas_n} · "
          f"duplicadas en el archivo={validas_n - unicas_n} · procesadas={unicas_n}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Resultado

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS Versiones, COUNT_IF(EsActual) AS Vigentes, COUNT(DISTINCT ProductoId) AS Productos
    FROM {DESTINO}
"""))
display(spark.sql(f"SELECT * FROM {DESTINO} ORDER BY ProductoId, FechaInicio"))
