# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3.Nb_Plata_Ventas · Plata de ventas
# MAGIC
# MAGIC **Qué hace:** limpia las ventas de bronce y une cada una con la **versión vigente en la fecha de la venta** de su cliente y de su producto (así usa el precio y la ciudad que tenían ese día, no los de hoy). Calcula `Monto = Cantidad * PrecioUnitario` y las inserta sin duplicar.
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.bronce.ventas`, `<catalogo>.plata.clientes` y `<catalogo>.plata.productos` (por eso se ejecuta **después** de 2.1 y 2.2).
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.plata.ventas` y registra cada archivo procesado.
# MAGIC
# MAGIC **Reglas:** `trim` · `fecha_venta` a TIMESTAMP · `cantidad` a INT · se descartan cantidad ≤ 0 y ventas cuyo cliente o producto no existan en plata en la fecha de la venta · una venta que ya está en plata no se vuelve a insertar (`MERGE … WHEN NOT MATCHED`).
# MAGIC
# MAGIC **Vigencia:** `FechaInicio <= FechaVenta AND (FechaFin IS NULL OR FechaVenta < FechaFin)`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
DESTINO = f"{CATALOGO}.plata.ventas"
CONTROL = f"{CATALOGO}.plata.control_procesamiento"

# COMMAND ----------

pendientes = [r["_archivo"] for r in spark.sql(f"""
    SELECT DISTINCT _archivo
    FROM {CATALOGO}.bronce.ventas
    WHERE _archivo NOT IN (SELECT Archivo FROM {CONTROL} WHERE Tabla = 'ventas')
    ORDER BY _archivo
""").collect()]
print("Archivos pendientes:", pendientes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Procesar cada archivo, en orden

# COMMAND ----------

for archivo in pendientes:
    bronce = spark.table(f"{CATALOGO}.bronce.ventas").where(F.col("_archivo") == archivo)

    limpio = bronce.select(
        F.trim("venta_id").alias("VentaId"),
        F.to_timestamp(F.trim("fecha_venta")).alias("FechaVenta"),
        F.trim("cliente_id").alias("ClienteId"),
        F.trim("producto_id").alias("ProductoId"),
        F.trim("cantidad").cast("int").alias("Cantidad"),
        F.col("_archivo").alias("ArchivoOrigen"),
    )
    validas = limpio.where(
        F.col("VentaId").isNotNull() & (F.col("VentaId") != "")
        & F.col("Cantidad").isNotNull() & (F.col("Cantidad") > 0)
    )
    validas.createOrReplaceTempView("src_ventas")

    # Une con la versión vigente de cliente y producto EN LA FECHA DE LA VENTA
    enriquecidas = spark.sql(f"""
        SELECT v.VentaId, v.FechaVenta, v.ClienteId, v.ProductoId, v.Cantidad,
               p.Precio AS PrecioUnitario,
               CAST(v.Cantidad * p.Precio AS DECIMAL(14,2)) AS Monto,
               c.Ciudad, p.Nombre AS NombreProducto, p.Categoria, v.ArchivoOrigen
        FROM src_ventas v
        JOIN {CATALOGO}.plata.clientes c
          ON c.ClienteId = v.ClienteId AND c.FechaInicio <= v.FechaVenta
         AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
        JOIN {CATALOGO}.plata.productos p
          ON p.ProductoId = v.ProductoId AND p.FechaInicio <= v.FechaVenta
         AND (p.FechaFin IS NULL OR v.FechaVenta < p.FechaFin)
    """)
    # Una fila por venta dentro del archivo
    ventana = Window.partitionBy("VentaId").orderBy(F.col("FechaVenta").desc())
    unicas = enriquecidas.withColumn("_n", F.row_number().over(ventana)).where("_n = 1").drop("_n")
    unicas.createOrReplaceTempView("src_ventas_plata")

    leidas, validas_n, enriq_n = limpio.count(), validas.count(), unicas.count()
    antes = spark.table(DESTINO).count()

    spark.sql(f"""
        MERGE INTO {DESTINO} AS t
        USING src_ventas_plata AS s
        ON t.VentaId = s.VentaId
        WHEN NOT MATCHED THEN INSERT
          (VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto,
           Ciudad, NombreProducto, Categoria, ArchivoOrigen)
          VALUES (s.VentaId, s.FechaVenta, s.ClienteId, s.ProductoId, s.Cantidad, s.PrecioUnitario, s.Monto,
                  s.Ciudad, s.NombreProducto, s.Categoria, s.ArchivoOrigen)
    """)

    insertadas = spark.table(DESTINO).count() - antes
    spark.sql(f"INSERT INTO {CONTROL} VALUES ('ventas', '{archivo}', current_timestamp())")
    print(f"{archivo}: leídas={leidas} · descartadas (cantidad inválida)={leidas - validas_n} · "
          f"sin cliente/producto vigente={validas_n - enriq_n} · reenviadas (ya estaban)={enriq_n - insertadas} · "
          f"insertadas={insertadas}")

# COMMAND ----------

display(spark.sql(f"""
    SELECT COUNT(*) AS Ventas, SUM(Monto) AS MontoTotal, COUNT(DISTINCT VentaId) AS VentasUnicas
    FROM {DESTINO}
"""))
