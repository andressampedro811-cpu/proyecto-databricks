# Databricks notebook source
# MAGIC %md
# MAGIC # 1.Nb_Bronce_Comercial · Bronce del producto Comercial
# MAGIC
# MAGIC **Qué hace:** carga con `COPY INTO` los archivos CSV de `clientes/`, `productos/` y `ventas/` del volumen de llegada a sus tablas de bronce, tal como llegan (todo como texto) y con dos columnas de control: `_archivo` y `_fecha_ingesta`.
# MAGIC
# MAGIC **Qué lee:** `/Volumes/<catalogo>/landing/archivos/{clientes,productos,ventas}/`
# MAGIC
# MAGIC **Qué escribe:** `<catalogo>.bronce.clientes`, `.productos` y `.ventas`.
# MAGIC
# MAGIC **Idempotencia:** `COPY INTO` recuerda qué archivos ya cargó; si se ejecuta dos veces sin archivos nuevos, la segunda ejecución no carga nada.
# MAGIC
# MAGIC **Schema evolution:** desde el día 6 los archivos de productos traen la columna `marca`; `mergeSchema` la agrega a bronce sin fallar (las filas anteriores quedan con `marca` en NULL).

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
VOLUMEN = f"/Volumes/{CATALOGO}/landing/archivos"

# COMMAND ----------

# MAGIC %md
# MAGIC ## COPY INTO por cada carpeta

# COMMAND ----------

total_archivos_cargados = 0
resumen = []

for tabla in ["clientes", "productos", "ventas"]:
    # No se cuentan filas antes: una tabla recién creada no tiene columnas y no se puede leer.
    # COPY INTO devuelve cuántas filas insertó en esta ejecución.
    resultado = spark.sql(f"""
        COPY INTO {CATALOGO}.bronce.{tabla}
        FROM (
          SELECT *, _metadata.file_name AS _archivo, current_timestamp() AS _fecha_ingesta
          FROM '{VOLUMEN}/{tabla}/'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """).collect()
    nuevas = resultado[0]["num_inserted_rows"] if resultado else 0

    # Ahora la tabla ya tiene columnas si se cargó al menos un archivo alguna vez
    try:
        total = spark.table(f"{CATALOGO}.bronce.{tabla}").count()
        archivos = spark.table(f"{CATALOGO}.bronce.{tabla}").select("_archivo").distinct().count()
    except Exception:
        total, archivos = 0, 0   # todavía no ha llegado ningún archivo a esta carpeta

    resumen.append((tabla, int(nuevas), int(total), int(archivos)))
    if nuevas > 0:
        total_archivos_cargados += 1

df = spark.createDataFrame(resumen, "Tabla string, FilasNuevasEstaEjecucion long, FilasEnBronce long, ArchivosEnBronce long")
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Punto extra · avisar a las tareas siguientes cuántas tablas recibieron datos nuevos
# MAGIC
# MAGIC Dentro de un job, `taskValues.set` publica un valor que otra tarea (por ejemplo una tarea *If/else*) puede leer para no ejecutar plata ni oro si no llegó nada. Fuera de un job no hace nada.

# COMMAND ----------

try:
    dbutils.jobs.taskValues.set(key="tablas_con_datos_nuevos", value=total_archivos_cargados)
except Exception as e:
    print("Fuera de un job (no se publica el valor):", str(e)[:80])
print("Tablas con datos nuevos en esta ejecución:", total_archivos_cargados)
