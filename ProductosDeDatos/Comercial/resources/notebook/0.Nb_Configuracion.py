# Databricks notebook source
# MAGIC %md
# MAGIC # 0.Nb_Configuracion · Producto Comercial (batch)
# MAGIC
# MAGIC **Qué hace:** prepara todo lo que necesita el producto de datos *Comercial*: catálogo, schemas (`landing`, `bronce`, `plata`, `oro`), el volumen de llegada de archivos, las carpetas `clientes/`, `productos/` y `ventas/`, y las tablas de plata con esquema explícito.
# MAGIC
# MAGIC **Qué lee:** nada (solo el parámetro `catalogo`).
# MAGIC
# MAGIC **Qué escribe:** catálogo `comercial` · schemas · volumen `comercial.landing.archivos` · tablas vacías de bronce · tablas de plata (`clientes`, `productos`, `ventas`) y la tabla de control `plata.control_procesamiento`.
# MAGIC
# MAGIC Es **idempotente**: todo usa `IF NOT EXISTS`, así que se puede ejecutar varias veces sin romper nada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
VOLUMEN = f"/Volumes/{CATALOGO}/landing/archivos"
print("Catálogo:", CATALOGO)
print("Volumen :", VOLUMEN)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Catálogo, schemas y volumen

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO} COMMENT 'Producto de datos Comercial (batch): clientes, productos y ventas'")
for schema, comentario in [
    ("landing", "Zona de llegada de archivos CSV (volumen)"),
    ("bronce", "Dato como llega, con columnas de control"),
    ("plata", "Dato limpio, sin duplicados, con historial SCD2"),
    ("oro", "Métricas de negocio"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.landing.archivos COMMENT 'Archivos CSV diarios: clientes, productos y ventas'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Carpetas de llegada dentro del volumen

# COMMAND ----------

for carpeta in ["clientes", "productos", "ventas"]:
    dbutils.fs.mkdirs(f"{VOLUMEN}/{carpeta}")
display(dbutils.fs.ls(VOLUMEN))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Bronce: tablas vacías sin esquema
# MAGIC
# MAGIC `COPY INTO` (notebook 1) las llena y, con `mergeSchema`, agrega las columnas del archivo. Así, cuando el día 6 llega la columna nueva `marca` en productos, bronce la incorpora sin fallar.

# COMMAND ----------

for tabla in ["clientes", "productos", "ventas"]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {CATALOGO}.bronce.{tabla}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Plata: esquema explícito (PascalCase, tipos y COMMENT en cada columna)
# MAGIC
# MAGIC Delta aplica *schema enforcement*: si una escritura no coincide con estos tipos, se rechaza.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.plata.clientes (
  ClienteId     STRING    COMMENT 'Llave del negocio del cliente (cliente_id)',
  Nombre        STRING    COMMENT 'Nombre del cliente, sin espacios extra y con formato Título',
  Email         STRING    COMMENT 'Correo en minúscula; NULL si no contiene @',
  Ciudad        STRING    COMMENT 'Ciudad del cliente en formato Título',
  Segmento      STRING    COMMENT 'Segmento comercial del cliente (Retail, Pyme, Corporativo...)',
  FechaInicio   TIMESTAMP COMMENT 'fecha_actualizacion de la fila que creó esta versión (SCD2)',
  FechaFin      TIMESTAMP COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual      BOOLEAN   COMMENT 'true solo en la versión vigente del cliente',
  ArchivoOrigen STRING    COMMENT 'Archivo de bronce que originó esta versión'
)
COMMENT 'Clientes con historial SCD tipo 2: una fila por versión del cliente'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.plata.productos (
  ProductoId    STRING        COMMENT 'Llave del negocio del producto (producto_id)',
  Nombre        STRING        COMMENT 'Nombre del producto en formato Título',
  Categoria     STRING        COMMENT 'Categoría del producto en formato Título',
  Precio        DECIMAL(12,2) COMMENT 'Precio de lista en esta versión; siempre mayor que cero',
  Marca         STRING        COMMENT 'Marca del producto (llega desde el día 6); NULL antes',
  FechaInicio   TIMESTAMP     COMMENT 'fecha_actualizacion de la fila que creó esta versión (SCD2)',
  FechaFin      TIMESTAMP     COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual      BOOLEAN       COMMENT 'true solo en la versión vigente del producto',
  ArchivoOrigen STRING        COMMENT 'Archivo de bronce que originó esta versión'
)
COMMENT 'Productos con historial SCD tipo 2: una fila por versión del producto'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.plata.ventas (
  VentaId        STRING        COMMENT 'Identificador único de la venta (venta_id)',
  FechaVenta     TIMESTAMP     COMMENT 'Fecha y hora de la venta',
  ClienteId      STRING        COMMENT 'Cliente que compró',
  ProductoId     STRING        COMMENT 'Producto vendido',
  Cantidad       INT           COMMENT 'Unidades vendidas; siempre mayor que cero',
  PrecioUnitario DECIMAL(12,2) COMMENT 'Precio del producto vigente en la fecha de la venta',
  Monto          DECIMAL(14,2) COMMENT 'Cantidad * PrecioUnitario',
  Ciudad         STRING        COMMENT 'Ciudad del cliente vigente en la fecha de la venta',
  NombreProducto STRING        COMMENT 'Nombre del producto vigente en la fecha de la venta',
  Categoria      STRING        COMMENT 'Categoría del producto vigente en la fecha de la venta',
  ArchivoOrigen  STRING        COMMENT 'Archivo de bronce del que salió la venta'
)
COMMENT 'Ventas limpias, sin duplicados, unidas con la versión vigente de cliente y producto'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Tabla de control (marca de agua)
# MAGIC
# MAGIC Plata solo procesa los archivos de bronce que **no** aparecen aquí. Así, aunque el job corra dos veces sin archivos nuevos, no cambia nada (idempotencia).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.plata.control_procesamiento (
  Tabla        STRING    COMMENT 'Tabla de plata que procesó el archivo (clientes, productos o ventas)',
  Archivo      STRING    COMMENT 'Nombre del archivo de bronce ya procesado',
  FechaProceso TIMESTAMP COMMENT 'Momento en que plata procesó el archivo'
)
COMMENT 'Marca de agua: archivos de bronce que plata ya procesó'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Verificación

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))
display(spark.sql(f"SHOW TABLES IN {CATALOGO}.plata"))
display(spark.sql(f"SHOW TABLES IN {CATALOGO}.bronce"))
