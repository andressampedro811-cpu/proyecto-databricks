# Databricks notebook source
# MAGIC %md
# MAGIC # 3.Nb_Oro_Comercial · Oro del producto Comercial (métricas de negocio)
# MAGIC
# MAGIC **Qué hace:** recalcula completas las cuatro tablas de oro desde plata con funciones de ventana. Como cada ejecución reemplaza la tabla entera (`CREATE OR REPLACE TABLE … AS SELECT`), el notebook es idempotente.
# MAGIC
# MAGIC **Qué lee:** `<catalogo>.plata.ventas` y `<catalogo>.plata.clientes`.
# MAGIC
# MAGIC **Qué escribe:** `oro.ventas_diarias`, `oro.ventas_por_ciudad`, `oro.ranking_productos` y `oro.clientes_top` (columnas en PascalCase y con `COMMENT`).

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo")
PV = f"{CATALOGO}.plata.ventas"
PC = f"{CATALOGO}.plata.clientes"

def comentar(tabla, comentario_tabla, comentarios_columnas):
    """Documenta la tabla y cada columna (un CTAS no permite declarar COMMENT)."""
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{comentario_tabla}'")
    for col, txt in comentarios_columnas.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {col} COMMENT '{txt}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ventas_diarias · acumulado con `SUM(...) OVER (ORDER BY Fecha)`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.ventas_diarias
COMMENT 'Ventas por día con ticket promedio y monto acumulado'
AS
SELECT Fecha, Ventas, Unidades, MontoTotal, TicketPromedio,
       SUM(MontoTotal) OVER (ORDER BY Fecha) AS MontoAcumulado
FROM (
  SELECT CAST(FechaVenta AS DATE) AS Fecha,
         COUNT(*)                 AS Ventas,
         SUM(Cantidad)            AS Unidades,
         SUM(Monto)               AS MontoTotal,
         ROUND(AVG(Monto), 2)     AS TicketPromedio
  FROM {PV}
  GROUP BY CAST(FechaVenta AS DATE)
)
""")
comentar(f"{CATALOGO}.oro.ventas_diarias", "Ventas por día con ticket promedio y monto acumulado", {
    "Fecha": "Día de las ventas", "Ventas": "Número de ventas del día", "Unidades": "Unidades vendidas en el día",
    "MontoTotal": "Monto total vendido en el día", "TicketPromedio": "Monto promedio por venta",
    "MontoAcumulado": "Monto acumulado desde el primer día hasta este día"})
display(spark.table(f"{CATALOGO}.oro.ventas_diarias").orderBy("Fecha"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ventas_por_ciudad · participación con `SUM(...) OVER ()`
# MAGIC
# MAGIC La ciudad es la del cliente **en la fecha de la venta** (ya viene así desde plata).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.ventas_por_ciudad
COMMENT 'Monto vendido por ciudad del cliente y su participación'
AS
SELECT Ciudad, Ventas, Monto,
       ROUND(Monto * 100.0 / SUM(Monto) OVER (), 2) AS ParticipacionPct
FROM (
  SELECT Ciudad, COUNT(*) AS Ventas, SUM(Monto) AS Monto
  FROM {PV}
  GROUP BY Ciudad
)
""")
comentar(f"{CATALOGO}.oro.ventas_por_ciudad", "Monto vendido por ciudad del cliente y su participación", {
    "Ciudad": "Ciudad del cliente en la fecha de la venta", "Ventas": "Número de ventas de la ciudad",
    "Monto": "Monto total vendido en la ciudad", "ParticipacionPct": "Porcentaje del monto total que aporta la ciudad"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.ventas_por_ciudad ORDER BY Monto DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ranking_productos · puesto con `DENSE_RANK() OVER (ORDER BY Monto DESC)`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.ranking_productos
COMMENT 'Unidades y monto por producto con su puesto'
AS
SELECT ProductoId, NombreProducto, Unidades, Monto,
       DENSE_RANK() OVER (ORDER BY Monto DESC) AS Puesto
FROM (
  SELECT ProductoId,
         MAX_BY(NombreProducto, FechaVenta) AS NombreProducto,
         SUM(Cantidad) AS Unidades,
         SUM(Monto)    AS Monto
  FROM {PV}
  GROUP BY ProductoId
)
""")
comentar(f"{CATALOGO}.oro.ranking_productos", "Unidades y monto por producto con su puesto", {
    "ProductoId": "Identificador del producto", "NombreProducto": "Nombre más reciente del producto en las ventas",
    "Unidades": "Unidades vendidas", "Monto": "Monto total vendido", "Puesto": "Puesto por monto (1 = el que más vendió)"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.ranking_productos ORDER BY Puesto"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.clientes_top · puesto dentro de su ciudad con `ROW_NUMBER() OVER (PARTITION BY Ciudad ORDER BY Monto DESC)`
# MAGIC
# MAGIC Por cliente **vigente** (su ciudad y nombre actuales).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOGO}.oro.clientes_top
COMMENT 'Compras y monto por cliente vigente y su puesto dentro de su ciudad'
AS
SELECT ClienteId, Nombre, Ciudad, Compras, Monto,
       ROW_NUMBER() OVER (PARTITION BY Ciudad ORDER BY Monto DESC) AS PuestoEnCiudad
FROM (
  SELECT c.ClienteId, c.Nombre, c.Ciudad, COUNT(*) AS Compras, SUM(v.Monto) AS Monto
  FROM {PV} v
  JOIN {PC} c ON c.ClienteId = v.ClienteId AND c.EsActual = true
  GROUP BY c.ClienteId, c.Nombre, c.Ciudad
)
""")
comentar(f"{CATALOGO}.oro.clientes_top", "Compras y monto por cliente vigente y su puesto dentro de su ciudad", {
    "ClienteId": "Identificador del cliente", "Nombre": "Nombre vigente del cliente", "Ciudad": "Ciudad vigente del cliente",
    "Compras": "Número de compras del cliente", "Monto": "Monto total comprado",
    "PuestoEnCiudad": "Puesto por monto dentro de su ciudad (1 = el que más compró)"})
display(spark.sql(f"SELECT * FROM {CATALOGO}.oro.clientes_top ORDER BY Ciudad, PuestoEnCiudad"))
