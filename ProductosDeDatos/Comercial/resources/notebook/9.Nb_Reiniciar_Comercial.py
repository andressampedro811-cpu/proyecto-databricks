# Databricks notebook source
# MAGIC %md
# MAGIC # 9.Nb_Reiniciar_Comercial · Reiniciar el laboratorio
# MAGIC
# MAGIC **Qué hace:** borra datos del producto Comercial para volver a empezar. **No** se ejecuta dentro del job.
# MAGIC
# MAGIC **Parámetros (widgets):**
# MAGIC * `alcance`: `oro` (solo oro) · `plata` (plata + oro y su marca de agua) · `todo` (bronce + plata + oro; después hay que volver a cargar los archivos).
# MAGIC * `confirmar`: debe ser `SI` para borrar algo.
# MAGIC
# MAGIC **Qué escribe:** vacía o elimina tablas de `<catalogo>.bronce|plata|oro`. No borra los archivos del volumen de llegada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata", "todo"], "Alcance")
dbutils.widgets.dropdown("confirmar", "NO", ["NO", "SI"], "Confirmar")
CATALOGO = dbutils.widgets.get("catalogo")
ALCANCE = dbutils.widgets.get("alcance")
CONFIRMAR = dbutils.widgets.get("confirmar")
print(f"Catálogo={CATALOGO} · alcance={ALCANCE} · confirmar={CONFIRMAR}")

# COMMAND ----------

if CONFIRMAR != "SI":
    print("No se borró nada. Cambia el widget «confirmar» a SI para continuar.")
else:
    # Oro: se recalcula completo, basta borrarlo
    for t in ["ventas_diarias", "ventas_por_ciudad", "ranking_productos", "clientes_top"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOGO}.oro.{t}")

    if ALCANCE in ("plata", "todo"):
        # Plata: se vacía (se conserva el esquema) y se borra la marca de agua
        for t in ["clientes", "productos", "ventas"]:
            spark.sql(f"DELETE FROM {CATALOGO}.plata.{t}")
        spark.sql(f"DELETE FROM {CATALOGO}.plata.control_procesamiento")

    if ALCANCE == "todo":
        # Bronce: al borrar la tabla, COPY INTO olvida los archivos ya cargados
        for t in ["clientes", "productos", "ventas"]:
            spark.sql(f"DROP TABLE IF EXISTS {CATALOGO}.bronce.{t}")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {CATALOGO}.bronce.{t}")
    print("Listo. Alcance reiniciado:", ALCANCE)
