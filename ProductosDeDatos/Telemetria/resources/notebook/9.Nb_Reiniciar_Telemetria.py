# Databricks notebook source
# MAGIC %md
# MAGIC # 9.Nb_Reiniciar_Telemetria · Reiniciar el laboratorio
# MAGIC
# MAGIC **Qué hace:** borra datos del producto Telemetría para volver a empezar. **No** se ejecuta dentro del job.
# MAGIC
# MAGIC **Parámetros (widgets):**
# MAGIC * `alcance`: `oro` (solo oro) · `plata` (plata + oro; plata vuelve a leer todo bronce) · `todo` (bronce + plata + oro; los archivos del volumen se vuelven a leer desde cero).
# MAGIC * `confirmar`: debe ser `SI` para borrar algo.
# MAGIC
# MAGIC **Qué escribe:** vacía o elimina tablas y los checkpoints de `/Volumes/<catalogo>/bronce/checkpoints/`. No borra los archivos del volumen de llegada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata", "todo"], "Alcance")
dbutils.widgets.dropdown("confirmar", "NO", ["NO", "SI"], "Confirmar")
CATALOGO = dbutils.widgets.get("catalogo")
ALCANCE = dbutils.widgets.get("alcance")
CONFIRMAR = dbutils.widgets.get("confirmar")
CHK = f"/Volumes/{CATALOGO}/bronce/checkpoints"
print(f"Catálogo={CATALOGO} · alcance={ALCANCE} · confirmar={CONFIRMAR}")

# COMMAND ----------

if CONFIRMAR != "SI":
    print("No se borró nada. Cambia el widget «confirmar» a SI para continuar.")
else:
    for t in ["ultima_lectura_dispositivo", "tendencia_lecturas", "resumen_10_minutos"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOGO}.oro.{t}")

    if ALCANCE in ("plata", "todo"):
        spark.sql(f"DELETE FROM {CATALOGO}.plata.lecturas")
        dbutils.fs.rm(f"{CHK}/plata_lecturas", True)       # plata vuelve a leer todo bronce

    if ALCANCE == "todo":
        spark.sql(f"DROP TABLE IF EXISTS {CATALOGO}.bronce.lecturas")
        dbutils.fs.rm(f"{CHK}/bronce_lecturas", True)      # bronce vuelve a leer todos los archivos
    print("Listo. Alcance reiniciado:", ALCANCE)
