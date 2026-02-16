# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Orchestrator
# MAGIC
# MAGIC **Pipeline principal** qui chaine les notebooks de la Medallion Architecture.
# MAGIC
# MAGIC ```
# MAGIC  01_bronze_ingestion
# MAGIC         │
# MAGIC         ▼
# MAGIC  02_silver_transformation
# MAGIC         │
# MAGIC         ▼
# MAGIC  03_gold_descriptive
# MAGIC         │
# MAGIC    ┌────┴────┐
# MAGIC    ▼         ▼
# MAGIC  04_gold    05_gold
# MAGIC  predictive mobile
# MAGIC ```
# MAGIC
# MAGIC **Execution :**
# MAGIC - Peut etre lance manuellement ou via un job schedule Databricks
# MAGIC - Chaque notebook est autonome et idempotent
# MAGIC - Les notebooks Gold (04 et 05) sont independants et peuvent tourner en parallele
# MAGIC
# MAGIC **Parametres :**
# MAGIC - `raw_csv_path` : chemin DBFS du fichier CSV brut
# MAGIC - `exercise_mapping_path` : chemin DBFS du fichier JSON de mapping

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parametres

# COMMAND ----------

# Valeurs par defaut (ecrasables via widgets Databricks)
try:
    dbutils.widgets.text("raw_csv_path", "/FileStore/lyfta/raw_data.csv", "Chemin CSV brut")  # noqa: F821
    dbutils.widgets.text("exercise_mapping_path", "/FileStore/lyfta/exercise_mapping.json", "Chemin mapping JSON")  # noqa: F821
except Exception:
    pass  # Execution locale sans dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execution sequentielle du pipeline

# COMMAND ----------

import time

NOTEBOOK_BASE_PATH = "./notebooks" if "dbutils" not in dir() else "."

# Liste ordonnee des notebooks a executer
pipeline = [
    {"name": "01_bronze_ingestion", "timeout": 300},
    {"name": "02_silver_transformation", "timeout": 300},
    {"name": "03_gold_descriptive", "timeout": 600},
    {"name": "04_gold_predictive", "timeout": 900},
    {"name": "05_gold_mobile", "timeout": 600},
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Execution

# COMMAND ----------

results = {}

for step in pipeline:
    notebook_name = step["name"]
    timeout_seconds = step["timeout"]

    print(f"\n{'='*60}")
    print(f"  ETAPE : {notebook_name}")
    print(f"{'='*60}")

    start_time = time.time()

    try:
        # dbutils.notebook.run() execute un notebook enfant
        # et retourne son resultat (string)
        result = dbutils.notebook.run(  # noqa: F821
            f"{NOTEBOOK_BASE_PATH}/{notebook_name}",
            timeout_seconds=timeout_seconds,
        )
        elapsed = round(time.time() - start_time, 1)
        results[notebook_name] = {
            "status": "SUCCESS",
            "duration_s": elapsed,
            "result": result,
        }
        print(f"  ✓ {notebook_name} termine en {elapsed}s")

    except Exception as e:
        elapsed = round(time.time() - start_time, 1)
        results[notebook_name] = {
            "status": "FAILED",
            "duration_s": elapsed,
            "error": str(e),
        }
        print(f"  ✗ {notebook_name} ECHOUE apres {elapsed}s")
        print(f"    Erreur : {e}")

        # Arreter le pipeline si Bronze ou Silver echoue
        # (les couches Gold n'ont pas de sens sans donnees)
        if notebook_name in ("01_bronze_ingestion", "02_silver_transformation"):
            print(f"\n  PIPELINE ARRETE : {notebook_name} est critique.")
            break
        else:
            # Pour les notebooks Gold, on continue (les autres sont independants)
            print(f"  Pipeline continue malgre l'echec de {notebook_name}.")
            continue

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resume du pipeline

# COMMAND ----------

print("\n" + "=" * 60)
print("  RESUME DU PIPELINE")
print("=" * 60)

total_duration = 0
all_success = True

for name, info in results.items():
    status_icon = "✓" if info["status"] == "SUCCESS" else "✗"
    print(f"  {status_icon} {name:40s} {info['status']:10s} ({info['duration_s']}s)")
    total_duration += info["duration_s"]
    if info["status"] != "SUCCESS":
        all_success = False

print(f"\n  Duree totale : {round(total_duration, 1)}s")
print(f"  Statut global : {'SUCCESS' if all_success else 'PARTIAL FAILURE'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification finale : inventaire des tables

# COMMAND ----------

for db in ["bronze", "silver", "gold"]:
    print(f"\n--- {db.upper()} ---")
    try:
        tables = spark.sql(f"SHOW TABLES IN {db}").collect()  # noqa: F821
        for t in tables:
            table_name = t.tableName
            row_count = spark.sql(f"SELECT COUNT(*) FROM {db}.{table_name}").collect()[0][0]  # noqa: F821
            print(f"  {db}.{table_name:30s} {row_count:>8,} lignes")
    except Exception as e:
        print(f"  Erreur : {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema relationnel des tables
# MAGIC
# MAGIC ```
# MAGIC ┌──────────────────┐
# MAGIC │   BRONZE         │
# MAGIC │                  │
# MAGIC │  bronze.sets ────┼──► Donnees brutes CSV
# MAGIC │  bronze.         │
# MAGIC │   exercise_ref ──┼──► Referentiel mapping
# MAGIC └────────┬─────────┘
# MAGIC          │
# MAGIC ┌────────▼─────────┐
# MAGIC │   SILVER         │
# MAGIC │                  │
# MAGIC │  silver.sets ────┼──► Nettoye + enrichi + volume + 1RM
# MAGIC └────────┬─────────┘
# MAGIC          │
# MAGIC ┌────────▼─────────────────────────────────────────┐
# MAGIC │   GOLD                                           │
# MAGIC │                                                  │
# MAGIC │  Descriptif :                                    │
# MAGIC │    gold.exercise_stats     (1/exercice)          │
# MAGIC │    gold.session_stats      (1/seance)            │
# MAGIC │    gold.exercise_sessions  (1/exercice/seance)   │
# MAGIC │    gold.pr_records         (1/exercice)          │
# MAGIC │    gold.exercise_ranking   (1/exercice + rang)   │
# MAGIC │                                                  │
# MAGIC │  Predictif :                                     │
# MAGIC │    gold.predictions        (N/exercice, append)  │
# MAGIC │    gold.prediction_log     (N/run, append)       │
# MAGIC │                                                  │
# MAGIC │  Mobile UX :                                     │
# MAGIC │    gold.mobile_dashboard   (1/metrique/periode)  │
# MAGIC │    gold.session_summary    (1/seance)            │
# MAGIC │    gold.trends             (1/exercice)          │
# MAGIC └─────────────────────────────────────────────────-┘
# MAGIC ```
