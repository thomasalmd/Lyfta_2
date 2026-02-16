# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Ingestion
# MAGIC
# MAGIC **Couche Bronze** de la Medallion Architecture.
# MAGIC
# MAGIC Ce notebook ingere les donnees brutes CSV exportees depuis l'application Lyfta
# MAGIC et les stocke dans des tables Delta avec un typage minimal.
# MAGIC
# MAGIC **Tables produites :**
# MAGIC - `bronze.sets` : toutes les series brutes (1 ligne = 1 set)
# MAGIC - `bronze.exercise_ref` : referentiel exercice -> groupe musculaire
# MAGIC
# MAGIC **Principes Bronze :**
# MAGIC - Aucune transformation metier
# MAGIC - Conservation de toutes les colonnes sources
# MAGIC - Ajout de metadonnees d'ingestion (ingestion_date, source_file)
# MAGIC - Schema enforce (typage explicite)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType,
)
from pyspark.sql.functions import (
    current_timestamp,
    input_file_name,
    lit,
    monotonically_increasing_id,
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parametres
# MAGIC
# MAGIC Chemins configurables via widgets Databricks ou variables.

# COMMAND ----------

# Chemin vers le(s) fichier(s) CSV source (DBFS ou volume Unity Catalog)
RAW_CSV_PATH = dbutils.widgets.get("raw_csv_path") if "dbutils" in dir() else "/FileStore/lyfta/raw_data.csv"  # noqa: F821

# Chemin vers le fichier JSON de mapping exercice -> muscle_group
EXERCISE_MAPPING_PATH = dbutils.widgets.get("exercise_mapping_path") if "dbutils" in dir() else "/FileStore/lyfta/exercise_mapping.json"  # noqa: F821

# Base de donnees cible
BRONZE_DB = "bronze"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creation de la base de donnees Bronze

# COMMAND ----------

spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ingestion de `bronze.sets`
# MAGIC
# MAGIC Schema CSV source :
# MAGIC ```
# MAGIC Title, Date, Duration, Exercise, Superset id, Weight, Reps, Distance, Time, Set Type
# MAGIC ```

# COMMAND ----------

# Schema explicite pour le CSV brut
RAW_SCHEMA = StructType([
    StructField("Title", StringType(), True),
    StructField("Date", StringType(), True),
    StructField("Duration", StringType(), True),
    StructField("Exercise", StringType(), True),
    StructField("Superset_id", StringType(), True),
    StructField("Weight", DoubleType(), True),
    StructField("Reps", IntegerType(), True),
    StructField("Distance", StringType(), True),
    StructField("Time", StringType(), True),
    StructField("Set_Type", StringType(), True),
])

# COMMAND ----------

# Lecture du CSV avec schema enforce
df_raw = (
    spark.read.format("csv")
    .option("header", "true")
    .option("quote", '"')
    .option("escape", '"')
    .schema(RAW_SCHEMA)
    .load(RAW_CSV_PATH)
)

print(f"Lignes lues depuis le CSV : {df_raw.count()}")
df_raw.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Renommage en snake_case et ajout de metadonnees

# COMMAND ----------

df_bronze_sets = (
    df_raw
    # Renommage des colonnes en snake_case (convention projet)
    .withColumnRenamed("Title", "title")
    .withColumnRenamed("Date", "date_raw")
    .withColumnRenamed("Duration", "duration_raw")
    .withColumnRenamed("Exercise", "exercise")
    .withColumnRenamed("Superset_id", "superset_id")
    .withColumnRenamed("Weight", "weight")
    .withColumnRenamed("Reps", "reps")
    .withColumnRenamed("Distance", "distance")
    .withColumnRenamed("Time", "time")
    .withColumnRenamed("Set_Type", "set_type")
    # Metadonnees d'ingestion
    .withColumn("ingestion_date", current_timestamp())
    .withColumn("source_file", input_file_name())
    .withColumn("set_id", monotonically_increasing_id())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ecriture dans la table Delta `bronze.sets`
# MAGIC
# MAGIC Mode `overwrite` pour un rechargement complet.
# MAGIC En production, on utiliserait `MERGE` pour de l'incremental.

# COMMAND ----------

(
    df_bronze_sets.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_DB}.sets")
)

print(f"Table {BRONZE_DB}.sets ecrite avec {df_bronze_sets.count()} lignes.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verification

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {BRONZE_DB}.sets LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Ingestion du referentiel exercices : `bronze.exercise_ref`
# MAGIC
# MAGIC Le fichier JSON contient un mapping `{exercise_name: muscle_group}`.

# COMMAND ----------

import json

# Lecture du JSON (petit fichier -> collect sur le driver)
if "dbutils" in dir():
    # Databricks : lecture depuis DBFS
    raw_json = dbutils.fs.head(EXERCISE_MAPPING_PATH, 100000)  # noqa: F821
    mapping = json.loads(raw_json)
else:
    # Execution locale (tests)
    with open(EXERCISE_MAPPING_PATH, encoding="utf-8") as f:
        mapping = json.load(f)

# Conversion en DataFrame Spark
exercise_rows = [{"exercise": k, "muscle_group": v} for k, v in mapping.items()]

df_exercise_ref = spark.createDataFrame(exercise_rows)
df_exercise_ref = df_exercise_ref.withColumn("ingestion_date", current_timestamp())

print(f"Referentiel : {df_exercise_ref.count()} exercices charges.")

# COMMAND ----------

(
    df_exercise_ref.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{BRONZE_DB}.exercise_ref")
)

print(f"Table {BRONZE_DB}.exercise_ref ecrite.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verification

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {BRONZE_DB}.exercise_ref LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resume de l'ingestion Bronze
# MAGIC
# MAGIC | Table | Description | Lignes |
# MAGIC |-------|-------------|--------|
# MAGIC | `bronze.sets` | Series brutes CSV | Voir ci-dessus |
# MAGIC | `bronze.exercise_ref` | Referentiel exercices | Voir ci-dessus |
# MAGIC
# MAGIC **Aucune logique metier appliquee.** Les donnees sont pretes pour la couche Silver.
