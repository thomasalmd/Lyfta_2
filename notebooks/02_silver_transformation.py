# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Transformation
# MAGIC
# MAGIC **Couche Silver** de la Medallion Architecture.
# MAGIC
# MAGIC Ce notebook transforme les donnees brutes de Bronze en un dataset
# MAGIC nettoye, enrichi et pret pour l'analyse.
# MAGIC
# MAGIC **Table produite :**
# MAGIC - `silver.sets` : series nettoyees et enrichies
# MAGIC
# MAGIC **Transformations appliquees :**
# MAGIC 1. Parsing des dates et durees
# MAGIC 2. Normalisation des noms d'exercices
# MAGIC 3. Jointure avec le referentiel muscle_group
# MAGIC 4. Calcul du volume (weight * reps)
# MAGIC 5. Estimation du 1RM (formule Epley)
# MAGIC 6. Derivation de la semaine ISO et du session_id
# MAGIC 7. Flag is_work_set (exclusion des warmup)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    date_format,
    concat,
    lit,
    md5,
    trim,
    regexp_replace,
    lower,
    when,
    round as spark_round,
    weekofyear,
    year,
    coalesce,
    split,
    element_at,
    expr,
)
from pyspark.sql.types import DoubleType, IntegerType

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

BRONZE_DB = "bronze"
SILVER_DB = "silver"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lecture des tables Bronze

# COMMAND ----------

df_bronze = spark.table(f"{BRONZE_DB}.sets")
df_exercise_ref = spark.table(f"{BRONZE_DB}.exercise_ref")

print(f"Bronze sets : {df_bronze.count()} lignes")
print(f"Exercise ref : {df_exercise_ref.count()} exercices")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Parsing et typage

# COMMAND ----------

df_parsed = (
    df_bronze
    # Parsing de la date ISO8601
    .withColumn("date", to_timestamp(col("date_raw"), "yyyy-MM-dd HH:mm:ss"))
    # Date seule (pour regroupements par jour)
    .withColumn("date_only", to_date(col("date")))
    # Duration : extraction des heures, minutes, secondes vers un nombre de secondes
    .withColumn(
        "duration_seconds",
        when(
            col("duration_raw").isNotNull() & (col("duration_raw") != ""),
            (
                element_at(split(col("duration_raw"), ":"), 1).cast(IntegerType()) * 3600
                + element_at(split(col("duration_raw"), ":"), 2).cast(IntegerType()) * 60
                + element_at(split(col("duration_raw"), ":"), 3).cast(IntegerType())
            ),
        ).otherwise(lit(None).cast(IntegerType())),
    )
    # Duration en minutes (plus lisible pour l'analyse)
    .withColumn(
        "duration_minutes",
        spark_round(col("duration_seconds") / 60.0, 1),
    )
    # Nettoyage set_type
    .withColumn("set_type", trim(col("set_type")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Normalisation des noms d'exercices
# MAGIC
# MAGIC Reproduit la logique de `utils.normalize_exercise_name()` en Spark SQL :
# MAGIC - Suppression des espaces multiples
# MAGIC - Trim
# MAGIC
# MAGIC Note : la correction d'encodage Latin-1/UTF-8 est geree en amont
# MAGIC lors de l'ingestion CSV par Spark (encoding auto-detect).

# COMMAND ----------

df_normalized = (
    df_parsed
    # Suppression des espaces multiples
    .withColumn("exercise", trim(regexp_replace(col("exercise"), r"\s+", " ")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Jointure avec le referentiel muscle_group
# MAGIC
# MAGIC Jointure insensible a la casse via `lower()`.

# COMMAND ----------

# Preparer la cle de jointure en minuscules
df_ref_lower = df_exercise_ref.select(
    lower(col("exercise")).alias("exercise_lower"),
    col("muscle_group"),
)

df_with_muscle = (
    df_normalized
    .withColumn("exercise_lower", lower(col("exercise")))
    .join(df_ref_lower, on="exercise_lower", how="left")
    .drop("exercise_lower")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Colonnes derivees

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5a. Semaine ISO (format YYYY-WXX)

# COMMAND ----------

df_enriched = (
    df_with_muscle
    # Semaine ISO au format "YYYY-WXX"
    .withColumn(
        "week",
        concat(
            year(col("date_only")).cast("string"),
            lit("-W"),
            date_format(col("date_only"), "ww"),
        ),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5b. Session ID
# MAGIC
# MAGIC Identifiant unique de seance = hash(title + date_only).
# MAGIC Permet de grouper les exercices d'une meme seance.

# COMMAND ----------

df_enriched = df_enriched.withColumn(
    "session_id",
    md5(concat(coalesce(col("title"), lit("")), lit("_"), col("date_only").cast("string"))),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5c. is_work_set (boolean)
# MAGIC
# MAGIC True pour NORMAL_SET et TOP_SET, False pour WARMUP_SET.

# COMMAND ----------

df_enriched = df_enriched.withColumn(
    "is_work_set",
    when(col("set_type") == "WARMUP_SET", lit(False)).otherwise(lit(True)),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5d. Volume = weight * reps

# COMMAND ----------

df_enriched = df_enriched.withColumn(
    "volume",
    when(
        col("weight").isNotNull() & col("reps").isNotNull(),
        spark_round(col("weight") * col("reps"), 2),
    ).otherwise(lit(None).cast(DoubleType())),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5e. 1RM estime (formule Epley)
# MAGIC
# MAGIC ```
# MAGIC 1RM = weight * (1 + reps / 30)
# MAGIC ```
# MAGIC - Si reps == 1 : 1RM = weight
# MAGIC - Si weight <= 0 ou reps <= 0 : NULL

# COMMAND ----------

df_enriched = df_enriched.withColumn(
    "estimated_1rm",
    when(
        (col("weight") > 0) & (col("reps") > 0),
        when(
            col("reps") == 1,
            col("weight"),
        ).otherwise(
            spark_round(col("weight") * (1 + col("reps") / 30.0), 2),
        ),
    ).otherwise(lit(None).cast(DoubleType())),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Selection des colonnes finales

# COMMAND ----------

df_silver = df_enriched.select(
    # Identifiants
    col("set_id"),
    col("session_id"),
    # Contexte seance
    col("title"),
    col("date"),
    col("date_only"),
    col("week"),
    col("duration_seconds"),
    col("duration_minutes"),
    # Exercice
    col("exercise"),
    col("muscle_group"),
    # Mesures
    col("weight"),
    col("reps"),
    col("set_type"),
    col("is_work_set"),
    col("time"),
    # Colonnes derivees
    col("volume"),
    col("estimated_1rm"),
    # Metadonnees
    col("ingestion_date"),
    col("source_file"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Ecriture dans la table Delta `silver.sets`

# COMMAND ----------

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER_DB}.sets")
)

row_count = spark.table(f"{SILVER_DB}.sets").count()
print(f"Table {SILVER_DB}.sets ecrite avec {row_count} lignes.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Controles qualite

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8a. Distribution des set_type

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT set_type, is_work_set, COUNT(*) as count
        FROM {SILVER_DB}.sets
        GROUP BY set_type, is_work_set
        ORDER BY count DESC
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8b. Exercices sans muscle_group (a ajouter au referentiel)

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT DISTINCT exercise
        FROM {SILVER_DB}.sets
        WHERE muscle_group IS NULL
        ORDER BY exercise
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8c. Statistiques generales

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            COUNT(*) as total_sets,
            COUNT(DISTINCT session_id) as total_sessions,
            COUNT(DISTINCT exercise) as total_exercises,
            MIN(date_only) as first_date,
            MAX(date_only) as last_date,
            SUM(CASE WHEN volume IS NOT NULL THEN volume ELSE 0 END) as total_volume_kg
        FROM {SILVER_DB}.sets
        WHERE is_work_set = true
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resume Silver
# MAGIC
# MAGIC | Colonne | Type | Description |
# MAGIC |---------|------|-------------|
# MAGIC | set_id | LONG | Identifiant unique du set |
# MAGIC | session_id | STRING | Hash MD5 (title + date_only) |
# MAGIC | title | STRING | Programme (push, pull, legs...) |
# MAGIC | date | TIMESTAMP | Date et heure de la seance |
# MAGIC | date_only | DATE | Date seule |
# MAGIC | week | STRING | Semaine ISO (YYYY-WXX) |
# MAGIC | duration_seconds | INT | Duree de la seance en secondes |
# MAGIC | duration_minutes | DOUBLE | Duree en minutes |
# MAGIC | exercise | STRING | Nom normalise de l'exercice |
# MAGIC | muscle_group | STRING | Groupe musculaire (depuis referentiel) |
# MAGIC | weight | DOUBLE | Poids en kg |
# MAGIC | reps | INT | Nombre de repetitions |
# MAGIC | set_type | STRING | WARMUP_SET / NORMAL_SET / TOP_SET |
# MAGIC | is_work_set | BOOLEAN | True si NORMAL_SET ou TOP_SET |
# MAGIC | time | STRING | Temps (cardio/isometrique) |
# MAGIC | volume | DOUBLE | weight * reps |
# MAGIC | estimated_1rm | DOUBLE | 1RM Epley : weight * (1 + reps/30) |
# MAGIC | ingestion_date | TIMESTAMP | Date d'ingestion Bronze |
# MAGIC | source_file | STRING | Fichier source |
