# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Descriptive
# MAGIC
# MAGIC **Couche Gold** — Tables analytiques descriptives.
# MAGIC
# MAGIC Ce notebook construit les tables pre-agregees qui alimentent Power BI.
# MAGIC Toute la logique metier est ici : **aucun calcul complexe cote Power BI**.
# MAGIC
# MAGIC **Tables produites :**
# MAGIC 1. `gold.exercise_stats` — Metriques agregees par exercice
# MAGIC 2. `gold.session_stats` — Metriques agregees par seance
# MAGIC 3. `gold.exercise_sessions` — Progression exercice x seance (serie temporelle)
# MAGIC 4. `gold.pr_records` — Records personnels (meilleur 1RM par exercice)
# MAGIC 5. `gold.exercise_ranking` — Classement dynamique par frequence 🆕

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum as spark_sum,
    max as spark_max,
    min as spark_min,
    avg,
    first,
    round as spark_round,
    row_number,
    dense_rank,
    collect_set,
    concat_ws,
    struct,
    lit,
    current_timestamp,
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

SILVER_DB = "silver"
GOLD_DB = "gold"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lecture de la table Silver

# COMMAND ----------

df_silver = spark.table(f"{SILVER_DB}.sets")

# Filtre work sets : exclut les warmup pour toutes les tables Gold
df_work = df_silver.filter(col("is_work_set") == True)  # noqa: E712

# Sous-ensemble avec poids et reps valides (pour metriques de charge)
df_valid = df_work.filter(col("weight").isNotNull() & col("reps").isNotNull() & (col("weight") > 0))

print(f"Silver total : {df_silver.count()}")
print(f"Work sets : {df_work.count()}")
print(f"Valid (weight+reps) : {df_valid.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. `gold.exercise_stats`
# MAGIC
# MAGIC **1 ligne par exercice.** Metriques globales sur toute la periode.
# MAGIC
# MAGIC Equivalent Spark de `compute_exercise_stats()` dans metrics.py.

# COMMAND ----------

# Pour le 1RM : on prend le max de estimated_1rm deja calcule en Silver
# Pour le best_set_volume : max(volume) parmi tous les sets

df_exercise_stats = (
    df_valid
    .groupBy("exercise")
    .agg(
        # Volume total cumule
        spark_round(spark_sum("volume"), 2).alias("total_volume"),
        # Reps totales
        spark_sum("reps").alias("total_reps"),
        # Poids max
        spark_max("weight").alias("max_weight"),
        # Meilleur volume d'un set unique
        spark_max("volume").alias("best_set_volume"),
        # 1RM estime max (Epley)
        spark_round(spark_max("estimated_1rm"), 2).alias("estimated_1rm"),
        # Poids moyen
        spark_round(avg("weight"), 2).alias("average_weight"),
        # Nombre de seances distinctes
        countDistinct("date_only").alias("session_count"),
        # Premiere et derniere seance
        spark_min("date_only").alias("first_date"),
        spark_max("date_only").alias("last_date"),
        # Muscle group (premier non-null)
        first("muscle_group", ignorenulls=True).alias("muscle_group"),
    )
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_exercise_stats.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.exercise_stats")
)

print(f"gold.exercise_stats : {df_exercise_stats.count()} exercices")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.exercise_stats ORDER BY total_volume DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. `gold.session_stats`
# MAGIC
# MAGIC **1 ligne par seance.** Identifiee par session_id (hash title + date_only).
# MAGIC
# MAGIC Equivalent Spark de `compute_session_stats()`.

# COMMAND ----------

df_session_stats = (
    df_work
    .groupBy("session_id", "date_only", "title")
    .agg(
        # Date/heure de la seance (premiere entree)
        spark_min("date").alias("date"),
        # Duree en minutes
        first("duration_minutes", ignorenulls=True).alias("duration_minutes"),
        # Volume total
        spark_round(spark_sum("volume"), 2).alias("total_volume"),
        # Reps totales
        spark_sum("reps").alias("total_reps"),
        # Nombre d'exercices
        countDistinct("exercise").alias("exercise_count"),
        # Groupes musculaires presents
        concat_ws(", ", collect_set("muscle_group")).alias("muscle_groups"),
    )
    .orderBy(col("date_only").desc())
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_session_stats.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.session_stats")
)

print(f"gold.session_stats : {df_session_stats.count()} seances")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.session_stats ORDER BY date_only DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. `gold.exercise_sessions`
# MAGIC
# MAGIC **1 ligne par exercice par seance (date_only).**
# MAGIC Serie temporelle de progression pour chaque exercice.
# MAGIC
# MAGIC Equivalent Spark de `compute_exercise_progression()`.

# COMMAND ----------

df_exercise_sessions = (
    df_valid
    .groupBy("exercise", "date_only", "muscle_group")
    .agg(
        spark_round(spark_sum("volume"), 2).alias("total_volume"),
        spark_sum("reps").alias("total_reps"),
        spark_max("weight").alias("max_weight"),
        spark_round(avg("weight"), 2).alias("avg_weight"),
        spark_round(spark_max("estimated_1rm"), 2).alias("best_1rm"),
        count("*").alias("set_count"),
    )
    .orderBy("exercise", "date_only")
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_exercise_sessions.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.exercise_sessions")
)

print(f"gold.exercise_sessions : {df_exercise_sessions.count()} lignes")

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT * FROM {GOLD_DB}.exercise_sessions
        WHERE exercise = 'Bench Press'
        ORDER BY date_only DESC
        LIMIT 10
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. `gold.pr_records`
# MAGIC
# MAGIC **1 ligne par exercice.** Record personnel base sur le 1RM estime max.
# MAGIC
# MAGIC Equivalent Spark de `compute_pr_records()`.

# COMMAND ----------

# Window : pour chaque exercice, classe les sets par 1RM decroissant
w_pr = Window.partitionBy("exercise").orderBy(col("estimated_1rm").desc())

df_pr_records = (
    df_valid
    .filter(col("estimated_1rm").isNotNull())
    .withColumn("rn", row_number().over(w_pr))
    .filter(col("rn") == 1)
    .select(
        col("exercise"),
        col("muscle_group"),
        col("weight").alias("pr_weight"),
        col("reps").alias("pr_reps"),
        col("date_only").alias("pr_date"),
        col("estimated_1rm").alias("pr_estimated_1rm"),
    )
    .orderBy(col("pr_estimated_1rm").desc())
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_pr_records.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.pr_records")
)

print(f"gold.pr_records : {df_pr_records.count()} records")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.pr_records ORDER BY pr_estimated_1rm DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. `gold.exercise_ranking` 🆕
# MAGIC
# MAGIC **Classement dynamique des exercices par frequence.**
# MAGIC
# MAGIC Tri principal : nombre de seances ou l'exercice a ete realise.
# MAGIC Tri secondaire : nombre total de sets.
# MAGIC
# MAGIC **Cette table remplace toute logique de tri cote Power BI.**

# COMMAND ----------

df_exercise_ranking = (
    df_work
    .groupBy("exercise")
    .agg(
        first("muscle_group", ignorenulls=True).alias("muscle_group"),
        # Nombre de seances distinctes
        countDistinct("date_only").alias("total_sessions"),
        # Nombre total de sets (work sets uniquement)
        count("*").alias("total_sets"),
        # Volume total cumule
        spark_round(spark_sum("volume"), 2).alias("total_volume"),
        # Derniere seance
        spark_max("date_only").alias("last_performed"),
    )
)

# Classement par frequence decroissante
w_rank = Window.orderBy(col("total_sessions").desc(), col("total_sets").desc())

df_exercise_ranking = (
    df_exercise_ranking
    .withColumn("rank_by_frequency", dense_rank().over(w_rank))
    .orderBy("rank_by_frequency")
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_exercise_ranking.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.exercise_ranking")
)

print(f"gold.exercise_ranking : {df_exercise_ranking.count()} exercices classes")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.exercise_ranking ORDER BY rank_by_frequency LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Resume des tables Gold descriptives
# MAGIC
# MAGIC | Table | Granularite | Colonnes cles | Usage Power BI |
# MAGIC |-------|-------------|---------------|----------------|
# MAGIC | `gold.exercise_stats` | 1 / exercice | total_volume, estimated_1rm, session_count | Page detail exercice |
# MAGIC | `gold.session_stats` | 1 / seance | total_volume, exercise_count, duration | Vue d'ensemble |
# MAGIC | `gold.exercise_sessions` | 1 / exercice / seance | total_volume, max_weight, best_1rm | Courbes progression |
# MAGIC | `gold.pr_records` | 1 / exercice | pr_weight, pr_reps, pr_estimated_1rm | Page records |
# MAGIC | `gold.exercise_ranking` | 1 / exercice | rank_by_frequency, total_sessions | Tri des exercices |
# MAGIC
# MAGIC **Toute la logique metier est dans ces tables.** Power BI se contente
# MAGIC de filtrer et afficher.
