# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold Mobile UX
# MAGIC
# MAGIC **Couche Gold** — Tables optimisees pour l'affichage mobile Power BI.
# MAGIC
# MAGIC Ce notebook construit des tables denormalisees et pre-formatees
# MAGIC pour que Power BI mobile affiche les donnees sans aucun calcul.
# MAGIC
# MAGIC **Tables produites :**
# MAGIC - `gold.mobile_dashboard` — KPIs de l'ecran d'accueil
# MAGIC - `gold.session_summary` — Resume compact par seance
# MAGIC - `gold.trends` — Indicateurs de tendance par exercice
# MAGIC
# MAGIC **Principes UX mobile :**
# MAGIC 1. Lisibilite : valeurs pre-formatees, labels prets a afficher
# MAGIC 2. Hierarchie : KPIs critiques en premier, detail en second
# MAGIC 3. Compacite : 1 ligne = 1 information affichable directement
# MAGIC 4. Tendances : fleches et pourcentages pre-calcules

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
    last,
    round as spark_round,
    row_number,
    lag,
    lead,
    lit,
    when,
    concat,
    concat_ws,
    collect_set,
    datediff,
    current_date,
    current_timestamp,
    date_sub,
    coalesce,
    struct,
    expr,
)
from pyspark.sql.types import StringType

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

SILVER_DB = "silver"
GOLD_DB = "gold"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lecture des sources

# COMMAND ----------

df_silver = spark.table(f"{SILVER_DB}.sets")
df_session_stats = spark.table(f"{GOLD_DB}.session_stats")
df_exercise_stats = spark.table(f"{GOLD_DB}.exercise_stats")

# Dates de reference
# current_date() est la date du jour dans Spark
today = current_date()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. `gold.mobile_dashboard`
# MAGIC
# MAGIC **KPIs de l'ecran d'accueil mobile.**
# MAGIC
# MAGIC Chaque ligne = 1 metrique avec sa valeur, son label formate et sa tendance.
# MAGIC Power BI lit directement cette table et affiche les cartes KPI.
# MAGIC
# MAGIC Periodes : `last_7_days`, `last_30_days`, `all_time`

# COMMAND ----------

# Work sets avec volume
df_work = df_silver.filter(
    (col("is_work_set") == True) & col("volume").isNotNull()  # noqa: E712
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1a. KPIs derniers 7 jours

# COMMAND ----------

df_last_7d = df_work.filter(col("date_only") >= date_sub(today, 7))
df_prev_7d = df_work.filter(
    (col("date_only") >= date_sub(today, 14)) & (col("date_only") < date_sub(today, 7))
)

# Calcul des metriques pour les 7 derniers jours
sessions_7d = df_last_7d.select("session_id").distinct().count()
volume_7d = df_last_7d.agg(spark_round(spark_sum("volume"), 0)).collect()[0][0] or 0
exercises_7d = df_last_7d.select("exercise").distinct().count()

# Calcul des metriques pour les 7 jours precedents (tendance)
sessions_prev_7d = df_prev_7d.select("session_id").distinct().count()
volume_prev_7d = df_prev_7d.agg(spark_round(spark_sum("volume"), 0)).collect()[0][0] or 0

# Tendance
def calc_trend(current, previous):
    """Retourne (direction, pourcentage)."""
    if previous == 0:
        return ("stable", 0.0)
    pct = round((current - previous) / previous * 100, 1)
    if pct > 5:
        return ("up", pct)
    elif pct < -5:
        return ("down", pct)
    return ("stable", pct)

sessions_trend = calc_trend(sessions_7d, sessions_prev_7d)
volume_trend = calc_trend(volume_7d, volume_prev_7d)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1b. KPIs derniers 30 jours

# COMMAND ----------

df_last_30d = df_work.filter(col("date_only") >= date_sub(today, 30))
df_prev_30d = df_work.filter(
    (col("date_only") >= date_sub(today, 60)) & (col("date_only") < date_sub(today, 30))
)

sessions_30d = df_last_30d.select("session_id").distinct().count()
volume_30d = df_last_30d.agg(spark_round(spark_sum("volume"), 0)).collect()[0][0] or 0

sessions_prev_30d = df_prev_30d.select("session_id").distinct().count()
volume_prev_30d = df_prev_30d.agg(spark_round(spark_sum("volume"), 0)).collect()[0][0] or 0

sessions_30d_trend = calc_trend(sessions_30d, sessions_prev_30d)
volume_30d_trend = calc_trend(volume_30d, volume_prev_30d)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1c. Duree moyenne de seance (derniers 30 jours)

# COMMAND ----------

avg_duration = (
    df_session_stats
    .filter(col("date_only") >= date_sub(today, 30))
    .agg(spark_round(avg("duration_minutes"), 0))
    .collect()[0][0]
) or 0

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1d. Streak (jours d'entrainement consecutifs depuis le dernier jour off)

# COMMAND ----------

# Recuperer toutes les dates de seance distinctes, triees
session_dates = (
    df_silver.select("date_only")
    .distinct()
    .orderBy(col("date_only").desc())
    .collect()
)

streak = 0
if session_dates:
    from datetime import date as dt_date, timedelta

    # Obtenir la date actuelle en Python
    import datetime
    today_py = datetime.date.today()

    prev_date = None
    for row in session_dates:
        d = row.date_only
        if prev_date is None:
            # Premier jour (le plus recent)
            gap = (today_py - d).days
            if gap > 1:
                break  # Pas d'entrainement recent
            streak = 1
            prev_date = d
        else:
            gap = (prev_date - d).days
            if gap <= 1:
                streak += 1
                prev_date = d
            else:
                break

print(f"Streak actuel : {streak} jours")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1e. Assemblage du dashboard mobile

# COMMAND ----------

dashboard_rows = [
    # --- Derniers 7 jours ---
    {
        "metric_name": "sessions_count",
        "metric_value": float(sessions_7d),
        "metric_label": f"{sessions_7d} seances",
        "trend_direction": sessions_trend[0],
        "trend_pct": sessions_trend[1],
        "period": "last_7_days",
        "display_order": 1,
    },
    {
        "metric_name": "total_volume",
        "metric_value": float(volume_7d),
        "metric_label": f"{int(volume_7d):,} kg".replace(",", " "),
        "trend_direction": volume_trend[0],
        "trend_pct": volume_trend[1],
        "period": "last_7_days",
        "display_order": 2,
    },
    {
        "metric_name": "exercises_count",
        "metric_value": float(exercises_7d),
        "metric_label": f"{exercises_7d} exercices",
        "trend_direction": "stable",
        "trend_pct": 0.0,
        "period": "last_7_days",
        "display_order": 3,
    },
    {
        "metric_name": "streak_days",
        "metric_value": float(streak),
        "metric_label": f"{streak} jours",
        "trend_direction": "up" if streak > 0 else "stable",
        "trend_pct": 0.0,
        "period": "last_7_days",
        "display_order": 4,
    },
    # --- Derniers 30 jours ---
    {
        "metric_name": "sessions_count",
        "metric_value": float(sessions_30d),
        "metric_label": f"{sessions_30d} seances",
        "trend_direction": sessions_30d_trend[0],
        "trend_pct": sessions_30d_trend[1],
        "period": "last_30_days",
        "display_order": 1,
    },
    {
        "metric_name": "total_volume",
        "metric_value": float(volume_30d),
        "metric_label": f"{int(volume_30d):,} kg".replace(",", " "),
        "trend_direction": volume_30d_trend[0],
        "trend_pct": volume_30d_trend[1],
        "period": "last_30_days",
        "display_order": 2,
    },
    {
        "metric_name": "avg_session_duration",
        "metric_value": float(avg_duration),
        "metric_label": f"{int(avg_duration)} min",
        "trend_direction": "stable",
        "trend_pct": 0.0,
        "period": "last_30_days",
        "display_order": 3,
    },
]

df_dashboard = spark.createDataFrame(dashboard_rows)
df_dashboard = df_dashboard.withColumn("updated_at", current_timestamp())

# COMMAND ----------

(
    df_dashboard.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.mobile_dashboard")
)

print(f"gold.mobile_dashboard : {df_dashboard.count()} KPIs")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.mobile_dashboard ORDER BY period, display_order"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. `gold.session_summary`
# MAGIC
# MAGIC **Resume compact par seance pour l'affichage mobile.**
# MAGIC
# MAGIC Chaque seance tient sur une carte :
# MAGIC - Programme + duree
# MAGIC - Volume total + comparaison avec la seance precedente du meme type
# MAGIC - Top exercice (celui avec le plus de volume)
# MAGIC - Groupes musculaires

# COMMAND ----------

# Top exercice par seance (celui avec le plus de volume)
w_top_ex = Window.partitionBy("session_id").orderBy(col("ex_volume").desc())

df_top_exercise = (
    df_work
    .groupBy("session_id", "exercise")
    .agg(spark_round(spark_sum("volume"), 2).alias("ex_volume"))
    .withColumn("rn", row_number().over(w_top_ex))
    .filter(col("rn") == 1)
    .select(
        col("session_id"),
        col("exercise").alias("top_exercise"),
        col("ex_volume").alias("top_exercise_volume"),
    )
)

# COMMAND ----------

# Comparaison vs seance precedente du meme programme (title)
w_prev_session = Window.partitionBy("title").orderBy("date_only")

df_sessions_with_prev = (
    df_session_stats
    .withColumn(
        "prev_volume",
        lag("total_volume", 1).over(w_prev_session),
    )
    .withColumn(
        "vs_previous_pct",
        when(
            col("prev_volume").isNotNull() & (col("prev_volume") > 0),
            spark_round(
                (col("total_volume") - col("prev_volume")) / col("prev_volume") * 100,
                1,
            ),
        ).otherwise(lit(None)),
    )
)

# COMMAND ----------

# Jointure avec le top exercice
df_session_summary = (
    df_sessions_with_prev
    .join(df_top_exercise, on="session_id", how="left")
    .select(
        col("session_id"),
        col("date_only").alias("date"),
        col("title"),
        col("duration_minutes"),
        col("total_volume"),
        col("total_reps"),
        col("exercise_count"),
        col("top_exercise"),
        col("top_exercise_volume"),
        col("muscle_groups"),
        col("vs_previous_pct"),
    )
    .orderBy(col("date").desc())
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_session_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.session_summary")
)

print(f"gold.session_summary : {df_session_summary.count()} seances")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {GOLD_DB}.session_summary ORDER BY date DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. `gold.trends`
# MAGIC
# MAGIC **Indicateurs de tendance par exercice.**
# MAGIC
# MAGIC Compare les 4 dernieres semaines aux 4 semaines precedentes
# MAGIC pour chaque metrique (volume, max_weight, estimated_1rm).
# MAGIC
# MAGIC Permet d'afficher des indicateurs visuels (fleches, couleurs)
# MAGIC directement dans Power BI mobile.

# COMMAND ----------

# Utiliser gold.exercise_sessions pour les series temporelles
df_ex_sessions = spark.table(f"{GOLD_DB}.exercise_sessions")

# Definir les fenetres de 4 semaines
# Derniere date dans les donnees
max_date = df_ex_sessions.agg(spark_max("date_only")).collect()[0][0]

import datetime
if max_date:
    last_4w_start = max_date - datetime.timedelta(weeks=4)
    prev_4w_start = max_date - datetime.timedelta(weeks=8)
    prev_4w_end = last_4w_start

    print(f"Fenetre recente : {last_4w_start} -> {max_date}")
    print(f"Fenetre precedente : {prev_4w_start} -> {prev_4w_end}")

# COMMAND ----------

# Metriques pour les 4 dernieres semaines
df_last_4w = (
    df_ex_sessions
    .filter(col("date_only") >= lit(last_4w_start))
    .groupBy("exercise", "muscle_group")
    .agg(
        spark_round(avg("total_volume"), 2).alias("avg_volume_last_4w"),
        spark_round(spark_max("max_weight"), 2).alias("max_weight_last_4w"),
        spark_round(spark_max("best_1rm"), 2).alias("best_1rm_last_4w"),
        # Derniere valeur (seance la plus recente)
        spark_max(struct("date_only", "total_volume")).alias("_latest_vol"),
        spark_max(struct("date_only", "max_weight")).alias("_latest_weight"),
        spark_max(struct("date_only", "best_1rm")).alias("_latest_1rm"),
    )
    .withColumn("current_volume", col("_latest_vol.total_volume"))
    .withColumn("current_max_weight", col("_latest_weight.max_weight"))
    .withColumn("current_best_1rm", col("_latest_1rm.best_1rm"))
    .drop("_latest_vol", "_latest_weight", "_latest_1rm")
)

# Metriques pour les 4 semaines precedentes
df_prev_4w = (
    df_ex_sessions
    .filter(
        (col("date_only") >= lit(prev_4w_start))
        & (col("date_only") < lit(prev_4w_end))
    )
    .groupBy("exercise")
    .agg(
        spark_round(avg("total_volume"), 2).alias("avg_volume_prev_4w"),
        spark_round(spark_max("max_weight"), 2).alias("max_weight_prev_4w"),
        spark_round(spark_max("best_1rm"), 2).alias("best_1rm_prev_4w"),
    )
)

# COMMAND ----------

# Jointure et calcul des tendances
df_trends_raw = df_last_4w.join(df_prev_4w, on="exercise", how="left")

# COMMAND ----------

# Fonction de classification de tendance en SQL
def trend_col(current_col, previous_col, direction_alias, pct_alias):
    """Retourne les colonnes de tendance (direction + pourcentage)."""
    pct = when(
        col(previous_col).isNotNull() & (col(previous_col) > 0),
        spark_round((col(current_col) - col(previous_col)) / col(previous_col) * 100, 1),
    ).otherwise(lit(0.0))

    direction = (
        when(pct > 5, lit("improving"))
        .when(pct < -5, lit("declining"))
        .otherwise(lit("plateau"))
    )

    return pct.alias(pct_alias), direction.alias(direction_alias)


# COMMAND ----------

# Tendances pour le volume
vol_pct, vol_dir = trend_col("avg_volume_last_4w", "avg_volume_prev_4w", "volume_trend_direction", "volume_trend_pct")

# Tendances pour le poids max
wt_pct, wt_dir = trend_col("max_weight_last_4w", "max_weight_prev_4w", "weight_trend_direction", "weight_trend_pct")

# Tendances pour le 1RM
rm_pct, rm_dir = trend_col("best_1rm_last_4w", "best_1rm_prev_4w", "rm_trend_direction", "rm_trend_pct")

df_trends = (
    df_trends_raw
    .select(
        col("exercise"),
        col("muscle_group"),
        # Volume
        col("current_volume"),
        col("avg_volume_last_4w"),
        col("avg_volume_prev_4w"),
        vol_pct,
        vol_dir,
        # Poids max
        col("current_max_weight"),
        col("max_weight_last_4w"),
        col("max_weight_prev_4w"),
        wt_pct,
        wt_dir,
        # 1RM
        col("current_best_1rm"),
        col("best_1rm_last_4w"),
        col("best_1rm_prev_4w"),
        rm_pct,
        rm_dir,
    )
    .withColumn("updated_at", current_timestamp())
)

# COMMAND ----------

(
    df_trends.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_DB}.trends")
)

print(f"gold.trends : {df_trends.count()} exercices")

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT exercise, muscle_group,
               volume_trend_direction, volume_trend_pct,
               weight_trend_direction, weight_trend_pct,
               rm_trend_direction, rm_trend_pct
        FROM {GOLD_DB}.trends
        ORDER BY exercise
        LIMIT 20
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Resume des tables Mobile UX
# MAGIC
# MAGIC | Table | Granularite | Usage mobile |
# MAGIC |-------|-------------|--------------|
# MAGIC | `gold.mobile_dashboard` | 1 / metrique / periode | Cartes KPI ecran d'accueil |
# MAGIC | `gold.session_summary` | 1 / seance | Historique seances (scroll vertical) |
# MAGIC | `gold.trends` | 1 / exercice | Indicateurs progression (fleches, couleurs) |
# MAGIC
# MAGIC **Tout est pre-calcule.** Power BI mobile ne fait que filtrer et afficher.
# MAGIC
# MAGIC ### Hierarchie d'affichage recommandee (ecran mobile) :
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────┐
# MAGIC │ 🔢 KPIs semaine (dashboard) │  ← gold.mobile_dashboard
# MAGIC ├─────────────────────────────┤
# MAGIC │ 📊 Derniere seance          │  ← gold.session_summary (top 1)
# MAGIC │    Push · 72 min · 8 450 kg │
# MAGIC │    +12% vs precedent        │
# MAGIC ├─────────────────────────────┤
# MAGIC │ 📈 Tendances                │  ← gold.trends (top 5)
# MAGIC │    Bench Press    ↑ +8%     │
# MAGIC │    Squat          → stable  │
# MAGIC │    Deadlift       ↑ +5%    │
# MAGIC ├─────────────────────────────┤
# MAGIC │ 🏆 Records recents          │  ← gold.pr_records
# MAGIC └─────────────────────────────┘
# MAGIC ```
