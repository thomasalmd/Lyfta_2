# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Predictive (Machine Learning)
# MAGIC
# MAGIC **Couche Gold** — Modele predictif des volumes futurs.
# MAGIC
# MAGIC Ce notebook construit un modele de regression lineaire par exercice
# MAGIC pour predire le volume total des 2 prochaines semaines.
# MAGIC
# MAGIC **Tables produites :**
# MAGIC - `gold.predictions` — Predictions de volume par exercice et semaine
# MAGIC - `gold.prediction_log` — Historique des runs du modele (audit + qualite)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Approche de modelisation
# MAGIC
# MAGIC **Modele :** Regression lineaire (Spark MLlib)
# MAGIC
# MAGIC **Pourquoi ce choix :**
# MAGIC - Volume de donnees modeste (~60 seances / 12 semaines) → modele simple adapte
# MAGIC - Explicabilite totale : coefficients lisibles (`volume = b0 + b1*semaine + b2*lag_1 + b3*rolling_avg`)
# MAGIC - Integration native Spark MLlib (pas de dependance externe)
# MAGIC - Intervalle de confiance calculable via les residus
# MAGIC
# MAGIC **Features utilisees :**
# MAGIC - `week_number` : numero sequentiel de la semaine (capture la tendance temporelle)
# MAGIC - `volume_lag_1` : volume de la semaine precedente
# MAGIC - `volume_rolling_avg_4w` : moyenne mobile 4 semaines
# MAGIC
# MAGIC **Difference metrique descriptive vs predictive :**
# MAGIC - Descriptive : "Le volume de Bench Press la semaine derniere etait de 3 200 kg"
# MAGIC - Predictive : "Le modele estime un volume de 3 450 kg la semaine prochaine (±300 kg)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    avg,
    count,
    round as spark_round,
    row_number,
    lag,
    lit,
    current_timestamp,
    date_add,
    expr,
    stddev,
    abs as spark_abs,
    when,
    concat,
    year as spark_year,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    DateType,
    TimestampType,
)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
import uuid
from datetime import datetime, date, timedelta

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

SILVER_DB = "silver"
GOLD_DB = "gold"

# Nombre de semaines a predire dans le futur
PREDICTION_HORIZON = 2

# Nombre minimum de semaines d'historique pour entrainer un modele
MIN_WEEKS_HISTORY = 4

# Version du modele (a incrementer a chaque evolution de la logique)
MODEL_VERSION = "v2.0.0"
MODEL_TYPE = "LinearRegression"

# ID unique de ce run
RUN_ID = str(uuid.uuid4())
RUN_DATE = datetime.now()

print(f"Run ID : {RUN_ID}")
print(f"Model version : {MODEL_VERSION}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Preparation des donnees : volume hebdomadaire par exercice

# COMMAND ----------

df_silver = spark.table(f"{SILVER_DB}.sets")

# Agreger : volume total par exercice par semaine (work sets uniquement)
df_weekly = (
    df_silver
    .filter(col("is_work_set") == True)  # noqa: E712
    .filter(col("volume").isNotNull())
    .groupBy("exercise", "week")
    .agg(
        spark_round(spark_sum("volume"), 2).alias("weekly_volume"),
        count("*").alias("set_count"),
    )
    .orderBy("exercise", "week")
)

print(f"Combinaisons exercice x semaine : {df_weekly.count()}")
display(df_weekly.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Feature Engineering
# MAGIC
# MAGIC Pour chaque exercice, on calcule :
# MAGIC - `week_number` : semaine sequentielle (1, 2, 3...) pour capturer la tendance
# MAGIC - `volume_lag_1` : volume de la semaine N-1
# MAGIC - `volume_lag_2` : volume de la semaine N-2
# MAGIC - `volume_rolling_avg_4w` : moyenne mobile sur 4 semaines

# COMMAND ----------

# Window par exercice ordonne par semaine
w_exercise = Window.partitionBy("exercise").orderBy("week")
w_lag = Window.partitionBy("exercise").orderBy("week")
w_rolling = (
    Window.partitionBy("exercise")
    .orderBy("week")
    .rowsBetween(-3, 0)  # 4 semaines : courante + 3 precedentes
)

df_features = (
    df_weekly
    # Numero sequentiel de semaine par exercice
    .withColumn("week_number", row_number().over(w_exercise))
    # Lags
    .withColumn("volume_lag_1", lag("weekly_volume", 1).over(w_lag))
    .withColumn("volume_lag_2", lag("weekly_volume", 2).over(w_lag))
    # Moyenne mobile 4 semaines
    .withColumn("volume_rolling_avg_4w", spark_round(avg("weekly_volume").over(w_rolling), 2))
)

# Supprimer les lignes ou les lags sont NULL (premieres semaines)
df_features_clean = df_features.filter(
    col("volume_lag_1").isNotNull() & col("volume_lag_2").isNotNull()
)

print(f"Lignes avec features completes : {df_features_clean.count()}")

# COMMAND ----------

display(df_features_clean.filter(col("exercise") == "Bench Press").orderBy("week"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Entrainement du modele par exercice
# MAGIC
# MAGIC On entraine un modele de regression lineaire **par exercice**.
# MAGIC
# MAGIC Chaque modele utilise 3 features :
# MAGIC - `week_number` (tendance temporelle)
# MAGIC - `volume_lag_1` (momentum court terme)
# MAGIC - `volume_rolling_avg_4w` (tendance moyen terme)
# MAGIC
# MAGIC **Pourquoi par exercice ?** Chaque exercice a sa propre dynamique de
# MAGIC progression. Un modele global perdrait cette specificite.

# COMMAND ----------

from pyspark.sql import Row

# Liste des exercices avec assez d'historique
exercises_with_data = (
    df_features_clean
    .groupBy("exercise")
    .agg(count("*").alias("n_weeks"))
    .filter(col("n_weeks") >= MIN_WEEKS_HISTORY)
    .select("exercise")
    .collect()
)

exercise_list = [row.exercise for row in exercises_with_data]
print(f"Exercices avec >= {MIN_WEEKS_HISTORY} semaines de features : {len(exercise_list)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Boucle d'entrainement + prediction

# COMMAND ----------

# Assembler les features en un vecteur
feature_cols = ["week_number", "volume_lag_1", "volume_rolling_avg_4w"]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

# Stockage des resultats
all_predictions = []
model_metrics = []

for exercise_name in exercise_list:
    # Filtrer les donnees de cet exercice
    df_ex = df_features_clean.filter(col("exercise") == exercise_name).orderBy("week")

    # Assembler les features
    df_assembled = assembler.transform(df_ex)

    # Entrainement sur toutes les donnees (pas de split : peu de donnees)
    lr = LinearRegression(
        featuresCol="features",
        labelCol="weekly_volume",
        maxIter=100,
        regParam=0.1,  # Regularisation L2 legere pour eviter l'overfitting
        elasticNetParam=0.0,
    )

    model = lr.fit(df_assembled)

    # --- Metriques du modele ---
    training_summary = model.summary
    mae = training_summary.meanAbsoluteError
    rmse = training_summary.rootMeanSquaredError
    r2 = training_summary.r2

    # Coefficients pour l'explicabilite
    coefficients = model.coefficients.toArray().tolist()
    intercept = model.intercept

    model_metrics.append({
        "exercise": exercise_name,
        "mae": round(mae, 2),
        "rmse": round(rmse, 2),
        "r2": round(r2, 4),
        "intercept": round(intercept, 2),
        "coef_week_number": round(coefficients[0], 4),
        "coef_volume_lag_1": round(coefficients[1], 4),
        "coef_volume_rolling_avg_4w": round(coefficients[2], 4),
    })

    # --- Predictions pour les prochaines semaines ---
    # Recuperer les dernieres valeurs connues
    last_rows = df_ex.orderBy(col("week").desc()).limit(2).collect()
    if len(last_rows) < 2:
        continue

    last_week_number = last_rows[0].week_number
    last_volume = last_rows[0].weekly_volume
    prev_volume = last_rows[1].weekly_volume
    last_rolling_avg = last_rows[0].volume_rolling_avg_4w
    last_week_str = last_rows[0].week

    # Ecart-type des residus pour l'intervalle de confiance
    residual_std = rmse  # RMSE ~ ecart-type des residus

    for horizon in range(1, PREDICTION_HORIZON + 1):
        future_week_number = last_week_number + horizon

        # Pour le lag : on utilise la derniere valeur connue (ou la prediction precedente)
        if horizon == 1:
            future_lag_1 = last_volume
            future_rolling = last_rolling_avg
        else:
            # Utiliser la prediction de la semaine precedente comme lag
            future_lag_1 = predicted_vol  # noqa: F821
            future_rolling = (last_rolling_avg * 3 + future_lag_1) / 4

        # Creer le vecteur de features pour la prediction
        from pyspark.ml.linalg import Vectors

        features_vec = Vectors.dense([future_week_number, future_lag_1, future_rolling])

        # Prediction
        predicted_vol = (
            intercept
            + coefficients[0] * future_week_number
            + coefficients[1] * future_lag_1
            + coefficients[2] * future_rolling
        )
        predicted_vol = max(0, round(predicted_vol, 2))  # Le volume ne peut pas etre negatif

        # Intervalle de confiance (80%) : ±1.28 * std
        confidence_factor = 1.28
        lower_bound = max(0, round(predicted_vol - confidence_factor * residual_std, 2))
        upper_bound = round(predicted_vol + confidence_factor * residual_std, 2)

        # Calculer la semaine cible (approximation : ajouter N semaines a la derniere semaine connue)
        # Parser "YYYY-WXX" pour en deduire la date
        year_part = int(last_week_str.split("-W")[0])
        week_part = int(last_week_str.split("-W")[1])
        target_week_num = week_part + horizon
        target_year = year_part
        if target_week_num > 52:
            target_week_num -= 52
            target_year += 1
        target_week_str = f"{target_year}-W{target_week_num:02d}"

        all_predictions.append({
            "prediction_id": str(uuid.uuid4()),
            "exercise": exercise_name,
            "prediction_date": RUN_DATE.date().isoformat(),
            "target_week": target_week_str,
            "predicted_volume": predicted_vol,
            "lower_bound": lower_bound,
            "upper_bound": upper_bound,
            "actual_volume": None,  # Sera rempli a posteriori
            "model_version": MODEL_VERSION,
            "horizon_weeks": horizon,
        })

print(f"Predictions generees : {len(all_predictions)}")
print(f"Modeles entraines : {len(model_metrics)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ecriture de `gold.predictions`
# MAGIC
# MAGIC **Historisation :** les predictions sont ajoutees en mode `append`.
# MAGIC On ne supprime jamais les anciennes predictions pour pouvoir
# MAGIC comparer predictions vs realite.

# COMMAND ----------

# Schema de la table predictions
prediction_schema = StructType([
    StructField("prediction_id", StringType(), False),
    StructField("exercise", StringType(), False),
    StructField("prediction_date", StringType(), False),
    StructField("target_week", StringType(), False),
    StructField("predicted_volume", DoubleType(), False),
    StructField("lower_bound", DoubleType(), False),
    StructField("upper_bound", DoubleType(), False),
    StructField("actual_volume", DoubleType(), True),
    StructField("model_version", StringType(), False),
    StructField("horizon_weeks", IntegerType(), False),
])

if all_predictions:
    # Convertir les None en valeurs compatibles Spark
    for pred in all_predictions:
        if pred["actual_volume"] is None:
            pred["actual_volume"] = float("nan")

    df_predictions = spark.createDataFrame(all_predictions, schema=prediction_schema)

    # Mode APPEND pour historiser les predictions successives
    (
        df_predictions.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(f"{GOLD_DB}.predictions")
    )

    print(f"gold.predictions : {len(all_predictions)} nouvelles predictions ajoutees")
else:
    print("Aucune prediction generee (pas assez de donnees)")

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT exercise, target_week, predicted_volume, lower_bound, upper_bound, model_version
        FROM {GOLD_DB}.predictions
        WHERE prediction_date = '{RUN_DATE.date().isoformat()}'
        ORDER BY exercise, target_week
        LIMIT 20
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Ecriture de `gold.prediction_log`
# MAGIC
# MAGIC Journal de chaque run du modele avec les metriques de qualite.

# COMMAND ----------

log_rows = []
for m in model_metrics:
    log_rows.append({
        "run_id": RUN_ID,
        "run_date": RUN_DATE.isoformat(),
        "model_version": MODEL_VERSION,
        "model_type": MODEL_TYPE,
        "exercise": m["exercise"],
        "mae": m["mae"],
        "rmse": m["rmse"],
        "r2_score": m["r2"],
        "intercept": m["intercept"],
        "coef_week_number": m["coef_week_number"],
        "coef_volume_lag_1": m["coef_volume_lag_1"],
        "coef_volume_rolling_avg_4w": m["coef_volume_rolling_avg_4w"],
        "training_weeks": int(
            df_features_clean.filter(col("exercise") == m["exercise"]).count()
        ),
    })

if log_rows:
    df_log = spark.createDataFrame(log_rows)

    (
        df_log.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(f"{GOLD_DB}.prediction_log")
    )

    print(f"gold.prediction_log : {len(log_rows)} entrees ajoutees pour le run {RUN_ID}")

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT exercise, mae, rmse, r2_score,
               coef_week_number, coef_volume_lag_1, coef_volume_rolling_avg_4w,
               intercept, training_weeks
        FROM {GOLD_DB}.prediction_log
        WHERE run_id = '{RUN_ID}'
        ORDER BY r2_score DESC
        LIMIT 20
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Mise a jour des actual_volume (backfill)
# MAGIC
# MAGIC Quand de nouvelles donnees arrivent, on met a jour les predictions
# MAGIC passees avec le volume reel observe.

# COMMAND ----------

# Calculer le volume reel par exercice par semaine
df_actual = (
    spark.table(f"{SILVER_DB}.sets")
    .filter(col("is_work_set") == True)  # noqa: E712
    .filter(col("volume").isNotNull())
    .groupBy("exercise", "week")
    .agg(spark_round(spark_sum("volume"), 2).alias("actual_vol"))
)

# Mettre a jour les predictions existantes via MERGE
df_actual.createOrReplaceTempView("actual_volumes")

spark.sql(f"""
    MERGE INTO {GOLD_DB}.predictions AS p
    USING actual_volumes AS a
    ON p.exercise = a.exercise AND p.target_week = a.week
    WHEN MATCHED AND (p.actual_volume IS NULL OR isnan(p.actual_volume))
    THEN UPDATE SET p.actual_volume = a.actual_vol
""")

print("Backfill des actual_volume termine.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Qualite du modele : predictions vs realite

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            exercise,
            target_week,
            predicted_volume,
            actual_volume,
            ROUND(actual_volume - predicted_volume, 2) AS error,
            ROUND(ABS(actual_volume - predicted_volume) / actual_volume * 100, 1) AS error_pct
        FROM {GOLD_DB}.predictions
        WHERE actual_volume IS NOT NULL AND NOT isnan(actual_volume)
        ORDER BY exercise, target_week
        LIMIT 30
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Explicabilite du modele
# MAGIC
# MAGIC Chaque prediction est decomposable :
# MAGIC
# MAGIC ```
# MAGIC predicted_volume = intercept
# MAGIC                  + coef_week_number × week_number
# MAGIC                  + coef_volume_lag_1 × volume_semaine_precedente
# MAGIC                  + coef_volume_rolling_avg_4w × moyenne_mobile_4_semaines
# MAGIC ```
# MAGIC
# MAGIC **Lecture des coefficients :**
# MAGIC - `coef_week_number > 0` → tendance de progression lineaire
# MAGIC - `coef_volume_lag_1` proche de 1 → forte inertie (le volume se maintient)
# MAGIC - `coef_volume_rolling_avg_4w` → poids de la tendance moyen terme
# MAGIC
# MAGIC Les coefficients sont stockes dans `gold.prediction_log` pour chaque run,
# MAGIC permettant de suivre l'evolution du modele dans le temps.
# MAGIC
# MAGIC **Intervalle de confiance (80%) :**
# MAGIC - Borne basse = prediction - 1.28 × RMSE
# MAGIC - Borne haute = prediction + 1.28 × RMSE
