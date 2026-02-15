"""Calcul des metriques de musculation.

Consomme un DataFrame enrichi (sortie de enrich_dataset) et produit
des instances des dataclasses definies dans models.py.

Aucune dependance vers Streamlit.
"""

import pandas as pd

from src.models import ExerciseStats, PRRecord, SessionStats
from src.utils import estimate_1rm


# ---------------------------------------------------------------------------
# Filtre sets de travail
# ---------------------------------------------------------------------------

def _work_sets(df: pd.DataFrame) -> pd.DataFrame:
    """Filtre les sets de travail (exclut WARMUP_SET)."""
    return df[df["set_type"] != "WARMUP_SET"]


# ---------------------------------------------------------------------------
# Metriques par exercice
# ---------------------------------------------------------------------------

def compute_exercise_stats(df: pd.DataFrame, exercise: str) -> ExerciseStats | None:
    """Calcule les metriques agregees pour un exercice donne.

    Args:
        df: DataFrame enrichi complet.
        exercise: Nom exact de l'exercice.

    Returns:
        ExerciseStats ou None si aucune donnee exploitable.
    """
    ex_df = _work_sets(df[df["exercise"] == exercise])

    # Sous-ensemble avec poids et reps valides pour les metriques de charge
    valid = ex_df.dropna(subset=["weight", "reps"])
    if valid.empty:
        return None

    # 1RM estime : meilleur sur toutes les series
    best_1rm_row = valid.loc[
        valid.apply(
            lambda r: estimate_1rm(r["weight"], int(r["reps"])) or 0, axis=1
        ).idxmax()
    ]
    best_1rm = estimate_1rm(best_1rm_row["weight"], int(best_1rm_row["reps"])) or 0.0

    return ExerciseStats(
        exercise=exercise,
        total_volume=float(valid["volume"].sum()),
        total_reps=int(valid["reps"].sum()),
        max_weight=float(valid["weight"].max()),
        best_set_volume=float(valid["volume"].max()),
        estimated_1rm=best_1rm,
        average_weight=round(float(valid["weight"].mean()), 2),
        session_count=int(valid["date_only"].nunique()),
        first_date=valid["date"].min().to_pydatetime(),
        last_date=valid["date"].max().to_pydatetime(),
    )


# ---------------------------------------------------------------------------
# Metriques par seance
# ---------------------------------------------------------------------------

def compute_session_stats(df: pd.DataFrame) -> list[SessionStats]:
    """Calcule les metriques agregees pour chaque seance.

    Une seance est identifiee par un couple (date_only, title).

    Returns:
        Liste de SessionStats triee par date decroissante.
    """
    work = _work_sets(df)
    results: list[SessionStats] = []

    for (date_only, _title), group in work.groupby(["date_only", "title"]):
        duration = group["session_duration"].iloc[0]
        # timedelta pandas NaT -> None
        if pd.isna(duration):
            duration = None

        results.append(SessionStats(
            date=group["date"].iloc[0].to_pydatetime(),
            total_volume=float(group["volume"].sum()),
            total_reps=int(group["reps"].sum()),
            exercise_count=int(group["exercise"].nunique()),
            duration=duration,
        ))

    results.sort(key=lambda s: s.date, reverse=True)
    return results


# ---------------------------------------------------------------------------
# Records personnels (PR)
# ---------------------------------------------------------------------------

def compute_pr_records(df: pd.DataFrame) -> list[PRRecord]:
    """Calcule le record personnel de chaque exercice base sur le 1RM estime.

    Seuls les sets de travail avec poids et reps valides sont consideres.

    Returns:
        Liste de PRRecord triee par 1RM decroissant.
    """
    work = _work_sets(df).dropna(subset=["weight", "reps"])
    work = work[work["weight"] > 0]

    records: list[PRRecord] = []

    for exercise, group in work.groupby("exercise"):
        group = group.copy()
        group["e1rm"] = group.apply(
            lambda r: estimate_1rm(r["weight"], int(r["reps"])) or 0, axis=1
        )
        best_idx = group["e1rm"].idxmax()
        best = group.loc[best_idx]

        records.append(PRRecord(
            exercise=exercise,
            weight=float(best["weight"]),
            reps=int(best["reps"]),
            date=best["date"].to_pydatetime(),
            estimated_1rm=float(best["e1rm"]),
        ))

    records.sort(key=lambda r: r.estimated_1rm, reverse=True)
    return records


# ---------------------------------------------------------------------------
# Progression par exercice (serie temporelle)
# ---------------------------------------------------------------------------

def compute_exercise_progression(
    df: pd.DataFrame, exercise: str
) -> pd.DataFrame:
    """Retourne un DataFrame agrege par seance pour un exercice donne.

    Colonnes retournees :
        date_only, total_volume, total_reps, max_weight, avg_weight, best_1rm

    Utile pour tracer les courbes de progression.
    """
    ex_df = _work_sets(df[df["exercise"] == exercise])
    valid = ex_df.dropna(subset=["weight", "reps"])

    if valid.empty:
        return pd.DataFrame()

    valid = valid.copy()
    valid["e1rm"] = valid.apply(
        lambda r: estimate_1rm(r["weight"], int(r["reps"])) or 0, axis=1
    )

    progression = (
        valid.groupby("date_only")
        .agg(
            total_volume=("volume", "sum"),
            total_reps=("reps", "sum"),
            max_weight=("weight", "max"),
            avg_weight=("weight", "mean"),
            best_1rm=("e1rm", "max"),
        )
        .reset_index()
        .sort_values("date_only")
    )

    progression["avg_weight"] = progression["avg_weight"].round(2)
    return progression
