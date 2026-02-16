"""Contrats de donnees du projet Lyfta.

Dataclasses immutables representant les structures metier
utilisees comme sorties par metrics.py et consommees par les composants UI.

V2 : ajout des contrats pour predictions, tendances et mobile dashboard.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta


# ---------------------------------------------------------------------------
# V1 — Contrats existants
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WorkoutSet:
    """Representation standardisee d'une serie unique apres nettoyage et enrichissement."""

    date: datetime
    exercise: str
    weight: float | None
    reps: int | None
    set_type: str
    duration: timedelta | None
    volume: float | None
    muscle_group: str | None


@dataclass(frozen=True)
class ExerciseStats:
    """Metriques agregees d'un exercice sur une periode donnee."""

    exercise: str
    total_volume: float
    total_reps: int
    max_weight: float
    best_set_volume: float
    estimated_1rm: float
    average_weight: float
    session_count: int
    first_date: datetime
    last_date: datetime


@dataclass(frozen=True)
class SessionStats:
    """Metriques agregees d'une seance d'entrainement."""

    date: datetime
    total_volume: float
    total_reps: int
    exercise_count: int
    duration: timedelta | None


@dataclass(frozen=True)
class PRRecord:
    """Record personnel sur un exercice."""

    exercise: str
    weight: float
    reps: int
    date: datetime
    estimated_1rm: float


# ---------------------------------------------------------------------------
# V2 — Predictions
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Prediction:
    """Prediction de volume hebdomadaire pour un exercice.

    Correspond a une ligne de gold.predictions.
    """

    prediction_id: str
    exercise: str
    prediction_date: date
    target_week: str
    predicted_volume: float
    lower_bound: float
    upper_bound: float
    actual_volume: float | None
    model_version: str
    horizon_weeks: int


@dataclass(frozen=True)
class PredictionLog:
    """Metriques d'un run de modele predictif.

    Correspond a une ligne de gold.prediction_log.
    """

    run_id: str
    run_date: datetime
    model_version: str
    model_type: str
    exercise: str
    mae: float
    rmse: float
    r2_score: float
    intercept: float
    coef_week_number: float
    coef_volume_lag_1: float
    coef_volume_rolling_avg_4w: float
    training_weeks: int


# ---------------------------------------------------------------------------
# V2 — Exercise Ranking
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ExerciseRanking:
    """Classement d'un exercice par frequence de realisation.

    Correspond a une ligne de gold.exercise_ranking.
    """

    exercise: str
    muscle_group: str | None
    total_sessions: int
    total_sets: int
    total_volume: float
    rank_by_frequency: int
    last_performed: date


# ---------------------------------------------------------------------------
# V2 — Mobile UX
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MobileDashboardKPI:
    """KPI pre-formate pour l'ecran d'accueil mobile.

    Correspond a une ligne de gold.mobile_dashboard.
    """

    metric_name: str
    metric_value: float
    metric_label: str
    trend_direction: str  # "up" | "down" | "stable"
    trend_pct: float
    period: str  # "last_7_days" | "last_30_days"
    display_order: int


@dataclass(frozen=True)
class SessionSummary:
    """Resume compact d'une seance pour l'affichage mobile.

    Correspond a une ligne de gold.session_summary.
    """

    session_id: str
    date: date
    title: str
    duration_minutes: float | None
    total_volume: float
    total_reps: int
    exercise_count: int
    top_exercise: str | None
    top_exercise_volume: float | None
    muscle_groups: str
    vs_previous_pct: float | None


@dataclass(frozen=True)
class ExerciseTrend:
    """Indicateur de tendance pour un exercice.

    Correspond a une ligne de gold.trends.
    Compare les 4 dernieres semaines aux 4 precedentes.
    """

    exercise: str
    muscle_group: str | None
    current_volume: float | None
    avg_volume_last_4w: float | None
    avg_volume_prev_4w: float | None
    volume_trend_direction: str  # "improving" | "declining" | "plateau"
    volume_trend_pct: float
    current_max_weight: float | None
    weight_trend_direction: str
    weight_trend_pct: float
    current_best_1rm: float | None
    rm_trend_direction: str
    rm_trend_pct: float
