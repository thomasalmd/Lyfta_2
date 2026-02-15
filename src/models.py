"""Contrats de donnees du projet Lyfta.

Dataclasses immutables representant les structures metier
utilisees comme sorties par metrics.py et consommees par les composants UI.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta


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
