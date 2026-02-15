"""Fonctions utilitaires transversales du projet Lyfta.

Parsing, normalisation des noms, mapping groupes musculaires.
Aucune dependance vers pandas ou Streamlit.
"""

import json
import re
from datetime import timedelta
from pathlib import Path

# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def parse_duration(raw: str) -> timedelta | None:
    """Convertit une duree au format HH:MM:SS en timedelta."""
    if not raw or not raw.strip():
        return None
    parts = raw.strip().split(":")
    if len(parts) != 3:
        return None
    try:
        h, m, s = int(parts[0]), int(parts[1]), int(parts[2])
        return timedelta(hours=h, minutes=m, seconds=s)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Normalisation des noms d'exercices
# ---------------------------------------------------------------------------

def normalize_exercise_name(name: str) -> str:
    """Normalise un nom d'exercice : strip, espaces multiples, encodage latin-1."""
    if not name:
        return name
    # Decode les sequences d'echappement octales (ex: \351 -> é)
    name = re.sub(
        r"\\(\d{3})",
        lambda m: bytes([int(m.group(1), 8)]).decode("latin-1"),
        name,
    )
    # Corrige les caracteres UTF-8 lus comme latin-1 (ex: Â° -> °)
    try:
        name = name.encode("latin-1").decode("utf-8")
    except (UnicodeDecodeError, UnicodeEncodeError):
        pass
    cleaned = " ".join(name.strip().split())
    return cleaned


# ---------------------------------------------------------------------------
# Mapping exercice -> groupe musculaire
# ---------------------------------------------------------------------------

_MUSCLE_GROUP_CACHE: dict[str, str] | None = None

_MAPPING_PATH = Path(__file__).resolve().parent.parent / "data" / "exercise_mapping.json"


def _load_mapping() -> dict[str, str]:
    """Charge le mapping depuis le fichier JSON et le met en cache.

    Les cles sont stockees en minuscules pour un lookup insensible a la casse.
    """
    global _MUSCLE_GROUP_CACHE
    if _MUSCLE_GROUP_CACHE is not None:
        return _MUSCLE_GROUP_CACHE
    if _MAPPING_PATH.exists():
        with open(_MAPPING_PATH, encoding="utf-8") as f:
            raw = json.load(f)
        _MUSCLE_GROUP_CACHE = {k.lower(): v for k, v in raw.items()}
    else:
        _MUSCLE_GROUP_CACHE = {}
    return _MUSCLE_GROUP_CACHE


def get_muscle_group(exercise: str) -> str | None:
    """Retourne le groupe musculaire associe a un exercice, ou None si inconnu."""
    mapping = _load_mapping()
    return mapping.get(normalize_exercise_name(exercise).lower())


# ---------------------------------------------------------------------------
# Calcul 1RM estime (formule Epley)
# ---------------------------------------------------------------------------

def estimate_1rm(weight: float, reps: int) -> float | None:
    """Estime le 1RM via la formule d'Epley : weight * (1 + reps / 30).

    Retourne None si les valeurs sont invalides.
    Retourne directement le poids si reps == 1.
    """
    if weight <= 0 or reps <= 0:
        return None
    if reps == 1:
        return weight
    return round(weight * (1 + reps / 30), 2)


# ---------------------------------------------------------------------------
# Semaine ISO
# ---------------------------------------------------------------------------

def iso_year_week(dt) -> str:
    """Retourne la semaine ISO au format 'YYYY-WXX' depuis un datetime."""
    iso = dt.isocalendar()
    return f"{iso[0]}-W{iso[1]:02d}"
