"""Nettoyage et enrichissement du dataset Lyfta.

Deux fonctions publiques formant un pipeline sequentiel :
  1. clean_dataset()  -> supprime, corrige, type
  2. enrich_dataset() -> ajoute des colonnes derivees

Aucune dependance vers Streamlit.
"""

import pandas as pd

from src.utils import (
    get_muscle_group,
    iso_year_week,
    normalize_exercise_name,
    parse_duration,
)

# ---------------------------------------------------------------------------
# 1. Nettoyage
# ---------------------------------------------------------------------------


def clean_dataset(df: pd.DataFrame) -> pd.DataFrame:
    """Nettoie le DataFrame brut issu de data_loader.

    Etapes :
      - Suppression des colonnes inutilisees (Distance, Superset id)
      - Parsing de Date en datetime
      - Parsing de Duration en timedelta
      - Normalisation des noms d'exercices (strip, espaces multiples)
      - Typage de Weight en float nullable et Reps en Int64 nullable
      - Renommage des colonnes en snake_case
    """
    out = df.copy()

    # Colonnes inutiles
    out = out.drop(columns=["Distance", "Superset id"], errors="ignore")

    # Date -> datetime
    out["Date"] = pd.to_datetime(out["Date"], format="ISO8601")

    # Duration -> timedelta
    out["Duration"] = out["Duration"].apply(parse_duration)

    # Noms d'exercices
    out["Exercise"] = out["Exercise"].apply(normalize_exercise_name)

    # Weight / Reps : typage explicite
    out["Weight"] = pd.to_numeric(out["Weight"], errors="coerce")
    out["Reps"] = pd.to_numeric(out["Reps"], errors="coerce").astype("Int64")

    # Time : conserver pour les exercices isometriques/cardio, nettoyer le reste
    out["Time"] = out["Time"].where(out["Time"].notna())

    # Set Type : strip
    out["Set Type"] = out["Set Type"].str.strip()

    # Renommage snake_case
    out = out.rename(columns={
        "Title": "title",
        "Date": "date",
        "Duration": "session_duration",
        "Exercise": "exercise",
        "Weight": "weight",
        "Reps": "reps",
        "Time": "time",
        "Set Type": "set_type",
    })

    return out.reset_index(drop=True)


# ---------------------------------------------------------------------------
# 2. Enrichissement
# ---------------------------------------------------------------------------


def enrich_dataset(df: pd.DataFrame) -> pd.DataFrame:
    """Enrichit le DataFrame nettoye avec des colonnes derivees.

    Colonnes ajoutees :
      - date_only : date sans heure (pour regroupements par jour)
      - week : semaine ISO au format 'YYYY-WXX'
      - volume : weight * reps (None si l'un des deux est manquant)
      - muscle_group : groupe musculaire via le mapping JSON
    """
    out = df.copy()

    # Date seule
    out["date_only"] = out["date"].dt.date

    # Semaine ISO
    out["week"] = out["date"].apply(iso_year_week)

    # Volume par serie
    out["volume"] = out["weight"] * out["reps"]

    # Groupe musculaire
    out["muscle_group"] = out["exercise"].apply(get_muscle_group)

    return out
