"""Chargement brut du dataset Lyfta.

Responsabilite unique : lire le CSV et retourner un DataFrame brut.
Aucune transformation metier ici.
Aucune dependance vers Streamlit.
"""

from pathlib import Path

import pandas as pd

_DEFAULT_PATH = Path(__file__).resolve().parent.parent / "data" / "raw_data.csv"

_EXPECTED_COLUMNS = {
    "Title",
    "Date",
    "Duration",
    "Exercise",
    "Superset id",
    "Weight",
    "Reps",
    "Distance",
    "Time",
    "Set Type",
}


def load_data(path: str | Path | None = None) -> pd.DataFrame:
    """Charge le fichier CSV brut et retourne un DataFrame non transforme.

    Args:
        path: Chemin vers le CSV. Utilise le chemin par defaut si None.

    Returns:
        DataFrame brut tel que lu depuis le fichier.

    Raises:
        FileNotFoundError: Si le fichier n'existe pas.
        ValueError: Si des colonnes attendues sont manquantes.
    """
    file_path = Path(path) if path else _DEFAULT_PATH

    if not file_path.exists():
        raise FileNotFoundError(f"Fichier introuvable : {file_path}")

    df = pd.read_csv(file_path, encoding="latin-1")
    df.columns = df.columns.str.strip()

    missing = _EXPECTED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes dans le CSV : {missing}")

    return df
