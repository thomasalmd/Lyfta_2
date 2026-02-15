"""Point d'entree de l'application Streamlit Lyfta."""

from pathlib import Path

import streamlit as st

from components.comparison import render_comparison
from components.exercise_detail import render_exercise_detail
from components.overview import render_overview
from components.records import render_records
from components.sidebar import apply_filters, render_sidebar
from src.data_cleaner import clean_dataset, enrich_dataset
from src.data_loader import load_data

st.set_page_config(page_title="Lyfta", layout="wide")

_DATA_DIR = Path(__file__).parent / "data"
_RAW_PATH = _DATA_DIR / "raw_data.csv"
_SAMPLE_PATH = _DATA_DIR / "sample_data.csv"


@st.cache_data
def load_and_prepare(path: str) -> "pd.DataFrame":
    """Charge, nettoie et enrichit le dataset. Resultat mis en cache."""
    raw = load_data(path)
    cleaned = clean_dataset(raw)
    enriched = enrich_dataset(cleaned)
    return enriched


# Choix du dataset
has_personal = _RAW_PATH.exists()
if has_personal:
    use_sample = st.sidebar.toggle("Donnees d'exemple", value=False)
    data_path = str(_SAMPLE_PATH) if use_sample else str(_RAW_PATH)
else:
    data_path = str(_SAMPLE_PATH)

df = load_and_prepare(data_path)

page, filters = render_sidebar(df)
filtered_df = apply_filters(df, filters)

if page == "Vue d'ensemble":
    render_overview(filtered_df)
elif page == "Detail exercice":
    render_exercise_detail(filtered_df)
elif page == "Comparaison":
    render_comparison(filtered_df)
elif page == "Records":
    render_records(filtered_df)
