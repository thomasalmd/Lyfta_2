"""Sidebar de filtres globaux pour l'application Lyfta."""

import datetime

import pandas as pd
import streamlit as st

PAGES = [
    "Vue d'ensemble",
    "Detail exercice",
    "Comparaison",
    "Records",
]


def render_sidebar(df: pd.DataFrame) -> tuple[str, dict]:
    """Affiche la sidebar de filtres et retourne (page, filters).

    Args:
        df: DataFrame enrichi complet (non filtre).

    Returns:
        Tuple (nom de la page selectionnee, dict de filtres).
    """
    with st.sidebar:
        st.title("Lyfta")

        page = st.radio("Navigation", PAGES)

        st.markdown("---")
        st.subheader("Filtres")

        # Groupes musculaires
        all_groups = sorted(df["muscle_group"].dropna().unique().tolist())
        selected_groups = st.multiselect("Groupe musculaire", all_groups)

        # Exercices (filtres selon groupes selectionnes)
        if selected_groups:
            exercise_options = sorted(
                df[df["muscle_group"].isin(selected_groups)]["exercise"]
                .unique()
                .tolist()
            )
        else:
            exercise_options = sorted(df["exercise"].unique().tolist())

        selected_exercise = st.selectbox(
            "Exercice", ["Tous"] + exercise_options
        )

        # Periode
        min_date = df["date"].min().date()
        max_date = df["date"].max().date()
        col1, col2 = st.columns(2)
        with col1:
            start_date = st.date_input("Debut", value=min_date, min_value=min_date, max_value=max_date)
        with col2:
            end_date = st.date_input("Fin", value=max_date, min_value=min_date, max_value=max_date)

        # Warmup
        include_warmup = st.checkbox("Inclure les series d'echauffement")

    filters = {
        "muscle_groups": selected_groups,
        "exercise": None if selected_exercise == "Tous" else selected_exercise,
        "start_date": start_date,
        "end_date": end_date,
        "include_warmup": include_warmup,
    }

    return page, filters


def apply_filters(df: pd.DataFrame, filters: dict) -> pd.DataFrame:
    """Applique les filtres de la sidebar sur le DataFrame.

    Args:
        df: DataFrame enrichi complet.
        filters: Dict retourne par render_sidebar.

    Returns:
        DataFrame filtre.
    """
    out = df.copy()

    # Warmup
    if not filters["include_warmup"]:
        out = out[out["set_type"] != "WARMUP_SET"]

    # Groupes musculaires
    if filters["muscle_groups"]:
        out = out[out["muscle_group"].isin(filters["muscle_groups"])]

    # Exercice
    if filters["exercise"]:
        out = out[out["exercise"] == filters["exercise"]]

    # Periode
    start = pd.Timestamp(filters["start_date"])
    end = pd.Timestamp(filters["end_date"]) + pd.Timedelta(days=1)
    out = out[(out["date"] >= start) & (out["date"] < end)]

    return out
