"""Page Records personnels."""

import pandas as pd
import streamlit as st

from src.metrics import compute_pr_records


def render_records(df: pd.DataFrame) -> None:
    """Affiche la page des records personnels.

    Args:
        df: DataFrame enrichi et filtre.
    """
    st.header("Records personnels")

    if df.empty:
        st.warning("Aucune donnee pour les filtres selectionnes.")
        return

    records = compute_pr_records(df)

    if not records:
        st.info("Aucun record trouve.")
        return

    rows = []
    for r in records:
        rows.append({
            "Exercice": r.exercise,
            "Poids (kg)": r.weight,
            "Reps": r.reps,
            "Date": r.date.strftime("%Y-%m-%d"),
            "1RM estime (kg)": round(r.estimated_1rm, 1),
        })

    records_df = pd.DataFrame(rows)

    st.dataframe(
        records_df,
        width="stretch",
        hide_index=True,
    )
