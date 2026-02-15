"""Page Detail exercice."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.metrics import compute_exercise_progression, compute_exercise_stats


def render_exercise_detail(df: pd.DataFrame) -> None:
    """Affiche la page de detail pour un exercice.

    Args:
        df: DataFrame enrichi et filtre.
    """
    st.header("Detail exercice")

    if df.empty:
        st.warning("Aucune donnee pour les filtres selectionnes.")
        return

    exercises = sorted(df["exercise"].unique().tolist())
    selected = st.selectbox("Choisir un exercice", exercises, key="detail_exercise")

    stats = compute_exercise_stats(df, selected)
    if stats is None:
        st.warning("Pas de donnees exploitables pour cet exercice.")
        return

    # --- KPIs ---
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Volume total", f"{stats.total_volume:,.0f} kg")
    c2.metric("Charge max", f"{stats.max_weight:.1f} kg")
    c3.metric("1RM estime", f"{stats.estimated_1rm:.1f} kg")
    c4.metric("Seances", stats.session_count)

    st.markdown("---")

    # --- Progression ---
    prog = compute_exercise_progression(df, selected)
    if prog.empty:
        st.info("Pas assez de donnees pour les courbes de progression.")
        return

    # Volume par seance
    st.subheader("Progression du volume par seance")
    fig_vol = px.line(
        prog,
        x="date_only",
        y="total_volume",
        markers=True,
        labels={"date_only": "Date", "total_volume": "Volume (kg)"},
    )
    fig_vol.update_layout(showlegend=False, margin=dict(t=10))
    st.plotly_chart(fig_vol, width="stretch")

    # Charge max par seance
    st.subheader("Progression de la charge max")
    fig_max = px.line(
        prog,
        x="date_only",
        y="max_weight",
        markers=True,
        labels={"date_only": "Date", "max_weight": "Charge max (kg)"},
    )
    fig_max.update_layout(showlegend=False, margin=dict(t=10))
    st.plotly_chart(fig_max, width="stretch")

    # 1RM estime par seance
    st.subheader("Progression du 1RM estime")
    fig_1rm = px.line(
        prog,
        x="date_only",
        y="best_1rm",
        markers=True,
        labels={"date_only": "Date", "best_1rm": "1RM estime (kg)"},
    )
    fig_1rm.update_layout(showlegend=False, margin=dict(t=10))
    st.plotly_chart(fig_1rm, width="stretch")
