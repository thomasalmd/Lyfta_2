"""Page Comparaison d'exercices."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.metrics import compute_exercise_progression, compute_exercise_stats


def render_comparison(df: pd.DataFrame) -> None:
    """Affiche la page de comparaison entre deux exercices.

    Args:
        df: DataFrame enrichi et filtre.
    """
    st.header("Comparaison")

    if df.empty:
        st.warning("Aucune donnee pour les filtres selectionnes.")
        return

    exercises = sorted(df["exercise"].unique().tolist())
    if len(exercises) < 2:
        st.warning("Il faut au moins 2 exercices disponibles pour comparer.")
        return

    col_a, col_b = st.columns(2)
    with col_a:
        ex_a = st.selectbox("Exercice A", exercises, index=0, key="cmp_a")
    with col_b:
        default_b = 1 if len(exercises) > 1 else 0
        ex_b = st.selectbox("Exercice B", exercises, index=default_b, key="cmp_b")

    # --- KPIs cote a cote ---
    stats_a = compute_exercise_stats(df, ex_a)
    stats_b = compute_exercise_stats(df, ex_b)

    st.markdown("---")

    col1, col2 = st.columns(2)
    for col, stats, name in [(col1, stats_a, ex_a), (col2, stats_b, ex_b)]:
        with col:
            st.subheader(name)
            if stats is None:
                st.warning("Pas de donnees exploitables.")
            else:
                st.metric("Volume total", f"{stats.total_volume:,.0f} kg")
                st.metric("Charge max", f"{stats.max_weight:.1f} kg")
                st.metric("1RM estime", f"{stats.estimated_1rm:.1f} kg")
                st.metric("Seances", stats.session_count)

    st.markdown("---")

    # --- Courbes superposees ---
    prog_a = compute_exercise_progression(df, ex_a)
    prog_b = compute_exercise_progression(df, ex_b)

    if prog_a.empty and prog_b.empty:
        st.info("Pas assez de donnees pour les courbes de progression.")
        return

    for metric, label in [
        ("total_volume", "Volume (kg)"),
        ("max_weight", "Charge max (kg)"),
        ("best_1rm", "1RM estime (kg)"),
    ]:
        st.subheader(f"Progression : {label}")
        fig = go.Figure()

        if not prog_a.empty:
            fig.add_trace(go.Scatter(
                x=prog_a["date_only"],
                y=prog_a[metric],
                mode="lines+markers",
                name=ex_a,
            ))
        if not prog_b.empty:
            fig.add_trace(go.Scatter(
                x=prog_b["date_only"],
                y=prog_b[metric],
                mode="lines+markers",
                name=ex_b,
            ))

        fig.update_layout(
            yaxis_title=label,
            xaxis_title="Date",
            margin=dict(t=10),
        )
        st.plotly_chart(fig, width="stretch")
