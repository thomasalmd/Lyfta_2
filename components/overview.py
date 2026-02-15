"""Page Vue d'ensemble."""

import pandas as pd
import plotly.express as px
import streamlit as st

from src.metrics import compute_session_stats


def render_overview(df: pd.DataFrame) -> None:
    """Affiche la page vue d'ensemble.

    Args:
        df: DataFrame enrichi et filtre.
    """
    st.header("Vue d'ensemble")

    if df.empty:
        st.warning("Aucune donnee pour les filtres selectionnes.")
        return

    # --- KPIs ---
    sessions = compute_session_stats(df)
    nb_sessions = len(sessions)
    total_volume = df["volume"].sum()
    nb_exercises = df["exercise"].nunique()

    durations = [s.duration for s in sessions if s.duration is not None]
    if durations:
        avg_duration_min = sum(d.total_seconds() for d in durations) / len(durations) / 60
        avg_duration_str = f"{avg_duration_min:.0f} min"
    else:
        avg_duration_str = "N/A"

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Seances", nb_sessions)
    col2.metric("Volume total", f"{total_volume:,.0f} kg")
    col3.metric("Duree moyenne", avg_duration_str)
    col4.metric("Exercices uniques", nb_exercises)

    st.markdown("---")

    # --- Frequence d'entrainement par semaine ---
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Frequence par semaine")
        weekly = (
            df.groupby("week")["date_only"]
            .nunique()
            .reset_index()
            .rename(columns={"date_only": "seances"})
        )
        fig_freq = px.bar(
            weekly,
            x="week",
            y="seances",
            labels={"week": "Semaine", "seances": "Seances"},
        )
        fig_freq.update_layout(showlegend=False, margin=dict(t=10))
        st.plotly_chart(fig_freq, width="stretch")

    # --- Repartition du volume par groupe musculaire ---
    with col_right:
        st.subheader("Volume par groupe musculaire")
        vol_by_group = (
            df.dropna(subset=["muscle_group", "volume"])
            .groupby("muscle_group")["volume"]
            .sum()
            .reset_index()
        )
        if not vol_by_group.empty:
            fig_pie = px.pie(
                vol_by_group,
                names="muscle_group",
                values="volume",
                hole=0.4,
            )
            fig_pie.update_layout(margin=dict(t=10))
            st.plotly_chart(fig_pie, width="stretch")
        else:
            st.info("Pas de donnees de volume.")

    # --- Dernieres seances ---
    st.subheader("Dernieres seances")
    if sessions:
        rows = []
        for s in sessions[:20]:
            rows.append({
                "Date": s.date.strftime("%Y-%m-%d"),
                "Volume (kg)": f"{s.total_volume:,.0f}",
                "Reps": s.total_reps,
                "Exercices": s.exercise_count,
                "Duree": str(s.duration).split(".")[0] if s.duration else "N/A",
            })
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
