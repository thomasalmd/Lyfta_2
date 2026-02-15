"""Genere un dataset d'exemple realiste pour la demo Lyfta."""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

# --- Programme d'entrainement type PPL sur 12 semaines ---

PROGRAMS = {
    "Push": [
        ("Bench Press", "Pectoraux", (60, 100), (6, 12)),
        ("Dumbbell Incline Bench Press", "Pectoraux", (20, 36), (8, 12)),
        ("Cable Standing Fly", "Pectoraux", (10, 20), (10, 15)),
        ("Lever Military Press", "Epaules", (30, 70), (6, 10)),
        ("Lateral Raise", "Epaules", (8, 16), (10, 15)),
        ("Cable Triceps Pushdown", "Triceps", (20, 40), (10, 15)),
        ("Lying Triceps Extension", "Triceps", (15, 30), (8, 12)),
    ],
    "Pull": [
        ("Bent Over Row", "Dos", (50, 90), (6, 10)),
        ("Cable Wide-Grip Lat Pulldown", "Dos", (40, 70), (8, 12)),
        ("Lever Seated Row", "Dos", (40, 65), (8, 12)),
        ("Cable Standing Face Pull (with Rope)", "Epaules", (15, 30), (12, 15)),
        ("Barbell Curl", "Biceps", (20, 40), (8, 12)),
        ("Hammer Curl", "Biceps", (10, 20), (10, 12)),
    ],
    "Legs": [
        ("Full Squat", "Jambes", (60, 120), (5, 10)),
        ("Lever Seated Leg Press", "Jambes", (100, 200), (8, 12)),
        ("Romanian Deadlift", "Jambes", (50, 90), (8, 10)),
        ("Lever Leg Extension", "Jambes", (30, 60), (10, 15)),
        ("Lever Lying Leg Curl", "Jambes", (25, 50), (10, 12)),
        ("Lever Seated Calf Raise", "Mollets", (40, 80), (12, 20)),
    ],
}

# Planning hebdo : Push/Pull/Legs/Push/Pull (5 seances/semaine, parfois 4)
WEEK_PLAN = ["Push", "Pull", "Legs", "Push", "Pull"]


def generate_duration() -> str:
    """Genere une duree de seance realiste entre 50 et 100 minutes."""
    minutes = random.randint(50, 100)
    h = minutes // 60
    m = minutes % 60
    s = random.randint(0, 59)
    return f"{h:02d}:{m:02d}:{s:02d}"


def progressive_weight(base_min, base_max, week, total_weeks=12):
    """Simule une progression lineaire sur les semaines."""
    progress = week / total_weeks
    weight = base_min + (base_max - base_min) * progress
    # Ajouter du bruit
    weight *= random.uniform(0.95, 1.05)
    return round(weight / 2.5) * 2.5  # Arrondi au 2.5kg le plus proche


def generate_dataset():
    rows = []
    start_date = datetime(2025, 11, 10, 18, 0, 0)  # Debut mi-novembre
    total_weeks = 12

    for week in range(total_weeks):
        # Parfois sauter une seance (realisme)
        sessions_this_week = WEEK_PLAN if random.random() > 0.15 else WEEK_PLAN[:4]

        for day_idx, session_type in enumerate(sessions_this_week):
            # Date de la seance
            session_date = start_date + timedelta(weeks=week, days=day_idx * 2 if day_idx < 3 else day_idx * 2 - 1)
            # Varier l'heure
            session_date = session_date.replace(
                hour=random.choice([7, 8, 17, 18, 19]),
                minute=random.randint(0, 59),
                second=random.randint(0, 59),
            )

            title = session_type.lower()
            duration = generate_duration()
            exercises = PROGRAMS[session_type]

            for exercise_name, _muscle, (w_min, w_max), (r_min, r_max) in exercises:
                work_weight = progressive_weight(w_min, w_max, week, total_weeks)
                warmup_weight = round(work_weight * 0.5 / 2.5) * 2.5

                # 1 serie d'echauffement
                rows.append({
                    "Title": title,
                    "Date": session_date.strftime("%Y-%m-%d %H:%M:%S"),
                    "Duration": duration,
                    "Exercise": exercise_name,
                    "Superset id": "",
                    "Weight": warmup_weight,
                    "Reps": random.randint(12, 15),
                    "Distance": "",
                    "Time": "",
                    "Set Type": "WARMUP_SET",
                })

                # 3-4 series de travail
                nb_sets = random.choice([3, 3, 4])
                for set_idx in range(nb_sets):
                    # Legere fatigue sur les dernieres series
                    fatigue = max(0, set_idx - 1)
                    reps = random.randint(r_min, r_max) - fatigue
                    reps = max(r_min - 2, reps)

                    # Premiere serie parfois plus lourde (top set)
                    if set_idx == 0 and random.random() > 0.7:
                        set_weight = round((work_weight * 1.05) / 2.5) * 2.5
                        set_type = "TOP_SET"
                    else:
                        set_weight = work_weight
                        set_type = "NORMAL_SET"

                    rows.append({
                        "Title": title,
                        "Date": session_date.strftime("%Y-%m-%d %H:%M:%S"),
                        "Duration": duration,
                        "Exercise": exercise_name,
                        "Superset id": "",
                        "Weight": set_weight,
                        "Reps": reps,
                        "Distance": "",
                        "Time": "",
                        "Set Type": set_type,
                    })

    return rows


def main():
    rows = generate_dataset()
    output_path = Path(__file__).parent / "data" / "sample_data.csv"

    with open(output_path, "w", newline="", encoding="latin-1") as f:
        writer = csv.DictWriter(f, fieldnames=[
            " Title", "Date", "Duration", "Exercise", "Superset id",
            "Weight", "Reps", "Distance", "Time", "Set Type",
        ])
        writer.writeheader()
        for row in rows:
            row[" Title"] = row.pop("Title")
            writer.writerow(row)

    print(f"Dataset genere : {output_path}")
    print(f"  {len(rows)} lignes")

    # Stats rapides
    exercises = set(r["Exercise"] for r in rows)
    sessions = set(r["Date"] for r in rows)
    print(f"  {len(exercises)} exercices")
    print(f"  {len(sessions)} seances")


if __name__ == "__main__":
    main()
