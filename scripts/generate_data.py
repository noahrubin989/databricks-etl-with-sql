"""
Generate fake data for a fictional language-learning app.

Outputs (in ./data):
    courses/courses.csv             -> ingested by bronze.raw_courses (Streaming Table)
    lesson_attempts/batch_01.csv    -> ingested by bronze.raw_lesson_attempts (Streaming Table)
    lesson_attempts/batch_02.csv    -> upload LATER (Step 6) to show incremental refresh
    lesson_attempts/batch_03.csv    -> upload LATER (Step 7) to show TRIGGER ON UPDATE
    learner_updates/cdc_01.csv      -> bronze.raw_learner_updates -> silver.dim_learners (AUTO CDC)
                                       initial load: every learner as an INSERT
    learner_updates/cdc_02.csv      -> Step 8: upload LATER - updates, deletes, new sign-ups
    learner_updates/cdc_03.csv      -> Step 8: upload LAST - one late-arriving (older) event
    lesson_attempts/batch_04.csv    -> Step 9: upload after the SDP pipeline's first run
    learner_updates/cdc_04.csv      -> Step 9: upload with batch_04 - tier changes, a move,
                                       a deletion, two new sign-ups

About 1.5% of lesson attempts are deliberately "bad" (invalid scores, missing IDs,
etc.) so the quality expectations in Step 2 have something to catch.

The CDC feed uses its own random generator, so adding it didn't change the other files.
Rows in cdc_02 are shuffled: file order is NOT event order, so SEQUENCE BY must sort it out.

Uses only the Python standard library. Seeded, so every run produces identical files.

Usage (from the repo root):
    python scripts/generate_data.py
"""

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 42
OUT_DIR = Path(__file__).resolve().parent.parent / "data"

NUM_LEARNERS = 200
BAD_ROW_RATE = 0.015

# (country, native_language)
COUNTRIES = [
    ("Australia", "English"),
    ("New Zealand", "English"),
    ("England", "English"),
    ("Ireland", "English"),
    ("South Africa", "Afrikaans"),
    ("India", "Hindi"),
    ("Japan", "Japanese"),
    ("France", "French"),
    ("Argentina", "Spanish"),
    ("Spain", "Spanish"),
    ("Brazil", "Portuguese"),
    ("Italy", "Italian"),
    ("Germany", "German"),
    ("Fiji", "Fijian"),
    ("South Korea", "Korean"),
]

FIRST_NAMES = [
    "Liam", "Olivia", "Noah", "Ava", "Jack", "Mia", "Aroha", "Tane", "Siosaia", "Mele",
    "Arjun", "Priya", "Rohan", "Ananya", "Haruto", "Yui", "Sora", "Hina", "Lucas", "Chloe",
    "Mateo", "Sofia", "Santiago", "Valentina", "Thiago", "Ana", "Giulia", "Marco", "Lena",
    "Felix", "Ji-woo", "Min-jun", "Seo-yeon", "Pieter", "Annika", "Sean", "Aoife", "Ella",
    "Tom", "Grace", "Isla", "Finn", "Ruby", "Leo", "Zara", "Kai", "Maya", "Eli", "Nina", "Sam",
]

LAST_NAMES = [
    "Smith", "Williams", "Brown", "Taylor", "Walker", "Ngata", "Parata", "Vunipola",
    "Naivalu", "Sharma", "Patel", "Iyer", "Sato", "Suzuki", "Tanaka", "Martin", "Dubois",
    "Garcia", "Fernandez", "Lopez", "Silva", "Santos", "Rossi", "Bianchi", "Muller",
    "Schmidt", "Kim", "Park", "Lee", "van der Merwe", "Botha", "Murphy", "OBrien",
    "Kelly", "Jones", "Wilson", "Thompson", "Davies", "Evans", "Clarke",
]

# language -> (course code prefix, levels offered)
LANGUAGES = {
    "Spanish":    ("ES", ["A1", "A2", "B1", "B2"]),
    "French":     ("FR", ["A1", "A2", "B1", "B2"]),
    "Japanese":   ("JA", ["A1", "A2", "B1"]),
    "Italian":    ("IT", ["A1", "A2", "B1"]),
    "German":     ("DE", ["A1", "A2", "B1"]),
    "Portuguese": ("PT", ["A1", "A2"]),
    "Korean":     ("KO", ["A1", "A2"]),
    "Mandarin":   ("ZH", ["A1", "A2"]),
}

LEVEL_THEMES = {
    "A1": "First Steps",
    "A2": "Everyday Conversations",
    "B1": "Travel and Culture",
    "B2": "Confident Communication",
}

DEVICES = ["ios", "android", "web"]

# (filename, first day, last day, number of rows)
BATCHES = [
    ("batch_01.csv", date(2026, 9, 1), date(2026, 10, 31), 5000),
    ("batch_02.csv", date(2026, 11, 1), date(2026, 11, 15), 1000),
    ("batch_03.csv", date(2026, 11, 16), date(2026, 11, 21), 300),
    ("batch_04.csv", date(2026, 11, 22), date(2026, 11, 30), 400),
]


def make_learners(rng):
    learners = []
    for learner_id in range(1, NUM_LEARNERS + 1):
        country, native_language = rng.choice(COUNTRIES)
        signup = date(2025, 1, 1) + timedelta(days=rng.randint(0, 600))
        learners.append({
            "learner_id": learner_id,
            "first_name": rng.choice(FIRST_NAMES),
            "last_name": rng.choice(LAST_NAMES),
            "country": country,
            "native_language": native_language,
            "signup_date": signup.isoformat(),
            "subscription_tier": rng.choices(["free", "premium"], weights=[70, 30])[0],
        })
    return learners


def make_courses(rng):
    courses = []
    for language, (code, levels) in LANGUAGES.items():
        for level in levels:
            courses.append({
                "course_id": f"{code}-{level}",
                "language": language,
                "level": level,
                "course_name": f"{language} {level}: {LEVEL_THEMES[level]}",
                "total_lessons": rng.choice([20, 25, 30, 40]),
            })
    return courses


def assign_enrolments(rng, learners, courses):
    """Each learner studies 1-2 courses, never in their native language."""
    enrolments = {}
    for learner in learners:
        options = [c for c in courses if c["language"] != learner["native_language"]]
        enrolments[learner["learner_id"]] = rng.sample(options, k=rng.choice([1, 1, 2]))
    return enrolments


def random_timestamp(rng, start, end):
    day = start + timedelta(days=rng.randint(0, (end - start).days))
    return datetime(day.year, day.month, day.day,
                    rng.randint(6, 23), rng.randint(0, 59), rng.randint(0, 59))


def make_good_attempt(rng, attempt_id, learners, activity, enrolments, start, end):
    learner = rng.choices(learners, weights=activity)[0]
    course = rng.choice(enrolments[learner["learner_id"]])
    score = max(0, min(100, int(rng.gauss(75, 15))))
    return {
        "attempt_id": attempt_id,
        "learner_id": learner["learner_id"],
        "course_id": course["course_id"],
        "lesson_number": rng.randint(1, course["total_lessons"]),
        "attempted_at": random_timestamp(rng, start, end).isoformat(sep=" "),
        "score": score,
        "minutes_spent": rng.randint(3, 25),
        "completed": "true" if score >= 60 else "false",
        "device": rng.choice(DEVICES),
    }


def make_bad(rng, row):
    """Corrupt a good row in one of several realistic ways."""
    problem = rng.choice([
        "missing_learner", "score_too_high", "negative_score",
        "negative_minutes", "future_date", "unknown_learner",
    ])
    if problem == "missing_learner":
        row["learner_id"] = ""
    elif problem == "score_too_high":
        row["score"] = rng.choice([101, 150, 999])
    elif problem == "negative_score":
        row["score"] = rng.choice([-1, -20])
    elif problem == "negative_minutes":
        row["minutes_spent"] = rng.choice([-5, -30])
    elif problem == "future_date":
        row["attempted_at"] = "2027-06-15 09:00:00"
    elif problem == "unknown_learner":
        row["learner_id"] = 9999  # no such learner in learners.csv
    return row


def make_learner_cdc(learners):
    """
    Simulate the change feed from the app's learner database.
    Returns (cdc_01, cdc_02, cdc_03) lists of rows with `operation` and `updated_at` columns.
    """
    rng = random.Random(SEED + 1)  # separate generator so existing files stay identical
    current = {l["learner_id"]: dict(l) for l in learners}  # source DB state as we replay changes

    def event(learner_id, operation, ts):
        return {**current[learner_id], "operation": operation, "updated_at": ts.isoformat(sep=" ")}

    def flip_tier(learner_id):
        row = current[learner_id]
        row["subscription_tier"] = "premium" if row["subscription_tier"] == "free" else "free"

    def move_country(learner_id):
        row = current[learner_id]  # native_language stays: moving doesn't change your mother tongue
        row["country"] = rng.choice([c for c, _ in COUNTRIES if c != row["country"]])

    def ts_on(day, hour):
        return datetime(day.year, day.month, day.day, hour, rng.randint(0, 59), rng.randint(0, 59))

    # --- cdc_01: initial load, every learner INSERTed at their signup time
    cdc_01 = []
    for l in learners:
        signup = date.fromisoformat(l["signup_date"])
        cdc_01.append(event(l["learner_id"], "INSERT", random_timestamp(rng, signup, signup)))

    # --- cdc_02: a few weeks of changes in November 2026
    start, end = date(2026, 11, 1), date(2026, 11, 25)
    ids = rng.sample(sorted(current), 27)
    tier_ids, move_ids, delete_ids = ids[:15], ids[15:20], ids[20:23]
    double_id, late_id, rename_id, bad_id = ids[23:27]
    cdc_02 = []

    for lid in tier_ids:       # upgrades / downgrades
        flip_tier(lid)
        cdc_02.append(event(lid, "UPDATE", random_timestamp(rng, start, end)))

    for lid in move_ids:       # learner moved country
        move_country(lid)
        cdc_02.append(event(lid, "UPDATE", random_timestamp(rng, start, end)))

    for lid in delete_ids:     # account deleted (row carries last known values)
        cdc_02.append(event(lid, "DELETE", random_timestamp(rng, start, end)))

    # two changes to the SAME learner in one file: upgrade on 5 Nov, downgrade on 20 Nov
    flip_tier(double_id)
    cdc_02.append(event(double_id, "UPDATE", ts_on(date(2026, 11, 5), 9)))
    flip_tier(double_id)
    cdc_02.append(event(double_id, "UPDATE", ts_on(date(2026, 11, 20), 18)))

    # surname change only (useful if you exclude last_name from TRACK HISTORY ON)
    current[rename_id]["last_name"] = rng.choice([n for n in LAST_NAMES if n != current[rename_id]["last_name"]])
    cdc_02.append(event(rename_id, "UPDATE", random_timestamp(rng, start, end)))

    # late arrival: tier change happened 8 Nov but only reaches us in cdc_03;
    # the 20 Nov country move (which already reflects the new tier) arrives first in cdc_02
    flip_tier(late_id)
    late_event = event(late_id, "UPDATE", ts_on(date(2026, 11, 8), 12))
    move_country(late_id)
    cdc_02.append(event(late_id, "UPDATE", ts_on(date(2026, 11, 20), 14)))

    def sign_up(learner_id, first_day, last_day):
        country, native_language = rng.choice(COUNTRIES)
        signup_ts = random_timestamp(rng, first_day, last_day)
        current[learner_id] = {
            "learner_id": learner_id,
            "first_name": rng.choice(FIRST_NAMES),
            "last_name": rng.choice(LAST_NAMES),
            "country": country,
            "native_language": native_language,
            "signup_date": signup_ts.date().isoformat(),
            "subscription_tier": rng.choices(["free", "premium"], weights=[70, 30])[0],
        }
        return event(learner_id, "INSERT", signup_ts)

    # new sign-ups: learners 201-205
    for lid in range(NUM_LEARNERS + 1, NUM_LEARNERS + 6):
        cdc_02.append(sign_up(lid, start, end))

    # one bad row: no updated_at (SEQUENCE BY can't handle NULLs)
    bad = event(bad_id, "UPDATE", random_timestamp(rng, start, end))
    bad["updated_at"] = ""
    cdc_02.append(bad)

    rng.shuffle(cdc_02)  # file order != event order

    # --- cdc_03: the late-arriving event
    cdc_03 = [late_event]

    # --- cdc_04: end-of-November changes for the SDP pipeline's incremental run (Step 9)
    start, end = date(2026, 11, 26), date(2026, 11, 30)  # after every cdc_02 event
    ids = rng.sample([lid for lid in sorted(current) if lid not in delete_ids], 7)
    cdc_04 = []

    for lid in ids[:5]:        # upgrades / downgrades
        flip_tier(lid)
        cdc_04.append(event(lid, "UPDATE", random_timestamp(rng, start, end)))

    move_country(ids[5])       # one move
    cdc_04.append(event(ids[5], "UPDATE", random_timestamp(rng, start, end)))

    cdc_04.append(event(ids[6], "DELETE", random_timestamp(rng, start, end)))  # one closure

    for lid in (NUM_LEARNERS + 6, NUM_LEARNERS + 7):  # learners 206-207
        cdc_04.append(sign_up(lid, start, end))

    return cdc_01, cdc_02, cdc_03, cdc_04


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows):>5} rows -> {path.relative_to(OUT_DIR.parent)}")


def main():
    rng = random.Random(SEED)

    learners = make_learners(rng)
    courses = make_courses(rng)
    enrolments = assign_enrolments(rng, learners, courses)
    # Some learners are far more active than others
    activity = [rng.choice([1, 2, 4, 8]) for _ in learners]

    write_csv(OUT_DIR / "courses" / "courses.csv", courses)

    attempt_id = 1
    for filename, start, end, count in BATCHES:
        rows = []
        for _ in range(count):
            row = make_good_attempt(rng, attempt_id, learners, activity, enrolments, start, end)
            if rng.random() < BAD_ROW_RATE:
                row = make_bad(rng, row)
            rows.append(row)
            attempt_id += 1
        write_csv(OUT_DIR / "lesson_attempts" / filename, rows)

    for i, rows in enumerate(make_learner_cdc(learners), start=1):
        write_csv(OUT_DIR / "learner_updates" / f"cdc_{i:02d}.csv", rows)


if __name__ == "__main__":
    main()
