
"""
LearnSight - Dashboard Sample Initialization

Loads the static 500-enrollment sample into PostgreSQL.

Only modifies dashboard_sample_2014j.
Does not modify any Gold table.
"""

import csv
import os
from pathlib import Path

import psycopg2

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SAMPLE_FILE = Path(
    os.getenv(
        "DASHBOARD_SAMPLE_FILE",
        str(
            PROJECT_ROOT
            / "lakehouse"
            / "sample"
            / "sampled_500_2014J.csv"
        ),
    )
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "learnsight"),
    "user": os.getenv("POSTGRES_USER", "learnsight"),
    "password": os.environ["POSTGRES_PASSWORD"],
}

EXPECTED_COLUMNS = [
    "code_module",
    "code_presentation",
    "id_student",
]

def main():

    # Validate the CSV before modifying PostgreSQL.
    with SAMPLE_FILE.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:

        reader = csv.DictReader(file)

        if reader.fieldnames != EXPECTED_COLUMNS:
            raise ValueError("Invalid sample CSV columns")

        rows = [
            (
                row["code_module"],
                row["code_presentation"],
                int(row["id_student"]),
            )
            for row in reader
        ]

    if len(rows) != 500:
        raise ValueError("Expected exactly 500 enrollments")

    if len(set(rows)) != 500:
        raise ValueError("Duplicate enrollment keys detected")

    if any(row[1] != "2014J" for row in rows):
        raise ValueError("Expected only 2014J enrollments")

    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn:
            with conn.cursor() as cursor:

                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS
                    public.dashboard_sample_2014j (
                        code_module TEXT NOT NULL,
                        code_presentation TEXT NOT NULL
                            CHECK (code_presentation = '2014J'),
                        id_student INTEGER NOT NULL,

                        PRIMARY KEY (
                            code_module,
                            code_presentation,
                            id_student
                        )
                    );
                """)

                # Refresh only the dashboard sample table.
                cursor.execute("""
                    TRUNCATE TABLE
                    public.dashboard_sample_2014j;
                """)

                cursor.executemany("""
                    INSERT INTO public.dashboard_sample_2014j (
                        code_module,
                        code_presentation,
                        id_student
                    )
                    VALUES (%s, %s, %s);
                """, rows)

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM public.dashboard_sample_2014j;
                """)

                count = cursor.fetchone()[0]

                if count != 500:
                    raise RuntimeError("Sample row count mismatch")

        print("Dashboard sample initialized successfully.")
        print(f"dashboard_sample_2014j: {count} rows")
        print("Gold tables were not modified.")

    finally:
        conn.close()

if __name__ == "__main__":
    main()