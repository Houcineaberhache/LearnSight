
"""
LearnSight - ML Reports PostgreSQL Import

Imports model evaluation metrics and feature importance
without dropping existing PostgreSQL tables.

Safe for repeated Airflow executions.
"""

import csv
import os
from pathlib import Path

import psycopg2


# ============================================================
# Configuration
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

REPORTS_DIR = Path(
    os.getenv(
        "ML_REPORTS_DIR",
        str(PROJECT_ROOT / "spark" / "reports")
    )
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "learnsight"),
    "user": os.getenv("POSTGRES_USER", "learnsight"),
    "password": os.environ["POSTGRES_PASSWORD"],
}


# ============================================================
# Table schemas
# ============================================================

CREATE_METRICS_TABLE = """
CREATE TABLE IF NOT EXISTS gold_ml_metrics (
    model_name TEXT NOT NULL,
    cutoff_week INTEGER NOT NULL,
    test_period TEXT NOT NULL,
    pr_auc DOUBLE PRECISION,
    roc_auc DOUBLE PRECISION,
    precision DOUBLE PRECISION,
    recall DOUBLE PRECISION,
    f1 DOUBLE PRECISION,
    tp INTEGER,
    fp INTEGER,
    fn INTEGER,
    tn INTEGER,

    PRIMARY KEY (
        model_name,
        cutoff_week,
        test_period
    )
);
"""

CREATE_IMPORTANCE_TABLE = """
CREATE TABLE IF NOT EXISTS gold_feature_importance (
    model_name TEXT NOT NULL,
    feature TEXT NOT NULL,
    importance DOUBLE PRECISION NOT NULL
        CHECK (importance BETWEEN 0 AND 1),

    PRIMARY KEY (model_name, feature)
);
"""

METRICS_COLUMNS = [
    "model_name",
    "cutoff_week",
    "test_period",
    "pr_auc",
    "roc_auc",
    "precision",
    "recall",
    "f1",
    "tp",
    "fp",
    "fn",
    "tn",
]

IMPORTANCE_COLUMNS = [
    "model_name",
    "feature",
    "importance",
]


# ============================================================
# CSV validation
# ============================================================

def validate_csv(file_path, expected_columns):
    if not file_path.is_file():
        raise FileNotFoundError(
            f"CSV file not found: {file_path}"
        )

    with file_path.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:
        reader = csv.DictReader(file)

        if reader.fieldnames != expected_columns:
            raise ValueError(
                f"Invalid columns in {file_path.name}. "
                f"Expected: {expected_columns}. "
                f"Found: {reader.fieldnames}"
            )

        row_count = sum(1 for _ in reader)

        if row_count == 0:
            raise ValueError(
                f"Empty CSV file: {file_path.name}"
            )

    return row_count


# ============================================================
# PostgreSQL import
# ============================================================

def main():
    metrics_file = REPORTS_DIR / "gold_ml_metrics.csv"
    importance_file = (
        REPORTS_DIR / "gold_feature_importance.csv"
    )

    # Validate both files before modifying PostgreSQL.
    metrics_count = validate_csv(
        metrics_file, METRICS_COLUMNS
    )

    importance_count = validate_csv(
        importance_file, IMPORTANCE_COLUMNS
    )

    conn = psycopg2.connect(**DB_CONFIG)

    try:
        # Both imports run inside a single transaction.
        with conn:
            with conn.cursor() as cursor:

                cursor.execute(CREATE_METRICS_TABLE)
                cursor.execute(CREATE_IMPORTANCE_TABLE)

                # Preserve tables and dependent SQL views.
                cursor.execute("""
                    TRUNCATE TABLE
                        gold_ml_metrics,
                        gold_feature_importance;
                """)

                with metrics_file.open(
                    "r", encoding="utf-8-sig"
                ) as file:
                    cursor.copy_expert(
                        """
                        COPY gold_ml_metrics (
                            model_name,
                            cutoff_week,
                            test_period,
                            pr_auc,
                            roc_auc,
                            precision,
                            recall,
                            f1,
                            tp,
                            fp,
                            fn,
                            tn
                        )
                        FROM STDIN
                        WITH (FORMAT CSV, HEADER TRUE);
                        """,
                        file,
                    )

                with importance_file.open(
                    "r", encoding="utf-8-sig"
                ) as file:
                    cursor.copy_expert(
                        """
                        COPY gold_feature_importance (
                            model_name,
                            feature,
                            importance
                        )
                        FROM STDIN
                        WITH (FORMAT CSV, HEADER TRUE);
                        """,
                        file,
                    )

                # Verify imported row counts.
                cursor.execute(
                    "SELECT COUNT(*) FROM gold_ml_metrics"
                )
                actual_metrics = cursor.fetchone()[0]

                cursor.execute(
                    "SELECT COUNT(*) FROM gold_feature_importance"
                )
                actual_importance = cursor.fetchone()[0]

                if actual_metrics != metrics_count:
                    raise RuntimeError(
                        "ML metrics row count mismatch"
                    )

                if actual_importance != importance_count:
                    raise RuntimeError(
                        "Feature importance row count mismatch"
                    )

        print("ML reports imported successfully.")
        print(f"gold_ml_metrics: {actual_metrics} rows")
        print(
            f"gold_feature_importance: "
            f"{actual_importance} rows"
        )

    finally:
        conn.close()


if __name__ == "__main__":
    main()
