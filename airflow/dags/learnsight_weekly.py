"""
DAG principal LearnSight : pipeline hebdomadaire (Étudiante 4).

Orchestre de bout en bout le Lakehouse (Étudiant 2) et le module Spark/ML
(Étudiant 3) :
  start -> check_data -> bronze_to_silver -> validate_silver -> silver_to_gold
        -> compute_features -> run_predictions -> publish_gold -> quality_checks
        -> export_to_postgres -> end

Contrat pour chaque script Spark :
  - accepte l'argument  --date YYYY-MM-DD  (date d'exécution du DAG)
  - code de retour 0 = succès, autre valeur = échec

Mode strict : si LEARNSIGHT_STRICT=1, un script manquant fait échouer l'étape.
"""
from __future__ import annotations

import logging
import os
import socket
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# Configuration résolue depuis l'environnement (voir docker-compose.yml)
SPARK_MASTER = os.getenv("SPARK_MASTER_URL_FOR_AIRFLOW", "spark://spark-master:7077")
STRICT = os.getenv("LEARNSIGHT_STRICT", "0")
STATIC_DIR = os.getenv("STATIC_DIR", "/opt/data/processed")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SOURCE_MODE = os.getenv("LEARNSIGHT_SOURCE", "csv")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

# Dépendances Spark nécessaires pour Kafka, S3A (MinIO), Apache Hudi et PostgreSQL (Superset)
SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,"
    "org.postgresql:postgresql:42.7.4"
)

# Dossiers montés dans le conteneur Airflow (voir docker-compose.yml)
LAKEHOUSE_DIR = os.getenv("LAKEHOUSE_DIR", "/opt/airflow/lakehouse")  # ./lakehouse (Étudiant 2)
SPARK_DIR = os.getenv("SPARK_DIR", "/opt/airflow/jobs")             # ./spark     (Étudiant 3)


def _parse_host_port(target: str, default_port: int) -> tuple[str, int]:
    """Extrait (host, port) depuis une URL ou une chaîne host:port."""
    if "://" in target:
        parsed = urlparse(target)
        return parsed.hostname or "localhost", parsed.port or default_port
    host, _, port_str = target.partition(":")
    return host or "localhost", int(port_str) if port_str else default_port


def check_preconditions(**context) -> None:
    """Vérifie la présence des CSV OULAD et la joignabilité de MinIO, Kafka, Spark et PostgreSQL."""
    ds = context.get("ds")
    log.info("Vérification des préconditions LearnSight pour date=%s (source=%s)", ds, SOURCE_MODE)

    required_csvs = ["assessments.csv", "studentInfo.csv", "studentRegistration.csv"]
    if SOURCE_MODE == "csv":
        required_csvs.extend(["studentVle.csv", "studentAssessment.csv", "student_target_labels.csv"])

    static_path = Path(STATIC_DIR)
    missing = []
    for filename in required_csvs:
        file_path = static_path / filename
        if not file_path.is_file() or file_path.stat().st_size == 0:
            missing.append(str(file_path))

    if missing:
        raise RuntimeError(f"Fichiers de données manquants ou vides : {', '.join(missing)}")
    log.info("Données statiques OK dans %s (%d fichiers vérifiés)", STATIC_DIR, len(required_csvs))

    services = [
        ("MinIO", *_parse_host_port(MINIO_ENDPOINT, 9000)),
        ("Kafka", *_parse_host_port(KAFKA_BOOTSTRAP_SERVERS.split(",")[0].strip(), 9092)),
        ("Spark Master", *_parse_host_port(SPARK_MASTER, 7077)),
        ("PostgreSQL", POSTGRES_HOST, POSTGRES_PORT),
    ]
    unreachable = []
    for name, host, port in services:
        try:
            with socket.create_connection((host, port), timeout=5):
                log.info("Service %s joignable (%s:%d)", name, host, port)
        except OSError as exc:
            unreachable.append(f"{name} ({host}:{port}): {exc}")

    if unreachable:
        raise RuntimeError(f"Services injoignables : {'; '.join(unreachable)}")


def notify_retry(context) -> None:
    """Journalise chaque nouvelle tentative suite à une erreur transitoire."""
    ti = context["task_instance"]
    log.warning(
        "RETRY pipeline LearnSight | dag=%s | task=%s | try=%s | date=%s | logs=%s",
        ti.dag_id,
        ti.task_id,
        ti.try_number,
        context.get("ds"),
        ti.log_url,
    )


def notify_failure(context) -> None:
    """Appelée par Airflow quand une étape échoue définitivement (après les retries)."""
    ti = context["task_instance"]
    log.error(
        "ECHEC pipeline LearnSight | dag=%s | task=%s | date=%s | logs=%s",
        ti.dag_id,
        ti.task_id,
        context.get("ds"),
        ti.log_url,
    )


def spark_job(task_id: str, script_path: str, owner: str, env=None) -> BashOperator:
    """Crée une étape qui lance un script Spark via spark-submit, ou échoue en mode strict."""
    command = f"""
set -euo pipefail
SCRIPT="{script_path}"
if [ -f "$SCRIPT" ]; then
  echo "[$(date -Iseconds)] Lancement de $SCRIPT pour la date {{{{ ds }}}}"
  spark-submit \\
    --master {SPARK_MASTER} \\
    --packages {SPARK_PACKAGES} \\
    --conf spark.jars.ivy=/tmp/.ivy \\
    "$SCRIPT" --date {{{{ ds }}}}
  echo "[$(date -Iseconds)] Succès de $SCRIPT"
else
  echo "[PLACEHOLDER] $SCRIPT n'existe pas encore ({owner})"
  if [ "{STRICT}" = "1" ]; then
    echo "Mode strict actif : échec"
    exit 1
  fi
fi
"""
    return BashOperator(task_id=task_id, bash_command=command, env=env, append_env=True)


default_args = {
    "owner": "learnsight",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "max_retry_delay": timedelta(minutes=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
    "on_retry_callback": notify_retry,
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="learnsight_weekly",
    description="Pipeline hebdomadaire : Silver -> Gold -> features -> prédictions -> Gold",
    start_date=datetime(2026, 11, 1),
    schedule="@weekly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["learnsight", "weekly"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_data = PythonOperator(
        task_id="check_data",
        python_callable=check_preconditions,
    )

    # --- Étudiant 2 : Lakehouse ---
    bronze_to_silver = spark_job(
        "bronze_to_silver", f"{LAKEHOUSE_DIR}/silver/bronze_to_silver.py", "Étudiant 2"
    )
    validate_silver = spark_job(
        "validate_silver", f"{LAKEHOUSE_DIR}/silver/validate_silver.py", "Étudiant 2"
    )
    silver_to_gold = spark_job(
        "silver_to_gold", f"{LAKEHOUSE_DIR}/gold/silver_to_gold.py", "Étudiant 2"
    )

    # --- Étudiant 3 : Spark & ML ---
    compute_features = spark_job(
        "compute_features", f"{SPARK_DIR}/features/compute_features.py", "Étudiant 3"
    )
    run_predictions = spark_job(
        "run_predictions", f"{SPARK_DIR}/ml/run_predictions.py", "Étudiant 3"
    )
    publish_gold = spark_job(
        "publish_gold", f"{SPARK_DIR}/ml/publish_predictions.py", "Étudiant 3"
    )

    # --- Étudiant 2 : contrôles finaux sur Gold ---
    quality_checks = spark_job(
        "quality_checks", f"{LAKEHOUSE_DIR}/gold/quality_checks.py", "Étudiant 2"
    )

    # --- Étudiant 4 : publication des Gold vers PostgreSQL pour Superset ---
    export_to_postgres = spark_job(
        "export_to_postgres", f"{LAKEHOUSE_DIR}/gold/export_to_postgres.py", "Étudiant 2"
    )

    init_dashboard_sample = BashOperator(
        task_id="init_dashboard_sample",
        bash_command="python /opt/airflow/dashboard_scripts/init_dashboard_sample.py",
        env={
            "DASHBOARD_SAMPLE_FILE": "/opt/airflow/lakehouse/sample/sampled_500_2014J.csv"
        },
        append_env=True,
    )

    import_ml_reports = BashOperator(
        task_id="import_ml_reports",
        bash_command="python /opt/airflow/dashboard_scripts/import_ml_reports.py",
        env={"ML_REPORTS_DIR": "/opt/airflow/jobs/reports"},
        append_env=True,
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> check_data
        >> bronze_to_silver
        >> validate_silver
        >> silver_to_gold
        >> compute_features
        >> run_predictions
        >> publish_gold
        >> quality_checks
        >> export_to_postgres
        >> init_dashboard_sample
        >> import_ml_reports
        >> end
    )
