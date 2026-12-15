"""
Tests d'intégrité des DAGs LearnSight (Étudiante 4).

Vérifie que :
  - tous les DAGs se chargent sans erreur d'import ;
  - le DAG hebdomadaire contient les bonnes étapes, dans le bon ordre
    (y compris export_to_postgres) ;
  - les retries, callbacks et le scheduling hebdomadaire sont configurés ;
  - les tâches Spark embarquent les bons --packages et pointent vers des scripts existants.

Ces tests lisent directement le DagBag et ne nécessitent pas de base Airflow initialisée.

Lancement dans le conteneur Airflow :
  docker compose exec -e DAGS_DIR=/opt/airflow/dags airflow-scheduler \
      python /opt/airflow/tests/test_dag_integrity.py
"""
import os
from pathlib import Path

from airflow.models import DagBag

TESTS_DIR = Path(__file__).resolve().parent
DAGS_DIR = Path(os.getenv("DAGS_DIR", TESTS_DIR.parent / "dags"))

EXPECTED_ORDER = [
    "start",
    "check_data",
    "bronze_to_silver",
    "validate_silver",
    "silver_to_gold",
    "compute_features",
    "run_predictions",
    "publish_gold",
    "quality_checks",
    "export_to_postgres",
    "init_dashboard_sample",
    "import_ml_reports",
    "end",
]

SPARK_TASKS = {
    "bronze_to_silver": ("lakehouse", "silver/bronze_to_silver.py"),
    "validate_silver": ("lakehouse", "silver/validate_silver.py"),
    "silver_to_gold": ("lakehouse", "gold/silver_to_gold.py"),
    "compute_features": ("spark", "features/compute_features.py"),
    "run_predictions": ("spark", "ml/run_predictions.py"),
    "publish_gold": ("spark", "ml/publish_predictions.py"),
    "quality_checks": ("lakehouse", "gold/quality_checks.py"),
    "export_to_postgres": ("lakehouse", "gold/export_to_postgres.py"),
}

REQUIRED_PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0",
    "org.postgresql:postgresql:42.7.4",
]


def _resolve_root(kind: str) -> Path:
    env_var = "LAKEHOUSE_DIR" if kind == "lakehouse" else "SPARK_DIR"
    if os.getenv(env_var):
        return Path(os.environ[env_var])
    candidates = (
        [Path("/opt/airflow/lakehouse"), TESTS_DIR.parents[1] / "lakehouse"]
        if kind == "lakehouse"
        else [Path("/opt/airflow/jobs"), TESTS_DIR.parents[1] / "spark"]
    )
    for path in candidates:
        if path.exists():
            return path
    return candidates[-1]


def get_dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def get_weekly_dag(dagbag=None):
    """Return the DAG from the DagBag without querying the Airflow metadata DB."""
    dagbag = dagbag or get_dagbag()
    assert "learnsight_weekly" in dagbag.dags, "Le DAG learnsight_weekly est introuvable"
    return dagbag.dags["learnsight_weekly"]


def test_no_import_errors():
    dagbag = get_dagbag()
    assert dagbag.import_errors == {}, f"Erreurs d'import : {dagbag.import_errors}"


def test_weekly_dag_structure():
    dag = get_weekly_dag()
    assert {t.task_id for t in dag.tasks} == set(EXPECTED_ORDER)
    for previous, following in zip(EXPECTED_ORDER, EXPECTED_ORDER[1:]):
        assert following in dag.get_task(previous).downstream_task_ids, (
            f"{previous} doit être suivi de {following}"
        )


def test_weekly_dag_retries_and_schedule():
    dag = get_weekly_dag()
    assert dag.default_args["retries"] >= 2
    assert dag.default_args.get("retry_exponential_backoff") is True
    assert callable(dag.default_args.get("on_failure_callback"))
    assert callable(dag.default_args.get("on_retry_callback"))
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.schedule_interval == "@weekly"


def test_spark_submit_packages():
    dag = get_weekly_dag()
    for task_id in SPARK_TASKS:
        cmd = dag.get_task(task_id).bash_command
        assert "spark-submit" in cmd, f"{task_id} doit appeler spark-submit"
        assert "--conf spark.jars.ivy=/tmp/.ivy" in cmd, f"{task_id} doit définir spark.jars.ivy"
        assert "--date {{ ds }}" in cmd, f"{task_id} doit transmettre --date {{{{ ds }}}}"
        for pkg in REQUIRED_PACKAGES:
            assert pkg in cmd, f"{task_id} doit inclure le package {pkg}"


def test_referenced_scripts_exist():
    roots = {
        "lakehouse": _resolve_root("lakehouse"),
        "spark": _resolve_root("spark"),
    }
    for task_id, (kind, rel_path) in SPARK_TASKS.items():
        script = roots[kind] / rel_path
        assert script.is_file(), f"Script manquant pour {task_id} : {script}"


if __name__ == "__main__":
    tests = (
        test_no_import_errors,
        test_weekly_dag_structure,
        test_weekly_dag_retries_and_schedule,
        test_spark_submit_packages,
        test_referenced_scripts_exist,
    )
    for test in tests:
        test()
        print(f"OK  {test.__name__}")
    print("Tous les tests passent.")
