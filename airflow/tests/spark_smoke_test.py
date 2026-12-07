"""
Test minimal Spark (Étudiante 4).

Vérifie que spark-submit, lancé depuis le conteneur Airflow, atteint le cluster
Spark (spark-master + spark-worker) et qu'un job Spark SQL s'exécute sur les
executors.

Calcule la somme des carrés de 1 à 100. Résultat attendu : 338350.

Note : on utilise Spark SQL (JVM) et non un RDD Python, car l'image Spark
embarque Python 3.12 alors que l'image Airflow utilise Python 3.11. PySpark
interdit des versions Python mineures différentes entre driver et workers.
Les scripts du DAG qui ont besoin de Python s'exécutent en local[2] ou côté
driver, donc ce test vérifie bien le chemin Airflow -> cluster.

Lancement :
  docker compose cp airflow/tests/spark_smoke_test.py airflow-scheduler:/tmp/spark_smoke_test.py
  docker compose exec airflow-scheduler spark-submit \\
      --master spark://spark-master:7077 /tmp/spark_smoke_test.py --date 2026-11-22
"""
import argparse

from pyspark.sql import SparkSession, functions as F

EXPECTED = 338350


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Date d'exécution YYYY-MM-DD")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("learnsight_spark_smoke_test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    total = (
        spark.range(1, 101)
        .select(F.sum(F.col("id") * F.col("id")).alias("total"))
        .collect()[0]["total"]
    )

    print(f"[SMOKE TEST] date={args.date} somme des carres de 1 a 100 = {total}")
    spark.stop()

    if total != EXPECTED:
        raise SystemExit(f"[SMOKE TEST] ECHEC : attendu {EXPECTED}, obtenu {total}")
    print("[SMOKE TEST] OK : Airflow -> Spark fonctionne")


if __name__ == "__main__":
    main()
