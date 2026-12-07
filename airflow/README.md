# Airflow & Integration (Student 4)

Orchestration du pipeline hebdomadaire LearnSight avec Apache Airflow.

## Pipeline

```text
start
  -> check_data              (CSV OULAD + MinIO + Kafka + Spark + PostgreSQL joignables)
  -> bronze_to_silver        (Etudiant 2 : Kafka -> Bronze -> Silver Hudi)
  -> validate_silver         (Etudiant 2 : controles Silver)
  -> silver_to_gold          (Etudiant 2 : gold_weekly_engagement)
  -> compute_features        (Etudiant 3 : features_w8.csv)
  -> run_predictions         (Etudiant 3 : scores_w8.csv)
  -> publish_gold            (Etudiant 3 : gold_risk_predictions)
  -> quality_checks          (Etudiant 2 : controles Gold)
  -> export_to_postgres      (Gold -> PostgreSQL pour Superset)
  -> end
```

Le DAG est `learnsight_weekly` (`airflow/dags/learnsight_weekly.py`).

- Planning : `@weekly`
- `catchup=False`, `max_active_runs=1`
- 2 retries avec backoff exponentiel, timeout de 45 min par tache
- Callbacks `on_retry_callback` / `on_failure_callback` (logs Airflow)
- Chaque script Spark recoit `--date {{ ds }}`

## Image Airflow & Spark

L'image Airflow est construite en deux etapes (`docker/airflow/Dockerfile`) :

1. `apache/airflow:2.8.1-python3.11` pour Airflow ;
2. copie de la distribution Spark **3.5.6** depuis l'image cluster
   `bitnamilegacy/spark:3.5` vers `/opt/spark`.

Ainsi le client `spark-submit` et les jars ont exactement la meme version que
`spark-master` / `spark-worker` (pas de `serialVersionUID` incompatible), sans
telecharger le gros paquet PySpark via pip.

Le DAG lance les jobs avec `BashOperator` + `spark-submit`. Les scripts ML qui
utilisent des fonctions Python forcent `local[2]` (driver et executor dans le
conteneur Airflow, Python 3.11). Les jobs Lakehouse utilisent Spark SQL sur le
cluster (JVM), ce qui evite le conflit Python 3.11 (Airflow) / 3.12 (image Spark).

## Prerequis

- Docker Desktop + Docker Compose
- Les CSV nettoyes dans `data/processed/`
- Images Spark (`bitnamilegacy/spark:3.5`, Spark 3.5.6) / MinIO / PostgreSQL disponibles

## Demarrage

Depuis la racine du projet :

```bash
docker compose up -d --build
docker compose ps
```

Airflow :

- UI : http://localhost:8082
- Utilisateur / mot de passe : `admin` / `admin` (voir `.env`)
- Les DAGs sont crees en pause (`DAGS_ARE_PAUSED_AT_CREATION=true`).
  Il faut activer `learnsight_weekly` dans l'UI avant de le planifier.

Services utiles :

```bash
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-webserver
```

## Tests

### 1. Integrite du DAG

Ne necessite pas de base Airflow initialisee.

```bash
docker compose exec -e DAGS_DIR=/opt/airflow/dags airflow-scheduler \
  python /opt/airflow/tests/test_dag_integrity.py
```

Resultat attendu :

```text
OK  test_no_import_errors
OK  test_weekly_dag_structure
OK  test_weekly_dag_retries_and_schedule
OK  test_spark_submit_packages
OK  test_referenced_scripts_exist
Tous les tests passent.
```

### 2. Airflow -> Spark

Verifie que le client Spark de l'image Airflow (copie de l'image cluster,
version 3.5.6) parle bien au cluster Spark.

```bash
docker compose cp airflow/tests/spark_smoke_test.py airflow-scheduler:/tmp/spark_smoke_test.py
docker compose exec airflow-scheduler spark-submit \
  --master spark://spark-master:7077 \
  /tmp/spark_smoke_test.py --date 2026-12-03
```

Resultat attendu :

```text
[SMOKE TEST] date=2026-12-03 somme des carres de 1 a 100 = 338350
[SMOKE TEST] OK : Airflow -> Spark fonctionne
```

Verifier que les deux versions sont identiques (3.5.6) :

```bash
docker compose exec airflow-scheduler spark-submit --version | grep version
docker exec learnsight-spark-master spark-submit --version | grep version
```

### 3. Pipeline complet (end-to-end)

Prerequis : Kafka (topics crees), MinIO, Spark, PostgreSQL et Airflow demarres.

```bash
# 1. Infra + topics Kafka (profil ingestion)
docker compose up -d zookeeper kafka kafka-ui minio minio-init postgres
docker compose --profile ingestion up -d --build kafka-init

# 2. (Optionnel) rejouer les donnees OULAD dans Kafka pour avoir du volume.
#    Rejeu complet (long) :
docker compose --profile ingestion up -d ingestion-producer
#    Ou rejeu rapide limite a 5000 messages par topic (recommande pour un test) :
docker compose --profile ingestion run --rm --no-deps ingestion-producer \
  ingestion.producers.run_all_producers \
  --data-dir /data/processed --delay 0 --limit 5000

# 3. Airflow
docker compose up -d airflow-webserver airflow-scheduler
```

Verifier que les topics contiennent des messages :

```bash
docker exec learnsight-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic clics_vle
```

Puis lancer le DAG :

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags test learnsight_weekly 2026-12-03
```

`airflow dags test` execute toutes les taches dans l'ordre et affiche les logs.
On peut aussi lancer une seule tache :

```bash
docker compose exec airflow-scheduler \
  airflow tasks test learnsight_weekly check_data 2026-12-03
```

Verifier l'export vers PostgreSQL :

```bash
docker compose exec postgres psql -U learnsight -d learnsight -c "\dt"
docker compose exec postgres psql -U learnsight -d learnsight \
  -c "SELECT count(*) FROM gold_risk_predictions;"
```

Les tables `gold_weekly_engagement`, `gold_student_features` et
`gold_risk_predictions` doivent apparaitre (si elles ont ete produites).

### 4. Depuis l'UI Airflow

1. Ouvrir http://localhost:8082
2. Activer le DAG `learnsight_weekly`
3. Cliquer sur **Trigger DAG**
4. Suivre les taches dans **Grid** / **Graph**

## Variables d'environnement

Definies dans `docker-compose.yml` pour `airflow-webserver` et `airflow-scheduler` :

| Variable | Valeur par defaut |
|---|---|
| `STATIC_DIR` | `/opt/data/processed` |
| `MINIO_ENDPOINT` | `http://minio:9000` |
| `MINIO_ROOT_USER` | `learnsight` |
| `MINIO_ROOT_PASSWORD` | `learnsight123` |
| `SPARK_MASTER_URL_FOR_AIRFLOW` | `spark://spark-master:7077` |
| `LEARNSIGHT_SOURCE` | `csv` |
| `LEARNSIGHT_STRICT` | `1` |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `postgres` / `5432` |
| `POSTGRES_DB` / `POSTGRES_USER` / `POSTGRES_PASSWORD` | `learnsight` / `learnsight` / `learnsight123` |

`LEARNSIGHT_STRICT=1` fait echouer une etape si son script est absent.

## Depannage

### `InvalidClassException ... serialVersionUID`

Le client Spark de l'image Airflow n'a pas la meme version que le cluster.
Ici le cluster est en **3.5.6** : le `Dockerfile` copie la distribution Spark
de l'image `bitnamilegacy/spark:3.5` (meme version que `spark-master` /
`spark-worker`). Reconstruire l'image apres toute modification :

```bash
docker compose build airflow-webserver
docker compose up -d airflow-webserver airflow-scheduler
```

### `TypeError: 'type' object is not subscriptable`

Le DAG utilise des annotations Python 3.9+ (`tuple[str, int]`).
L'image Airflow doit rester en **Python 3.11** (`apache/airflow:2.8.1-python3.11`).

### `no such table: dag`

Une ancienne version des tests interrogeait la base Airflow. La version actuelle
lit directement le `DagBag`. Si besoin :

```bash
docker compose exec airflow-scheduler airflow db init
```

### `check_data` echoue

Verifier que Kafka, MinIO et Spark sont demarres et joignables :

```bash
docker compose ps
docker compose exec airflow-scheduler python - <<'PY'
import socket
for host, port in [("minio", 9000), ("kafka", 9092), ("spark-master", 7077), ("postgres", 5432)]:
    with socket.create_connection((host, port), timeout=3):
        print(f"OK {host}:{port}")
PY
```

### `dependency failed to start: container learnsight-zookeeper is unhealthy`

Les healthchecks de Zookeeper et Kafka sont de simples tests TCP
(`nc -z localhost <port>`). L'ancien test Zookeeper (`echo ruok`) etait bloque
par la whitelist 4lw de Confluent, et le client `kafka-topics` depassait le
timeout de 10 s au demarrage. Si le probleme persiste, verifier :

```bash
docker compose ps
docker inspect learnsight-zookeeper --format '{{json .State.Health}}'
docker logs learnsight-zookeeper --tail 50
docker logs learnsight-kafka --tail 50
```

Relancer ensuite `docker compose up -d` (Compose recree les conteneurs dont la
definition a change).

### Buckets MinIO absents

Le service `minio-init` cree `learnsight-bronze`, `learnsight-silver` et
`learnsight-gold` :

```bash
docker compose logs minio-init
```
