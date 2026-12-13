# Spark & ML (Student 3)

This part of LearnSight predicts which students are likely to drop out of a course. Every week, we look at what a student did so far (clicks, assignments) and give them a risk score. Teachers can then contact the highest-risk students first.

- **Target:** `is_dropout` (1 if the student withdrew), from `student_target_labels.csv`. It is never used as an input (target leakage).
- **When:** at a chosen week W (default 8). Only data from before that week is used.
- **Horizon:** whether the student withdraws at any point after week W, until the end of the presentation.
- **Who:** students still enrolled at week W. Students who already left are skipped, because their outcome is known.

## Scripts

Run everything from the repo root.

| Script | What it does |
|---|---|
| `spark/features/compute_features.py` | Builds one row per student (clicks, active days, missed assignments, average score...) |
| `spark/ml/train_model.py` | Trains Logistic Regression and Random Forest, evaluates them, saves the model and `spark/reports/gold_ml_metrics.csv` |
| `spark/ml/run_predictions.py` | Loads the saved model, gives each student a risk score and a risk group (1 = highest risk) |
| `spark/ml/publish_predictions.py` | Writes the scores to the Gold layer for the dashboard |
| `spark/ml/export_importance.py` | Exports the Random Forest feature importances to `spark/reports/gold_feature_importance.csv` |

`--date YYYY-MM-DD` is required by `run_predictions.py` and `publish_predictions.py`. `compute_features.py` accepts it but does not use it yet. `train_model.py` and `export_importance.py` take no arguments.

## Run locally

```bash
python spark/features/compute_features.py --week 8
python spark/ml/train_model.py
python spark/ml/run_predictions.py --date 2026-11-25 --week 8
python spark/ml/export_importance.py
pytest spark/tests -v
```

Features and scores go to `spark/data/features/` and `spark/data/predictions/` (ignored by Git). The trained model (`spark/models/rf_w8/`) and its reports (`spark/reports/`: metrics, feature importance, risk cut-offs) are committed, so every machine and the Airflow container get them with a `git pull`.

`train_model.py` overwrites the committed model and metrics. It reads `features_w8.csv`, which only CSV mode writes.

Spark on Windows also writes hidden `.crc` files next to the model files. Do not commit them: check `git status` after retraining.

## Risk groups

`risk_group` (1 = highest risk, 5 = lowest) comes from fixed cut-offs on the risk score, stored in `spark/reports/risk_cutoffs_w8.csv` (currently 0.6166, 0.4762, 0.3865 and 0.3066 for the lower bound of groups 1 to 4). They are the quintile boundaries of the held-out 2014J population, so a student's group depends only on their score, never on which other students are in the run. On 2014J this gives about 20% of students per group (1778 / 1774 / 1776 / 1776 / 1775).

## Data source (Silver switch)

`compute_features.py` reads the CSV files in `data/processed/` by default. In Silver mode it reads Mohammed's tables and keeps only the students in a list. Silver has no labels, so this mode is for scoring only, never for training.

| Variable | Meaning | Default |
|---|---|---|
| `LEARNSIGHT_SOURCE` | `csv`, `parquet` or `hudi` | `csv` |
| `LEARNSIGHT_STUDENTS_FILE` | CSV or Parquet file with the students | none |

```bash
# Docker / Airflow (needs the Hudi packages and MinIO)
LEARNSIGHT_SOURCE=hudi
LEARNSIGHT_STUDENTS_FILE=/opt/airflow/lakehouse/sample/sampled_500_2014J.csv
```

The same options exist as `--source` and `--students-file`. `run_predictions.py` and `publish_predictions.py` also accept `--source` (same default). Outside CSV mode the files get a suffix (`features_w8_hudi.csv`, `scores_w8_hudi.csv`), so the training file is never overwritten. For the DAG, see `airflow/README.md`.

## Results (week 8, tested on the 2014J period)

We use PR-AUC. A model guessing at random scores 0.163.

| Model | PR-AUC | ROC-AUC |
|---|---|---|
| Random guessing | 0.163 | 0.5 |
| Logistic Regression | 0.261 | 0.671 |
| Random Forest | 0.267 | 0.684 |

Both models beat random guessing, but the signal is moderate: predicting dropout from the first 8 weeks is hard. The score is a ranking, not a probability. It tells us who to look at first and does not judge any student.

In practice (2014J, 8,879 students): the highest-risk group (20% of students) dropped out 30.5% of the time, the lowest-risk group 6.4%, against 16.3% overall. From the highest to the lowest risk group: 30.5%, 22.4%, 13.2%, 8.9% and 6.4%.

## Setup (Windows)

You need Python 3.11, Java 17, `pyspark==3.5.3`, `numpy<2` and `pytest`. `pandas<2.3` is needed only by `train_model.py` and the tests.

To save or load a model on Windows, put `winutils.exe` and `hadoop.dll` in `D:\hadoop\bin`. Then, in each new Git Bash terminal (replace `<repo>` with your repo path):

```bash
export HADOOP_HOME='D:\hadoop'
export PATH="$PATH:/d/hadoop/bin"
export PYSPARK_PYTHON='<repo>\.venv\Scripts\python.exe'
export PYSPARK_DRIVER_PYTHON='<repo>\.venv\Scripts\python.exe'
```

## Output formats

**Features** (`spark/data/features/features_w8.csv`): one row per enrollment still active at week W. Keys: `code_module`, `code_presentation`, `id_student`. Columns: `is_dropout` (the label, CSV mode only), `cutoff_week`, `total_clicks`, `active_days`, `clicks_last_2w`, `n_missed`, `n_submitted`, `avg_score`, `weeks_inactive`, `clicks_trend`, `num_of_prev_attempts`, `studied_credits`.

**Scores** (`spark/data/predictions/scores_w8.csv`, and the Gold table `gold_risk_predictions`):

| Column | Type | Meaning |
|---|---|---|
| `code_module`, `code_presentation` | text | Course and presentation |
| `id_student` | integer | Student id |
| `cutoff_week` | integer | Week W used for the prediction |
| `risk_score` | float | Random Forest score, 4 decimals (a ranking, not a probability) |
| `risk_group` | integer | 1 (highest risk) to 5 |
| `model_name` | text | `RandomForest` |
| `scored_on` | text | Run date (`--date`) |
| `scored_at` | timestamp | Added by `publish_predictions.py` (Gold only) |

In Gold, a row is identified by module, presentation, student and cutoff week, so rerunning the same week updates the rows instead of duplicating them.

**Reports** (`spark/reports/`, committed): `gold_ml_metrics.csv` (`model_name, cutoff_week, test_period, pr_auc, roc_auc, precision, recall, f1, tp, fp, fn, tn`, one row per model), `gold_feature_importance.csv` (`model_name, feature, importance`) and `risk_cutoffs_w8.csv` (`risk_group, min_risk_score`).

## Known limitations

- Unit tests cover the feature computation only (`spark/tests/test_features.py`, 9 tests). `train_model.py`, `run_predictions.py` and `publish_predictions.py` have no unit tests.
- The Silver read (387 students in Hudi mode) and `publish_predictions.py` ran in the Airflow DAG on 2026-12-12, which left 26,523 rows in PostgreSQL.
- The model is trained offline for week 8 only. The DAG never retrains it, and the risk cut-offs must be recomputed if it is retrained.
- Scores for presentations other than 2014J come from training data, so they look better than they are and their groups are not quintiles.
- The ML jobs force `local[2]`, so they run inside the Airflow container, not on the Spark cluster.
- Service credentials default to the project's local development values, as in `docker-compose.yml`.
