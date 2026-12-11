# Spark & ML (Student 3)

This part of LearnSight predicts which students are likely to drop out of a course. Every week, we look at what a student did so far (clicks, assignments) and give them a risk score. Teachers can then contact the highest-risk students first.

- **Target:** `is_dropout` (1 if the student withdrew), from `student_target_labels.csv`. It is never used as an input (target leakage).
- **When:** at a chosen week W (default 8). Only data from before that week is used.
- **Who:** students still enrolled at week W. Students who already left are skipped, because their outcome is known.

## Scripts

Run everything from the repo root.

| Script | What it does |
|---|---|
| `spark/features/compute_features.py` | Builds one row per student (clicks, active days, missed assignments, average score...) |
| `spark/ml/train_model.py` | Trains Logistic Regression and Random Forest, evaluates them, saves the model and the metrics |
| `spark/ml/run_predictions.py` | Loads the saved model, gives each student a risk score and a risk group (1 = highest risk) |
| `spark/ml/publish_predictions.py` | Writes the scores to the Gold layer for the dashboard |
| `spark/ml/export_importance.py` | Exports the Random Forest feature importances to CSV |

`--date YYYY-MM-DD` is required by `run_predictions.py` and `publish_predictions.py`. `compute_features.py` accepts it but does not use it yet. `train_model.py` and `export_importance.py` take no arguments.

## Run locally

```bash
python spark/features/compute_features.py --week 8
python spark/ml/train_model.py
python spark/ml/run_predictions.py --date 2026-11-25 --week 8
python spark/ml/export_importance.py
pytest spark/tests -v
```

Outputs go to `spark/data/features/` and `spark/data/predictions/` (ignored by Git). The trained model is in `spark/models/rf_w8/` and is committed, because the Docker pipeline needs it.

`train_model.py` overwrites the committed model. Run it only on the full CSV features (default mode, never after a Silver run).

Spark on Windows also writes hidden `.crc` files next to the model files. Do not commit them: check `git status` after retraining.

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

The same options exist as `--source` and `--students-file`. For the DAG, see `airflow/README.md`.

## Results (week 8, tested on the 2014J period)

We use PR-AUC. A model guessing at random scores 0.163.

| Model | PR-AUC | ROC-AUC |
|---|---|---|
| Random guessing | 0.163 | 0.5 |
| Logistic Regression | 0.261 | 0.671 |
| Random Forest | 0.267 | 0.684 |

Both models beat random guessing, but the signal is moderate: predicting dropout from the first 8 weeks is hard. The score is a ranking, not a probability. It tells us who to look at first and does not judge any student.

In practice (2014J, 8,879 students): the highest-risk group (about 20% of students) dropped out 30.1% of the time, the lowest-risk group 6.4%, against 16.3% overall.

## Setup (Windows)

You need Python 3.11, Java 17, `pyspark==3.5.3`, `numpy<2` and `pytest`. `pandas<2.3` is needed only by `train_model.py` and the tests.

To save or load a model on Windows, put `winutils.exe` and `hadoop.dll` in `D:\hadoop\bin`. Then, in each new Git Bash terminal (replace `<repo>` with your repo path):

```bash
export HADOOP_HOME='D:\hadoop'
export PATH="$PATH:/d/hadoop/bin"
export PYSPARK_PYTHON='<repo>\.venv\Scripts\python.exe'
export PYSPARK_DRIVER_PYTHON='<repo>\.venv\Scripts\python.exe'
```

## Known limitations

- Unit tests exist only for the features (`spark/tests/test_features.py`). The trend features (`clicks_trend`, `weeks_inactive`), `run_predictions.py` and `publish_predictions.py` have no unit tests.
- The Silver read ran only on Mohammed's stack (387 students). It has not run in the Airflow DAG yet.
- `publish_predictions.py` was tested once by Mohammed (26,523 rows to Gold), not by the DAG.
- The model is trained offline for week 8 only. The DAG never retrains it.
- Scores for presentations other than 2014J come from training data, so they look better than they are.