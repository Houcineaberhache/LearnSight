import argparse
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

KEYS = ["code_module", "code_presentation", "id_student"]


HERE = os.path.dirname(os.path.abspath(__file__))
SPARK_DIR = os.path.abspath(os.path.join(HERE, ".."))  # spark/ locally, /opt/airflow/jobs in Docker


def get_spark():
    return (
        SparkSession.builder.appName("learnsight-predict")
        .master("local[2]")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="run date from Airflow (YYYY-MM-DD)")
    parser.add_argument("--week", type=int, default=8)
    parser.add_argument("--model-dir", default=os.path.join(SPARK_DIR, "models", "rf_w8"))
    parser.add_argument("--source", choices=["csv", "parquet", "hudi"], default=os.getenv("LEARNSIGHT_SOURCE", "csv"))
    args = parser.parse_args()
    suffix = "" if args.source == "csv" else f"_{args.source}"
    feats_path = os.path.join(SPARK_DIR, "data", "features", f"features_w{args.week}{suffix}.csv")
    out_dir = os.path.join(SPARK_DIR, "data", "predictions")
    out_path = os.path.join(out_dir, f"scores_w{args.week}{suffix}.csv")

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    feats = spark.read.csv(feats_path, header=True, inferSchema=True)

    model = PipelineModel.load(args.model_dir)
    scored = model.transform(feats).withColumn(
        "risk_score", F.round(vector_to_array("probability")[1], 4)
    )

    # risk groups use fixed cut-offs calibrated on the held-out presentation (2014J), so a group depends
    # only on the score, never on which other students are in the batch (1 = highest risk)
    with open(os.path.join(SPARK_DIR, "reports", f"risk_cutoffs_w{args.week}.csv")) as f:
        cuts = [float(line.split(",")[1]) for line in f.read().splitlines()[1:] if line.strip()]
    assert len(cuts) == 4 and cuts == sorted(cuts, reverse=True), f"bad cut-offs: {cuts}"
    s = F.col("risk_score")
    risk_group = F.when(s >= cuts[0], 1).when(s >= cuts[1], 2).when(s >= cuts[2], 3).when(s >= cuts[3], 4).otherwise(5)
    out = (
        scored.withColumn("risk_group", risk_group)
        .withColumn("model_name", F.lit("RandomForest"))
        .withColumn("scored_on", F.lit(args.date))
        .select(*KEYS, "cutoff_week", "risk_score", "risk_group", "model_name", "scored_on")
    )

    os.makedirs(out_dir, exist_ok=True)
    import csv
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(out.columns)
        writer.writerows([list(r) for r in out.collect()])
    print(f"scored {out.count()} enrollments -> {out_path}")