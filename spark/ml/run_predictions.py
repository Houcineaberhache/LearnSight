import argparse
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window, functions as F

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

    # quintiles inside each presentation (1 = highest risk); ties broken by module, then student id
    w = Window.partitionBy("code_presentation").orderBy(F.col("risk_score").desc(), "code_module", "id_student")
    out = (
        scored.withColumn("risk_group", F.ntile(5).over(w))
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