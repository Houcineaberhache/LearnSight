import csv
import os

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

SPARK_DIR = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
MODEL_DIR = os.path.join(SPARK_DIR, "models", "rf_w8")
OUT_PATH = os.path.join(SPARK_DIR, "data", "predictions", "gold_feature_importance.csv")

if __name__ == "__main__":
    spark = SparkSession.builder.appName("export-importance").master("local[2]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(MODEL_DIR)
    names = model.stages[1].getInputCols()  # VectorAssembler
    scores = model.stages[2].featureImportances.toArray()  # RandomForestClassifier
    assert len(names) == len(scores), "feature names and importances do not match"

    rows = sorted(zip(names, scores), key=lambda r: -r[1])
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["model_name", "feature", "importance"])
        for name, score in rows:
            writer.writerow(["RandomForest", name.removesuffix("_f"), round(float(score), 4)])
    print(f"saved: {OUT_PATH}")