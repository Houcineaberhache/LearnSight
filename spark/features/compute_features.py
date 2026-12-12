import sys
import os
import argparse
from pyspark.sql import SparkSession, functions as F

KEYS = ["code_module", "code_presentation", "id_student"]


HERE = os.path.dirname(os.path.abspath(__file__))
SPARK_DIR = os.path.abspath(os.path.join(HERE, ".."))  # spark/ locally, /opt/airflow/jobs in Docker


def get_spark(source="csv"):
    builder = (
        SparkSession.builder.appName("learnsight-features")
        .master("local[2]")  # always local: the worker cannot see our files
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
    )
    if source == "hudi":  # Silver tables are Hudi tables in MinIO (needs the DAG's --packages)
        builder = (
            builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "learnsight"))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "learnsight123"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return builder.getOrCreate()


SILVER_TABLES = {
    "studentRegistration": "silver_student_registration",
    "studentVle": "silver_clics_vle",
    "assessments": "silver_assessments",
    "studentAssessment": "silver_evaluations",
    "studentInfo": "silver_student_info",
}
SILVER_COLS = {
    "studentRegistration": KEYS + ["date_registration", "date_unregistration"],
    "studentVle": KEYS + ["date", "sum_click"],
    "assessments": ["id_assessment", "code_module", "code_presentation", "date"],
    "studentAssessment": ["id_assessment", "id_student", "date_submitted", "is_banked", "score"],
    "studentInfo": KEYS + ["num_of_prev_attempts", "studied_credits"],
}
SOURCE = {"kind": "csv"}  # csv | parquet | hudi, set from --source


def load_csv(spark, data_dir, name):
    if SOURCE["kind"] == "csv":
        return spark.read.csv(f"{data_dir}/{name}.csv", header=True, inferSchema=True)
    path = f"{data_dir}/{SILVER_TABLES[name]}"
    df = spark.read.format(SOURCE["kind"]).load(path).select(*SILVER_COLS[name])
    if name == "studentAssessment":
        df = df.withColumn("is_banked", F.col("is_banked").cast("int"))
    return df

def build_base(spark, data_dir, cutoff_week, students=None):
    cutoff_day = 7 * cutoff_week
    reg = load_csv(spark, data_dir, "studentRegistration")
    if SOURCE["kind"] == "csv":
        labels = load_csv(spark, data_dir, "student_target_labels").select(*KEYS, "is_dropout")
        base = reg.join(labels, KEYS, "inner")
    else:  # Silver has no labels: scoring only
        base = reg.withColumn("is_dropout", F.lit(None).cast("int"))
    if students is not None:
        base = base.join(students.select(*KEYS).distinct(), KEYS, "left_semi")

    return (
        base.filter(F.col("date_registration").isNull() | (F.col("date_registration") <= cutoff_day))
        .filter(F.col("date_unregistration").isNull() | (F.col("date_unregistration") >= cutoff_day))
        .select(*KEYS, "is_dropout")
        .withColumn("cutoff_week", F.lit(cutoff_week))
    )

def add_vle_features(spark, data_dir, base, cutoff_week):
    cutoff_day = 7 * cutoff_week
    vle = load_csv(spark, data_dir, "studentVle").filter(F.col("date") < cutoff_day)

    agg = vle.groupBy(*KEYS).agg(
        F.sum("sum_click").alias("total_clicks"),
        F.countDistinct("date").alias("active_days"),
        F.sum(F.when(F.col("date") >= cutoff_day - 14, F.col("sum_click")).otherwise(0)).alias("clicks_last_2w"),
    )
    return base.join(agg, KEYS, "left").fillna(0, subset=["total_clicks", "active_days", "clicks_last_2w"])

def add_assessment_features(spark, data_dir, feats, cutoff_week):
    cutoff_day = 7 * cutoff_week
    assess = load_csv(spark, data_dir, "assessments").select(
        "id_assessment", "code_module", "code_presentation", "date"
    )
    sub = load_csv(spark, data_dir, "studentAssessment").join(
        assess.select("id_assessment", "code_module", "code_presentation"), "id_assessment"
    )
    done = sub.filter((F.col("is_banked") == 1) | (F.col("date_submitted") < cutoff_day))
    real = sub.filter((F.col("is_banked") == 0) & (F.col("date_submitted") < cutoff_day))

    due = assess.filter(F.col("date").isNotNull() & (F.col("date") < cutoff_day)).select(
        "id_assessment", "code_module", "code_presentation"
    )
    expected = feats.select(*KEYS).join(due, ["code_module", "code_presentation"])
    done_flag = done.select(*KEYS, "id_assessment").withColumn("submitted", F.lit(1))

    missed = (
        expected.join(done_flag, KEYS + ["id_assessment"], "left")
        .groupBy(*KEYS)
        .agg(F.sum(F.when(F.col("submitted").isNull(), 1).otherwise(0)).alias("n_missed"))
    )
    scores = real.groupBy(*KEYS).agg(
        F.count("*").alias("n_submitted"), F.round(F.avg("score"), 2).alias("avg_score")
    )
    return (
        feats.join(missed, KEYS, "left")
        .join(scores, KEYS, "left")
        .fillna(0, subset=["n_missed", "n_submitted"])
    )

def add_trend_features(spark, data_dir, feats, cutoff_week):
    cutoff_day = 7 * cutoff_week
    vle = load_csv(spark, data_dir, "studentVle").filter(
        (F.col("date") >= 0) & (F.col("date") < cutoff_day)
    )
    weekly = (
        vle.withColumn("week", F.floor(F.col("date") / 7))
        .groupBy(*KEYS, "week")
        .agg(F.sum("sum_click").alias("wk_clicks"))
    )
    agg = weekly.groupBy(*KEYS).agg(
        F.count("*").alias("weeks_active"),
        F.sum(F.when(F.col("week") >= cutoff_week - 2, F.col("wk_clicks")).otherwise(0)).alias("recent"),
        F.sum(F.when(F.col("week") < cutoff_week - 2, F.col("wk_clicks")).otherwise(0)).alias("earlier"),
    )
    out = feats.join(agg, KEYS, "left").fillna(0, subset=["weeks_active", "recent", "earlier"])
    return (
        out.withColumn("weeks_inactive", F.lit(cutoff_week) - F.col("weeks_active"))
        .withColumn("clicks_trend", F.round(F.col("recent") / 2 - F.col("earlier") / (cutoff_week - 2), 2))
        .drop("weeks_active", "recent", "earlier")
    )

def add_info_features(spark, data_dir, feats):
    info = load_csv(spark, data_dir, "studentInfo").select(
        *KEYS, "num_of_prev_attempts", "studied_credits"
    )
    return feats.join(info, KEYS, "left")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="run date from Airflow (YYYY-MM-DD), not used yet")
    parser.add_argument("--week", type=int, default=8)
    parser.add_argument("--data-dir", default=os.getenv("STATIC_DIR", os.path.join(SPARK_DIR, "..", "data", "processed")))
    parser.add_argument("--out-dir", default=os.path.join(SPARK_DIR, "data", "features"))
    parser.add_argument("--source", choices=["csv", "parquet", "hudi"], default=os.getenv("LEARNSIGHT_SOURCE", "csv"))
    parser.add_argument("--students-file", default=os.getenv("LEARNSIGHT_STUDENTS_FILE") or None, help="csv or parquet with the 3 key columns")
    args = parser.parse_args()
    data_dir, week = args.data_dir, args.week
    spark = get_spark(args.source)
    SOURCE["kind"] = args.source
    if args.source == "hudi":  # Silver lives in the MinIO bucket, not in --data-dir
        sys.path.insert(0, os.path.join(SPARK_DIR, "..", "lakehouse", "jobs"))
        from common import SILVER
        data_dir = SILVER
    students = None
    if args.students_file:
        sf = args.students_file
        students = spark.read.csv(sf, header=True, inferSchema=True) if sf.endswith(".csv") else spark.read.parquet(sf)
    spark.sparkContext.setLogLevel("WARN")
    base = build_base(spark, data_dir, week, students)
    feats = add_vle_features(spark, data_dir, base, week)
    feats = add_assessment_features(spark, data_dir, feats, week)
    feats = add_trend_features(spark, data_dir, feats, week)
    feats = add_info_features(spark, data_dir, feats).cache()
    feats.show(5)
    feats.groupBy("is_dropout").agg(
        F.count("*").alias("n"),
        F.round(F.avg("num_of_prev_attempts"), 2).alias("avg_prev_attempts"),
        F.round(F.avg("studied_credits"), 1).alias("avg_credits"),
    ).show()

    os.makedirs(args.out_dir, exist_ok=True)
    suffix = "" if args.source == "csv" else f"_{args.source}"
    out_path = os.path.join(args.out_dir, f"features_w{week}{suffix}.csv")
    import csv
    with open(out_path, "w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(feats.columns)
        writer.writerows([list(r) for r in feats.collect()])
    print(f"saved: {out_path}")