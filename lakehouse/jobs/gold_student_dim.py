"""Gold student dimension for the dashboard (grain: module + presentation + student).
silver_student_info (profile, no target) + final_result / is_dropout from student_target_labels.csv
+ date_registration / date_unregistration (silver_student_registration) + module_presentation_length (courses.csv),
so a dashboard can build each student's enrollment period: [date_registration, date_unregistration or module_presentation_length].
DASHBOARD ONLY: final_result is the ML target. Never use it as a model feature.
CSV folder: STATIC_DIR (default /opt/data/processed).
"""
import os
from pyspark.sql import functions as F
from common import get_spark, hudi_options, SILVER, GOLD

STATIC_DIR = os.getenv("STATIC_DIR", "/opt/data/processed")
KEY = ["code_module", "code_presentation", "id_student"]
PROFILE = ["gender", "region", "age_band", "highest_education", "imd_band", "disability"]


def build_dim(info, labels, reg, courses):
    labels = labels.select("code_module", "code_presentation", F.col("id_student").cast("int").alias("id_student"),
                           "final_result", F.col("is_dropout").cast("int").alias("is_dropout"))
    reg = reg.select(*KEY, "date_registration", "date_unregistration")
    courses = courses.select("code_module", "code_presentation",
                             F.col("module_presentation_length").cast("int").alias("module_presentation_length"))
    dim = (info.select(*KEY, *PROFILE).join(labels, KEY, "left")
           .join(reg, KEY, "left").join(courses, ["code_module", "code_presentation"], "left"))
    dim = dim.withColumn("imd_band", F.when(F.col("imd_band").isin("NaN", ""), None).otherwise(F.col("imd_band")))
    return dim.withColumn("updated_at", F.current_timestamp())


if __name__ == "__main__":
    spark = get_spark("gold_student_dim")
    info = spark.read.format("hudi").load(f"{SILVER}/silver_student_info")
    labels = spark.read.option("header", True).csv(f"file://{STATIC_DIR}/student_target_labels.csv")
    reg = spark.read.format("hudi").load(f"{SILVER}/silver_student_registration")
    courses = spark.read.option("header", True).csv(f"file://{STATIC_DIR}/courses.csv")
    dim = build_dim(info, labels, reg, courses)

    n = dim.count()
    dups = dim.groupBy(*KEY).count().filter("count > 1").count()
    no_label = dim.filter("final_result IS NULL").count()
    if dups or no_label:
        raise SystemExit(f"[gold_student_dim] FAILED: {dups} duplicated keys, {no_label} students without final_result")

    table = "gold_student_dim"
    opts = hudi_options(table, ",".join(KEY), "code_module", "updated_at")
    dim.write.format("hudi").options(**opts).mode("append").save(f"{GOLD}/{table}")
    print(f"[gold_student_dim] rows: {spark.read.format('hudi').load(f'{GOLD}/{table}').count()} (expected {n})")
    dim.groupBy("final_result").count().orderBy("final_result").show()
