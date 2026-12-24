"""Compare an RDD and a DataFrame answering the same question.

Question: how many low-satisfaction records (1 or 2 out of 5) are there
for each category and brand?

Add --ui to pause at the end, so the Spark UI can be opened in a browser.
"""
import statistics
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = ROOT / "data" / "silver" / "electronics_sales"
LOW_SATISFACTION = 2
RUNS = 5


def rdd_version(silver):
    """Step by step. Spark cannot see inside these Python functions."""
    rows = silver.select(
        "category", "ProductBrand", "CustomerSatisfaction").rdd
    return (
        rows
        .filter(lambda row: row["CustomerSatisfaction"] <= LOW_SATISFACTION)
        .map(lambda row: ((row["category"], row["ProductBrand"]), 1))
        .reduceByKey(lambda a, b: a + b)
    )


def dataframe_version(silver):
    """Describe the result. Catalyst decides how to compute it."""
    return (
        silver
        .filter(F.col("CustomerSatisfaction") <= LOW_SATISFACTION)
        .groupBy("category", "ProductBrand")
        .count()
    )


def time_runs(build, silver):
    """Run once to warm up, then time several fresh runs."""
    build(silver).collect()
    seconds = []
    for _ in range(RUNS):
        start = time.perf_counter()
        build(silver).collect()
        seconds.append(time.perf_counter() - start)
    return seconds


def main():
    spark = get_spark("execution-plans")
    silver = spark.read.format("delta").load(str(SILVER_PATH))

    # 1. Both versions must give the same answer.
    rdd = rdd_version(silver)
    frame = dataframe_version(silver)
    rdd_result = dict(rdd.collect())
    frame_result = {
        (row["category"], row["ProductBrand"]): row["count"]
        for row in frame.collect()
    }
    print("Groups found:            ", len(frame_result))
    print("Low-satisfaction records:", sum(frame_result.values()))
    print("Same answer from both:   ", rdd_result == frame_result)
    (frame.orderBy(F.desc("count"), "category", "ProductBrand")
     .show(5, truncate=False))

    # 2. How Spark runs the RDD version.
    print("RDD LINEAGE (toDebugString)")
    print(rdd.toDebugString().decode())

    # 3. How Spark runs the DataFrame version. collect() has already run,
    #    so this includes the final plan.
    print("\nDATAFRAME PLANS (explain)")
    frame.explain(extended=True)

    # 4. Time both. Small data, so start-up costs matter a lot.
    print(f"TIMINGS in seconds ({RUNS} runs each, after one warm-up)")
    for name, build in [("RDD", rdd_version),
                        ("DataFrame", dataframe_version)]:
        seconds = time_runs(build, silver)
        print(f"  {name:<10} median {statistics.median(seconds):.3f}  "
              f"fastest {min(seconds):.3f}  slowest {max(seconds):.3f}")

    if "--ui" in sys.argv:
        print("\nOpen http://localhost:4040 in your browser, then take "
              "screenshots.", flush=True)
        input("Press Enter here when you have finished. ")
    spark.stop()


if __name__ == "__main__":
    main()
