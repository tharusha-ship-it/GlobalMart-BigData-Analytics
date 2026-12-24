"""Export small files for Phase 3, so later steps do not need Spark.

1. silver_for_adx.csv     Silver records, to load into Azure Data Explorer
2. gold_products.parquet  Gold products, for the dashboard and Cosmos DB
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase1_lakehouse"))

from spark_session import get_spark  # noqa: E402

SILVER_PATH = ROOT / "data" / "silver" / "electronics_sales"
GOLD_PATH = ROOT / "data" / "gold" / "product_summary"
OUTPUT = ROOT / "phase3_serving" / "data"


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    spark = get_spark("export-for-serving")

    silver = (
        spark.read.format("delta").load(str(SILVER_PATH))
        .select(
            "record_id", "product_id", "category",
            F.col("ProductBrand").alias("brand"),
            "primary_metric", "secondary_metric", "target_label",
            F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'")
            .alias("event_timestamp"),
            "summary_context")
        .orderBy(F.col("product_id").cast("int"))
        .toPandas()
    )
    silver.to_csv(OUTPUT / "silver_for_adx.csv", index=False)

    # Each product has one record, so its Gold average is its own value.
    gold = (
        spark.read.format("delta").load(str(GOLD_PATH))
        .select(
            "product_id", "category",
            F.col("avg_primary_metric").alias("primary_metric"),
            F.col("avg_secondary_metric").alias("secondary_metric"),
            F.col("positive_target_rate").cast("int").alias("target_label"))
        .orderBy(F.col("product_id").cast("int"))
        .toPandas()
    )
    gold.to_parquet(OUTPUT / "gold_products.parquet", index=False)

    print("Silver records exported for ADX:", len(silver))
    print("Gold products exported:         ", len(gold))
    spark.stop()


if __name__ == "__main__":
    main()
