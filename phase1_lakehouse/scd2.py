"""SCD Type 2: keep price history when product prices change.

The price changes are SYNTHETIC. They are made by a fixed rule, so they are
the same on every run. The original Kaggle data is never changed.
"""
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = ROOT / "data" / "silver" / "electronics_sales"
CHANGES_PATH = ROOT / "data" / "bronze" / "synthetic_price_changes"
DIM_PATH = ROOT / "data" / "silver" / "dim_product_state"

SEED = "20241159"             # used to pick products in a repeatable way
BATCH_SIZE = 500              # the brief allows up to 500 products
UNCHANGED = 50                # last 50 keep their price, to test detection
START_DATE = "2026-01-01"     # when the original prices became valid
CHANGE_DATE = "2026-04-01"    # when the synthetic prices take effect


def add_key(df, date_column):
    """Surrogate key: identifies one version of one product."""
    return df.withColumn("product_state_key", F.sha2(
        F.concat_ws("|", "product_id",
                    F.date_format(date_column, "yyyy-MM-dd HH:mm:ss")), 256))


def build_dimension(silver):
    """First version of the table: every product has one current row."""
    dim = (
        silver.select("product_id", "scd_value")
        .withColumn("valid_from", F.to_timestamp(F.lit(START_DATE)))
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    return add_key(dim, "valid_from").select(
        "product_state_key", "product_id", "scd_value",
        "valid_from", "valid_to", "is_current")


def build_changes(silver):
    """Synthetic batch: 225 prices up 10%, 225 down 5%, 50 unchanged."""
    order = Window.orderBy(
        F.sha2(F.concat_ws("|", F.lit(SEED), "product_id"), 256))
    picked = (
        silver.select("product_id", "scd_value")
        .withColumn("change_order", F.row_number().over(order))
        .filter(F.col("change_order") <= BATCH_SIZE)
    )
    factor = (
        F.when(F.col("change_order") > BATCH_SIZE - UNCHANGED, 1.0)
        .when(F.col("change_order") % 2 == 1, 1.10)
        .otherwise(0.95)
    )
    return (
        picked
        .withColumn("scd_value", F.col("scd_value") * factor)
        .withColumn("change_ts", F.to_timestamp(F.lit(CHANGE_DATE)))
        .withColumn("data_origin", F.lit("synthetic"))
    )


def apply_changes(spark, changes):
    """Close old versions and add new ones in a single atomic MERGE."""
    dim = DeltaTable.forPath(spark, str(DIM_PATH))

    # Rule for duplicates: one change per product. The latest one wins.
    latest = Window.partitionBy("product_id").orderBy(
        F.col("change_ts").desc(), F.col("change_order").desc())
    changes = (
        changes.withColumn("rank", F.row_number().over(latest))
        .filter("rank = 1").drop("rank")
    )

    # Keep only products that are new or whose price is really different.
    current = (
        dim.toDF().filter("is_current = true")
        .select("product_id", F.col("scd_value").alias("old_value"))
    )
    changed = (
        changes.join(current, "product_id", "left")
        .filter("old_value IS NULL OR old_value <> scd_value")
    )
    changed = add_key(changed, "change_ts")
    print("Changes detected:", changed.count())

    # Each changed product is sent twice:
    #   with a merge_key    -> matches the old row, which is closed
    #   without a merge_key -> matches nothing, so a new row is inserted
    to_close = (
        changed.filter("old_value IS NOT NULL")
        .withColumn("merge_key", F.col("product_id"))
    )
    to_insert = changed.withColumn("merge_key", F.lit(None).cast("string"))
    staged = to_close.unionByName(to_insert)

    (
        dim.alias("t")
        .merge(staged.alias("s"),
               "t.product_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(set={
            "valid_to": "s.change_ts",
            "is_current": "false",
        })
        .whenNotMatchedInsert(values={
            "product_state_key": "s.product_state_key",
            "product_id": "s.product_id",
            "scd_value": "s.scd_value",
            "valid_from": "s.change_ts",
            "valid_to": "CAST(NULL AS TIMESTAMP)",
            "is_current": "true",
        })
        .execute()
    )


def report(spark, title, example_ids):
    dim = spark.read.format("delta").load(str(DIM_PATH))
    current = dim.filter("is_current = true")
    print(title)
    print("  Total rows:  ", dim.count())
    print("  Current rows:", current.count())
    print("  Closed rows: ", dim.filter("is_current = false").count())
    (dim.filter(F.col("product_id").isin(example_ids))
     .select("product_id", "scd_value", "valid_from", "valid_to",
             "is_current")
     .orderBy("product_id", "valid_from").show(truncate=False))
    one_each = current.select("product_id").distinct().count()
    assert current.count() == one_each, "A product has two current rows"


def main():
    spark = get_spark("scd2")
    silver = spark.read.format("delta").load(str(SILVER_PATH))

    # Start from a clean table so the results are the same on every run.
    (build_dimension(silver).write.format("delta").mode("overwrite")
     .save(str(DIM_PATH)))
    (build_changes(silver).write.format("delta").mode("overwrite")
     .save(str(CHANGES_PATH)))
    changes = spark.read.format("delta").load(str(CHANGES_PATH))

    # Three examples: one price rise, one price drop, one unchanged.
    examples = [
        row["product_id"] for row in
        changes.filter(F.col("change_order").isin(1, 2, BATCH_SIZE))
        .orderBy("change_order").collect()
    ]

    report(spark, "BEFORE the change batch", examples)
    apply_changes(spark, changes)
    report(spark, "AFTER the change batch", examples)

    # Running the same batch again must change nothing.
    print("Running the same batch a second time")
    apply_changes(spark, changes)
    report(spark, "AFTER the repeated batch", examples)

    print("Delta log for this table")
    (DeltaTable.forPath(spark, str(DIM_PATH)).history(3)
     .select("version", "operation",
             F.col("operationMetrics.numTargetRowsInserted")
             .alias("inserted"),
             F.col("operationMetrics.numTargetRowsUpdated")
             .alias("updated"))
     .show(truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
