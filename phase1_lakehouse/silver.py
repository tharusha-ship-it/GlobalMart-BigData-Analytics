"""Silver: clean Bronze and add the coursework's standard columns."""
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parent.parent
BRONZE_PATH = ROOT / "data" / "bronze" / "electronics_sales"
SILVER_PATH = ROOT / "data" / "silver" / "electronics_sales"

# Rule for the generated dates: the first product starts here,
# and each later product is 10 minutes after the one before.
START_TIME = "2026-01-01 00:00:00"
FIRST_PRODUCT_ID = 5874
MINUTES_APART = 10

spark = get_spark("silver")
bronze = spark.read.format("delta").load(str(BRONZE_PATH))

# 1. Reject rows whose ProductID is missing or is not a whole number.
valid = bronze.filter(F.trim("ProductID").rlike("^[0-9]+$"))

# 2. Give the original columns their correct types.
typed = (
    valid
    .withColumn("ProductID", F.col("ProductID").cast("int"))
    .withColumn("ProductPrice", F.col("ProductPrice").cast("double"))
    .withColumn("CustomerAge", F.col("CustomerAge").cast("int"))
    .withColumn("CustomerGender", F.col("CustomerGender").cast("int"))
    .withColumn("PurchaseFrequency", F.col("PurchaseFrequency").cast("int"))
    .withColumn("CustomerSatisfaction",
                F.col("CustomerSatisfaction").cast("int"))
    .withColumn("PurchaseIntent", F.col("PurchaseIntent").cast("int"))
)

# 3. Add the standard columns, copied from the original ones.
standard = (
    typed
    .withColumn("record_id", F.concat_ws(":", "source_file", "ProductID"))
    .withColumn("product_id", F.col("ProductID").cast("string"))
    .withColumn("category", F.col("ProductCategory"))
    .withColumn("primary_metric", F.col("ProductPrice").cast("double"))
    .withColumn("secondary_metric",
                F.col("CustomerSatisfaction").cast("double"))
    .withColumn("target_label", F.col("PurchaseIntent").cast("int"))
    .withColumn("scd_value", F.col("ProductPrice").cast("double"))
)

# 4. Add the generated columns. These are NOT original Kaggle data.
minutes = (F.col("ProductID") - FIRST_PRODUCT_ID) * MINUTES_APART
silver = (
    standard
    .withColumn("event_timestamp", F.timestamp_seconds(
        F.unix_timestamp(F.lit(START_TIME)) + minutes * 60))
    .withColumn("summary_context", F.format_string(
        "%s product in %s, priced at %.2f, with customer satisfaction "
        "%d out of 5.",
        "ProductBrand", "ProductCategory", "ProductPrice",
        "CustomerSatisfaction"))
    .withColumn("generated_columns",
                F.lit("event_timestamp, summary_context"))
)

# 5. Save as Delta, with one folder per category.
(silver.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .partitionBy("category").save(str(SILVER_PATH)))

# 6. Check the result.
saved = spark.read.format("delta").load(str(SILVER_PATH))
total = bronze.count()
kept = saved.count()
print("Rows in Bronze:   ", total)
print("Rows rejected:    ", total - valid.count())
print("Rows in Silver:   ", kept)
print("Unique record_ids:", saved.select("record_id").distinct().count())
saved.groupBy("category").count().orderBy("category").show()
(saved.filter("product_id = '5874'")
 .select("record_id", "product_id", "category", "primary_metric",
         "secondary_metric", "target_label", "scd_value",
         "event_timestamp", "summary_context")
 .show(truncate=False, vertical=True))

spark.stop()
