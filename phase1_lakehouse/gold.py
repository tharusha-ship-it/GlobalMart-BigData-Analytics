"""Gold: summarise Silver into tables that are ready for reporting."""
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = ROOT / "data" / "silver" / "electronics_sales"
GOLD_PRODUCT_PATH = ROOT / "data" / "gold" / "product_summary"
GOLD_CATEGORY_PATH = ROOT / "data" / "gold" / "category_summary"

spark = get_spark("gold")
silver = spark.read.format("delta").load(str(SILVER_PATH))

# The four calculations the brief asks for.
# primary_metric   = product price (currency not stated by the source)
# secondary_metric = customer satisfaction, on a scale of 1 to 5
# target_label     = 1 if the customer intends to buy, 0 if not
calculations = [
    F.count("*").alias("record_count"),
    F.avg("primary_metric").alias("avg_primary_metric"),
    F.avg("secondary_metric").alias("avg_secondary_metric"),
    F.avg("target_label").alias("positive_target_rate"),
]

# 1. Required table: one row per category and product.
product_summary = silver.groupBy("category", "product_id").agg(*calculations)
(product_summary.write.format("delta").mode("overwrite")
 .save(str(GOLD_PRODUCT_PATH)))

# 2. Extra table: one row per category, which is more useful to a manager.
category_summary = silver.groupBy("category").agg(*calculations)
(category_summary.write.format("delta").mode("overwrite")
 .save(str(GOLD_CATEGORY_PATH)))

# 3. Check the results.
products = spark.read.format("delta").load(str(GOLD_PRODUCT_PATH))
categories = spark.read.format("delta").load(str(GOLD_CATEGORY_PATH))

print("Rows in Silver:               ", silver.count())
print("Rows in product summary:      ", products.count())
print("Most records for one product: ",
      products.agg(F.max("record_count")).first()[0])
print("Records counted by category:  ",
      categories.agg(F.sum("record_count")).first()[0])

print("Product summary (first 5 products)")
products.orderBy(F.col("product_id").cast("int")).show(5, truncate=False)

print("Category summary (rounded for display)")
(categories.orderBy("category")
 .select("category", "record_count",
         F.round("avg_primary_metric", 2).alias("avg_price"),
         F.round("avg_secondary_metric", 2).alias("avg_satisfaction"),
         F.round("positive_target_rate", 3).alias("intent_rate"))
 .show(truncate=False))

spark.stop()
