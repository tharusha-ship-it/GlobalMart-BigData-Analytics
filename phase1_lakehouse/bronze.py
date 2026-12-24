"""Bronze: save the Kaggle CSV unchanged, plus details of where it came from."""
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark

ROOT = Path(__file__).resolve().parent.parent
RAW_FILE = ROOT / "data" / "raw" / "consumer_electronics_sales_data.csv"
BRONZE_PATH = ROOT / "data" / "bronze" / "electronics_sales"
SOURCE_URL = ("https://www.kaggle.com/datasets/rabieelkharoua/"
              "consumer-electronics-sales-dataset")

spark = get_spark("bronze")

# 1. Read the CSV. Every column stays as text, exactly as in the file.
raw = spark.read.option("header", True).csv(str(RAW_FILE))

# 2. Add columns that record where the data came from.
bronze = (
    raw
    .withColumn("ingest_timestamp", F.current_timestamp())
    .withColumn("source_file", F.lit(RAW_FILE.name))
    .withColumn("source_url", F.lit(SOURCE_URL))
    .withColumn("source_publisher", F.lit("rabieelkharoua"))
)

# 3. Save as a Delta table.
bronze.write.format("delta").mode("overwrite").save(str(BRONZE_PATH))

# 4. Read it back and check nothing was lost.
saved = spark.read.format("delta").load(str(BRONZE_PATH))
print("Rows in CSV:   ", raw.count())
print("Rows in Bronze:", saved.count())
saved.printSchema()
saved.select("ProductID", "ProductCategory", "ProductPrice",
             "ingest_timestamp", "source_file").show(5, truncate=False)

spark.stop()
