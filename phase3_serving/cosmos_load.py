"""Load 1,000 Gold products into Azure Cosmos DB (serverless).

Check the data without Azure:  python phase3_serving/cosmos_load.py --dry-run
Load into Cosmos DB:           python phase3_serving/cosmos_load.py
"""
import argparse
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
GOLD_FILE = ROOT / "phase3_serving" / "data" / "gold_products.parquet"
SEED = 20241159
PER_CATEGORY = 200           # 5 categories x 200 = 1,000 products


def build_documents():
    """Pick 200 products per category and shape them as JSON documents."""
    gold = pd.read_parquet(GOLD_FILE)
    sample = gold.groupby("category").sample(n=PER_CATEGORY,
                                             random_state=SEED)
    return [
        {
            "id": row.product_id,             # same as product_id, so a
            "product_id": row.product_id,     # point read needs one value
            "category": row.category,
            "primary_metric": float(row.primary_metric),
            "secondary_metric": float(row.secondary_metric),
            "target_label": int(row.target_label),
        }
        for row in sample.itertuples()
    ]


def compare_partition_keys(documents):
    """Show how evenly each possible key would spread the documents."""
    data = pd.DataFrame(documents)
    print("\nPossible key   Values   Largest share of documents")
    for key in ("product_id", "category"):
        counts = data[key].value_counts()
        print(f"/{key:<13} {len(counts):>6,}   {counts.max() / len(data):.1%}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true",
                        help="check the documents without using Azure")
    args = parser.parse_args()

    documents = build_documents()
    print("Documents ready:", len(documents))
    print("Example:", documents[0])
    compare_partition_keys(documents)
    if args.dry_run:
        return

    load_dotenv(ROOT / ".env")
    endpoint, key = os.getenv("COSMOS_ENDPOINT"), os.getenv("COSMOS_KEY")
    if not endpoint or not key:
        sys.exit("Add COSMOS_ENDPOINT and COSMOS_KEY to the .env file first.")

    from azure.cosmos import CosmosClient, PartitionKey
    database = CosmosClient(endpoint, credential=key) \
        .create_database_if_not_exists("GlobalMart")
    container = database.create_container_if_not_exists(
        id="Products", partition_key=PartitionKey(path="/product_id"))

    charges = []

    def upsert(document):
        # Upsert = insert, or replace if the id is already there. Running
        # this script twice therefore does not create duplicates.
        container.upsert_item(document, response_hook=lambda headers, _:
                              charges.append(float(
                                  headers["x-ms-request-charge"])))

    # Send 10 at a time, which is faster than one after another.
    with ThreadPoolExecutor(max_workers=10) as pool:
        list(pool.map(upsert, documents))

    stored = list(container.query_items("SELECT VALUE COUNT(1) FROM c",
                                        enable_cross_partition_query=True))[0]
    print(f"\nDocuments in Cosmos DB: {stored:,}")
    print(f"Total write cost: {sum(charges):,.2f} RU "
          f"({sum(charges) / len(charges):.2f} RU per document)")


if __name__ == "__main__":
    main()
