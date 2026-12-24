"""Prepare the training and test data for Azure Machine Learning AutoML.

Run: python phase4_mlops/prepare_automl_data.py

Each product appears once and there are no real dates, so a grouped or
time-based split is not possible. A stratified split is used instead: both
files keep the same share of buyers.
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RAW_CSV = ROOT / "data" / "raw" / "consumer_electronics_sales_data.csv"
OUTPUT = ROOT / "phase4_mlops" / "automl_data"
SEED = 20241159
TEST_SHARE = 0.2

TARGET = "PurchaseIntent"
# ProductID is left out: it is a row number, not something to learn from.
FEATURES = ["ProductCategory", "ProductBrand", "ProductPrice", "CustomerAge",
            "CustomerGender", "PurchaseFrequency", "CustomerSatisfaction"]

# Azure ML needs this small file next to each CSV to read it as a table.
MLTABLE = """$schema: https://azuremlschemas.azureedge.net/latest/MLTable.schema.json
type: mltable
paths:
  - file: ./{name}.csv
transformations:
  - read_delimited:
      delimiter: ','
      encoding: utf8
      header: all_files_same_headers
"""


def split(data):
    """Take 20% of the buyers and 20% of the non-buyers for testing."""
    test = data.groupby(TARGET).sample(frac=TEST_SHARE, random_state=SEED)
    train = data.drop(test.index)
    return train.sample(frac=1, random_state=SEED), test.sort_index()


def main():
    data = pd.read_csv(RAW_CSV)
    if not data["ProductID"].is_unique:
        raise ValueError("A product repeats, so a grouped split is needed.")
    train, test = split(data)

    for name, part in (("train", train), ("test", test)):
        folder = OUTPUT / name
        folder.mkdir(parents=True, exist_ok=True)
        part[FEATURES + [TARGET]].to_csv(folder / f"{name}.csv", index=False)
        (folder / "MLTable").write_text(MLTABLE.format(name=name),
                                        encoding="utf-8")
        print(f"{name:<6}{len(part):>6,} rows | buyers {part[TARGET].mean():.1%}")

    # The simplest possible "model" says yes to everyone. AutoML must beat it.
    share = test[TARGET].mean()
    print("\nBaseline (always predict 1) on the test data")
    print(f"  Accuracy {share:.3f} | F1 {2 * share / (1 + share):.3f} "
          "| ROC-AUC 0.500")

    print("\nShare of buyers by CustomerGender code:")
    print(train.groupby("CustomerGender")[TARGET].mean().round(3).to_string())


if __name__ == "__main__":
    main()
