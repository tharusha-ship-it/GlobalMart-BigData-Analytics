# GlobalMart Omnichannel Intelligence Platform
## 6DATA006W.1 Big Data Analytics — Coursework 2
### ODD Track: Consumer Electronics Sales & Purchase Intention

---

## 1. Project Overview

This project implements an end-to-end cloud data platform for the GlobalMart Omnichannel Intelligence Platform scenario. The ODD track focuses on consumer electronics sales and the prediction of customer purchase intention.

The coursework is organised into four phases:

1. **Phase 1 — Batch Lakehouse and Spark:** Bronze/Silver/Gold data processing, Delta Lake and SCD Type 2.
2. **Phase 2 — Real-Time Streaming:** event production, Azure Event Hubs, Azure Stream Analytics and an Azure Function.
3. **Phase 3 — Operational Serving and Analytics:** Azure Cosmos DB, Azure Data Explorer (ADX) and a Streamlit dashboard.
4. **Phase 4 — Applied ML and Generative AI:** AutoML classification, evidence-grounded LLM summarisation, content-safety checks and GitHub Actions.

> **README status: In progress.** The GitHub repository and folder structure exist. Phase 1, the KQL queries and the dashboard have been run. The code for Phase 2, Cosmos DB and Phase 4 is written but has not been run in Azure yet. Update this document as the work progresses, and describe components as completed only after they have been implemented and tested.

## 2. Student Information

| Field | Details |
|---|---|
| Student name | Tharusha Dharmappriya |
| Student ID | 20241159 |
| Terminal digit (D0) | 9 |
| Allocated track | ODD — Consumer Electronics Sales & Purchase Intention |
| Module | 6DATA006W.1 Big Data Analytics |
| Academic year | 2026/2027 |
| Coursework | Coursework 2 — Continuous Practical Portfolio |

## 3. Dataset Information

### 3.1 Source

| Field | Verified details |
|---|---|
| Dataset | Predict Consumer Electronics Sales Dataset |
| Publisher | rabieelkharoua |
| Track | ODD |
| Kaggle URL | https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset |
| Downloaded archive | `archive.zip` |
| Original CSV filename | `consumer_electronics_sales_data.csv` |
| Rows | 9,000 |
| Columns | 9 |
| Date accessed | 17 December 2026 |
| Dataset licence | Creative Commons Attribution 4.0 International (CC BY 4.0): https://creativecommons.org/licenses/by/4.0/ |
| Attribution | "Predict Consumer Electronics Sales Dataset" by rabieelkharoua, Kaggle. The raw file is unchanged. Derived and generated columns are described in Section 4. |
| Nature of the data | Tagged "synthetic" by the publisher on Kaggle (to be confirmed on the page before submission) |

The uploaded archive contained one CSV file. The CSV was inspected directly. It contains 9,000 data records and 9 columns.

### 3.2 Native source columns

The inspected CSV contains the following columns and pandas-inferred data types:

| Native column | Inferred data type |
|---|---|
| `ProductID` | Integer (`int64`) |
| `ProductCategory` | String/object |
| `ProductBrand` | String/object |
| `ProductPrice` | Floating point (`float64`) |
| `CustomerAge` | Integer (`int64`) |
| `CustomerGender` | Integer (`int64`) |
| `PurchaseFrequency` | Integer (`int64`) |
| `CustomerSatisfaction` | Integer (`int64`) |
| `PurchaseIntent` | Integer (`int64`) |

The source target is `PurchaseIntent` (0/1). Confirm the publisher's label definitions and the meaning of encoded fields such as `CustomerGender` against the dataset documentation before interpreting them.

### 3.3 Initial data-quality inspection

| Check | Result |
|---|---:|
| Total records | 9,000 |
| Total columns | 9 |
| Missing values across all columns | 0 |
| Fully duplicated rows | 0 |

These are the results of the initial inspection of the supplied CSV. Any additional cleaning, validation or filtering performed later must be documented separately.

## 4. Data Architecture and Provenance

The project follows the Medallion Architecture. The original Kaggle file is retained in the raw-data area, while transformations are applied to create downstream data.

### 4.1 Bronze layer

- Ingest the downloaded Kaggle CSV without changing its native values or column names.
- Retain the original source file in `data/raw/`.
- Add ingestion metadata such as `ingest_timestamp`, `source_file` and source-provenance information in the Bronze output.
- Record the source URL, publisher, access date, filename and source record count.

### 4.2 Silver layer

Create the coursework's standardised fields while retaining the native source attributes:

| Silver field | ODD-track mapping |
|---|---|
| `record_id` (STRING) | Stable ID derived from source file and row position, or a native unique key |
| `product_id` (STRING) | `ProductID` cast to STRING |
| `category` (STRING) | `ProductCategory` |
| `primary_metric` (DOUBLE) | `ProductPrice` cast to DOUBLE |
| `secondary_metric` (DOUBLE) | `CustomerSatisfaction` cast to DOUBLE |
| `target_label` (INT) | Original `PurchaseIntent` label cast to INT |
| `event_timestamp` (TIMESTAMP) | Deterministic generated event time; the source has no assumed native event timestamp |
| `summary_context` (STRING) | Generated factual sentence based on brand, category, price and satisfaction |
| `scd_value` (DOUBLE) | `ProductPrice` used for product price history |

Document the actual transformation rules, data-type conversions, rejected records and output counts produced by your implementation.

### 4.3 Gold layer

Aggregate by `category` and `product_id` to calculate:

- Record count.
- Average `primary_metric` (product price; state the currency only if verified from the source).
- Average `secondary_metric` (customer satisfaction, on the source's 1–5 scale).
- Positive `target_label` rate (the proportion of records with `PurchaseIntent = 1`).

### 4.4 Generated and simulated data

The source dataset does not provide an assumed native event timestamp or original customer clickstream. Therefore, the coursework requires simulated shopping events to be clearly distinguished from native Kaggle observations.

For the ODD track:

- Simulate `view`, `cart` and `purchase` events from electronics records using documented rules.
- Calculate `metric_value = (CustomerSatisfaction - 3) / 2`, giving a range of -1 to 1.
- Generate `latency_ms` as simulated page-response latency.
- Generate event timestamps from a recorded replay-start time.
- Use documented deterministic seeds/rules for generated values.

Record the seed, generation logic, replay-start time and any timestamp adjustments used by your actual implementation. Do not describe simulated events or generated timestamps as original Kaggle data.

### 4.5 SCD Type 2

Use `ProductPrice` as the ODD-track `scd_value` to demonstrate product price history. Document the deterministic synthetic change batch and show how the implementation closes the previous current record and inserts a new current record using fields such as `is_current`, `valid_from` and `valid_to`. Keep the original Kaggle data unchanged.

## 5. Repository Structure

The folders below have been created. Each phase folder holds its own scripts.

```text
GlobalMart-BigData-Analytics/
├── data/
│   ├── raw/
│   ├── silver/
│   └── gold/
├── phase1_lakehouse/
├── phase2_streaming/
├── phase3_serving/
├── phase4_mlops/
├── tests/
├── evidence/
├── .github/
│   └── workflows/
│       └── evaluate.yml
├── requirements.txt
├── README.md
└── .gitignore
```

The repository should eventually include the scripts, SQL/KQL files, configuration examples and evidence required by the coursework. Do not commit credentials or generated cloud resources.

## 6. Technologies and Services

List the technologies actually used in the submitted implementation. The coursework may involve:

- Python and PySpark
- Delta Lake
- Azure Data Lake Storage Gen2
- Azure Event Hubs
- Azure Stream Analytics
- Azure Functions
- Azure Cosmos DB for NoSQL
- Azure Data Explorer and KQL
- Streamlit
- Azure Machine Learning
- Microsoft Foundry (Azure AI Studio) or GitHub Models
- GitHub Actions

## 7. Installation and Dataset Setup

### 7.1 Clone the repository

```bash
git clone https://github.com/tharusha-ship-it/GlobalMart-BigData-Analytics.git
cd GlobalMart-BigData-Analytics
```

### 7.2 Create and activate a virtual environment

```bash
python -m venv .venv
```

Windows:

```bash
.venv\Scripts\activate
```

macOS/Linux:

```bash
source .venv/bin/activate
```

### 7.3 Install dependencies

```bash
pip install -r requirements.txt
```

### 7.4 Download the ODD dataset

Install and configure the Kaggle CLI using your own Kaggle account credentials. Then run:

```bash
pip install kaggle
kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw/
```

Verify that the downloaded file is `consumer_electronics_sales_data.csv` and inspect its columns and row count. Do not overwrite or alter the original source file when preparing Bronze data.

## 8. Execution Guide

Run every command from the repository root. Scripts with a `--dry-run` option can be checked without Azure.

### Phase 1 — Lakehouse and Spark

Prerequisites: Java 17, Python 3.12 and the packages in `requirements.txt`. Run these from the repository root, in this order:

```bash
python phase1_lakehouse/bronze.py
python phase1_lakehouse/silver.py
python phase1_lakehouse/gold.py
python phase1_lakehouse/scd2.py
python phase1_lakehouse/execution_plans.py
```

The Delta tables are written to `data/bronze/`, `data/silver/` and `data/gold/`, which are not committed. Saved results are in `evidence/`.

### Phase 2 — Streaming

Status: the code is written. The Azure services are not set up yet.

```bash
python phase2_streaming/producer.py --dry-run --seconds 5
python phase2_streaming/producer.py
```

The first command prints events without using Azure. The second sends them to Event Hubs and needs a `.env` file (copy `.env.example` and fill in your own values).

- **Simulated data:** products and satisfaction scores come from the Kaggle file. The event type, latency, event ID and event time are generated with seed 20241159. Every event ID starts with `sim-`, and each message carries the property `data_origin = simulated`.
- **Event type rules (view / cart / purchase):** 80% / 20% / 0% when `PurchaseIntent` is 0, and 50% / 30% / 20% when it is 1.
- **Latency rule:** 95% of events take 80 to 600 ms, and 5% take 1,000 to 3,000 ms.
- **Event time:** evenly spaced from the replay start, which is recorded in `evidence/phase2_replay_log.jsonl`.
- **Alert rule:** `AvgMetricValue` below 0. This is a coursework threshold, not a real policy.

### Phase 3 — Serving and Dashboard

```bash
python phase3_serving/export_data.py
python phase3_serving/cosmos_load.py --dry-run
python phase3_serving/cosmos_load.py
python phase3_serving/cosmos_benchmark.py
python -m streamlit run phase3_serving/app.py
```

- **Cosmos DB:** `cosmos_load.py` loads 1,000 products (200 per category, chosen with seed 20241159). `cosmos_benchmark.py` records the Request Units that Azure reports for three kinds of read.
- **Dashboard:** it reads Cosmos DB when `COSMOS_ENDPOINT` and `COSMOS_KEY` are set in `.env`. When they are empty it reads `phase3_serving/data/gold_products.parquet`, so it still works after the cloud resources are deleted.
- **Data Explorer:** run the files in `phase3_serving/kql/` in number order, after loading `phase3_serving/data/silver_for_adx.csv`.

### Phase 4 — ML, LLM and CI

```bash
python phase4_mlops/prepare_automl_data.py
python phase4_mlops/llm_inference.py --dry-run
python phase4_mlops/llm_inference.py
python phase4_mlops/content_safety_test.py
ruff check .
pytest
```

- **AutoML data:** 7,200 training rows and 1,800 test rows, split so that both keep the same share of buyers. `ProductID` is left out.
- **Summary script:** the model's answer is saved only if it matches the JSON schema and every number in it appears in the evidence.
- **Safety test:** eight prompts written for this test, one benign and one adversarial in each of four categories.
- **GitHub Actions:** `.github/workflows/evaluate.yml` runs the style check and the tests on every push. It needs no Azure keys.

## 9. Configuration and Security

Store credentials in environment variables or a local `.env` file. Add local secret files to `.gitignore`.

Never commit:
- Azure connection strings or keys.
- API tokens or passwords.
- Kaggle credentials such as `kaggle.json`.
- Personal access tokens.
- Other confidential configuration values.

Provide a `.env.example` containing variable names and placeholder values only, if your project requires it.

## 10. Evidence and Demonstration Video

**Repository URL:** https://github.com/tharusha-ship-it/GlobalMart-BigData-Analytics

**Demonstration video:** Not available yet — add after recording the required demonstration

The coursework requires a 2–3 minute demonstration video showing the cloud pipeline executing before resource teardown. Ensure the video link is accessible to the assessors.

## 11. References

1. University of Westminster, 6DATA006W.1 Big Data Analytics, Coursework 2 assessment specification.
2. Kaggle, Predict Consumer Electronics Sales Dataset: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset
3. Microsoft Learn, Azure documentation: https://learn.microsoft.com/azure/
4. Apache Spark documentation: https://spark.apache.org/docs/latest/
5. Streamlit documentation: https://docs.streamlit.io/

---

**End of README**
