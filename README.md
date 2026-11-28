# Sales Data Processing and Business Intelligence Using Spark DataFrames

Assignment 2 - DataFrame Operations and Spark Architecture (Big Data Analytics).

## Contents
| Path | Purpose |
|---|---|
| `data/sales_data.csv` | Dataset (3,012 rows, ~185 KB), created for this assignment, includes deliberately dirty rows |
| `scripts/generate_dataset.py` | Script that generated the dataset (seeded, reproducible) |
| `src/main/scala/SalesAnalysis.scala` | Scala implementation of Tasks 1-7 |
| `notebooks/Assignment2_Sales_DataFrame_PySpark.ipynb` | PySpark version (Google Colab) |
| `docs/rdd_vs_dataframe.md` | Task 5 comparison |
| `docs/spark_architecture_and_optimization.md` | Tasks 6-7 explanation |
| `docs/expected_output.md` | Values your run should reproduce |

## Dataset
Synthetic retail data in INR: 6 categories, 28 products, 7 store locations (Mumbai, Delhi, Bengaluru, Chennai, Hyderabad, Kolkata, Pune), dates from 2025-01-01 to 2026-10-31.
Columns: `TransactionID, ProductName, Category, StoreLocation, QuantitySold, UnitPrice, TransactionDate`.
Deliberate data-quality problems: blank values, negative / zero / text quantities and prices, impossible dates and 12 duplicate transactions.
Regenerate with `python3 scripts/generate_dataset.py`.

## Run (Scala)
Requirements: JDK 11 or 17, sbt 1.9+.
```bash
sbt run
```
While the program is paused at the end, open http://localhost:4040 for the Spark UI (SQL tab and Jobs/Stages DAG), take screenshots, then press ENTER in the terminal.

## Run (PySpark)
Open the notebook in Google Colab, run all cells in order, upload `sales_data.csv` when asked.

## Task mapping
| Task | Where |
|---|---|
| 1-2 Dataset and DataFrame load | `TASK 1 & 2` section |
| 3 Schema, missing/invalid, totals, category/product/location revenue, > Rs.10,000 | `TASK 3a-3g` sections |
| 4 Grouping, aggregation, sorting, filtering | `TASK 4` (pivot, multi-agg, monthly, having-style filter, multi-sort) |
| 5 RDD vs DataFrame | `TASK 5` + `docs/rdd_vs_dataframe.md` |
| 6 Spark UI, execution plan, DAG | `TASK 6` (`explain`) + Spark UI screenshots |
| 7 Lazy evaluation and optimisation | `TASK 7` + `docs/spark_architecture_and_optimization.md` |
