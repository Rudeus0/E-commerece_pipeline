# Olist E-Commerce Data Pipeline

[![tests](https://github.com/Rudeus0/olist-ecommerce-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/Rudeus0/olist-ecommerce-pipeline/actions/workflows/tests.yml)

A pandas pipeline for the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). It loads eight of the nine CSV files, builds two analysis-ready tables (one row per order, one row per order item), and stops with an error if the output does not reconcile with the source data.

## Why two tables

My first version joined orders, items, payments and reviews on `order_id` into one table. It had **119,143 rows for 99,441 orders**, and its summed item price was **14,273,699.65 against 13,591,643.70 in the source items table (+5.02%)**.

Items, payments and reviews can each have several rows per order, so joining them together repeats rows. For example, an order with 2 items and 2 payments becomes 4 rows, and its item prices are counted twice.

| Source table | Orders covered | Orders with more than one row | Max rows per order |
|---|---|---|---|
| items | 98,666 | 9,803 | 21 |
| payments | 99,440 | 2,961 | 29 |
| reviews | 98,673 | 547 | 3 |

The fix was to decide what one row means in each output table:

| Table | One row per | Rows | Columns | Contains |
|---|---|---|---|---|
| `orders_table.csv` | order | 99,441 | 20 | order fields, customer, payment totals, item totals, latest review score |
| `items_table.csv` | order item | 112,650 | 30 | item, order, customer, product, English category, seller |

Payments and reviews belong to the order, so they are reduced to one row per order before joining. Items live in their own table and are never summed across a join.

## How correctness is checked

- **Input validation** (`src/validation.py`): required columns exist and the expected keys are unique. Otherwise the run stops with a list of every problem found.
- **Validated joins** (`safe_merge`): pandas `validate=` (`1:1` for order-level joins after aggregation, `m:1` for item-level joins) plus a row-count check after every merge.
- **Reconciliation** (`check_totals`): row counts, item price totals and payment totals must match the source tables to within R$0.01, otherwise the run raises `ValueError`.
- **Quality report:** counts of suspicious records are logged on every run (see below).
- **Tests:** 8 pytest tests on small hand-built tables. They run without the Kaggle data and in CI on every push.

## Data quality findings

Counts from the current run:

| Check | Result |
|---|---|
| Duplicate rows removed | 0 (both tables) |
| Delivered before purchase | 0 |
| Item price ≤ 0 | 0 |
| Orders without items | 775 (603 `unavailable`, 164 `canceled`, 5 `created`, 2 `invoiced`, 1 `shipped`) |
| Orders without payments | 1 |
| Orders without a review | 768 |
| Orders with more than one review | 547 (the latest is kept) |
| `review_id` not unique | 814 rows repeat an earlier `review_id` (not investigated) |
| `delivered` orders with no delivery date | 8 (cause not investigated) |
| Products with no category | 610 (their items have a null category) |
| Payment total ≠ items + freight (> R$0.01) | 304 of 98,666 orders with items (0.31%) |

### Payment mismatches

264 of the 304 (86.8%) paid more than items + freight. One of the 304 is an order with items and no payment record. The mismatch rate rises with the number of installments, and orders with a voucher mismatch less often, not more.

| Max installments | Mismatched | Orders | Rate |
|---|---|---|---|
| 1 | 34 | 47,825 | 0.07% |
| 2-3 | 53 | 22,662 | 0.23% |
| 4-6 | 108 | 16,097 | 0.67% |
| 7-12 | 102 | 11,897 | 0.86% |
| 13+ | 6 | 184 | 3.3% (few events) |

| Voucher used | Mismatched | Orders | Rate |
|---|---|---|---|
| no | 297 | 94,900 | 0.31% |
| yes | 7 | 3,766 | 0.19% |

This is consistent with installment charges, but I have not verified the cause. The 304th mismatch is the order with no payment record, which appears in neither table above. Reproduce these tables with `python -m scripts.payment_reconciliation`.

## Design decisions and limitations

- **Review choice:** an order can have up to 3 reviews. I keep the latest by creation date, then by answer timestamp. This is a judgement call.
- **Missing values:** orders with no items or payments get 0 in the count and total columns. A missing review score stays empty, because "no review" is not a score of 0.
- **Geolocation is not loaded:** it is not needed for order-level analysis. `setup_data.py` still downloads all nine files.
- **`customer_id` is unique per order** in this dataset (99,441 values in both tables). Use `customer_unique_id` to count distinct customers.
- **No status filter:** both tables keep every `order_status`. Filter before computing revenue.
- **Categories:** 610 products have no category, so their items have a null category. I did not check whether every category has an English translation.
- **CSV output drops dtypes.** Read the processed files with `parse_dates`.

## Problems found and how they were fixed

1. **Join fan-out.** Three tables with several rows per order were joined on one key. I found it by comparing the merged table with its source (119,143 rows against 112,650 items, price +5.02%). Fix: two tables with a defined grain, and aggregation before joining.
2. **Checks that could not fail.** A log line printed the input shape as the shape "after cleaning", and the tests asserted the buggy output (119,143 rows × 40 columns). Fix: log the cleaned frame, and test that joins do not change row counts and totals do not drift.
3. **Validation that never ran.** The scanner script was not called by the pipeline, covered 2 of 9 files and only logged a warning. Fix: `validate_inputs` runs inside `run_pipeline` and raises.
4. **Errors swallowed during setup.** `setup_data.py` logged a failed download and exited normally. Fix: log the exception and re-raise.
5. **Floating-point noise.** The first mismatch count was 382. Rounding the difference to cents gave 304.
6. **A row lost in a group-by.** The installment table summed to 303 of 304 mismatches. The missing one was the order with items and no payments, dropped by `pd.cut` because its installments were NaN. I found it by reconciling counts.
7. **Missing values after left joins.** Count and total columns became NaN and floats. Fix: fill with 0 and cast counts to integers, leaving the review score empty.
8. **Smaller fixes:** wrong join key (`order_id` instead of `customer_id` for customers), dictionary keys not matching file names (`file.stem`), multi-column selection (`df[[...]]`), aggregated column names that did not match, a misspelled review column, and module-level code that ran before the data was loaded.

## Project structure

```
.github/workflows/tests.yml        # runs pytest on every push (Python 3.12)
src/
  config.py                        # paths
  utils.py                         # logger (file + console)
  validation.py                    # input checks
  cleaning.py                      # load, aggregate, merge, clean, reconcile
scripts/payment_reconciliation.py  # analysis behind the payment findings
notebooks/data_profiling.ipynb     # key and cardinality audit behind the design
tests/test_cleaning.py
setup_data.py                      # downloads the data from Kaggle
main.py                            # entry point
requirements.txt
```

## Run it

```bash
git clone https://github.com/Rudeus0/olist-ecommerce-pipeline.git
cd olist-ecommerce-pipeline
python -m venv .venv
.venv\Scripts\activate          # Windows; on Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
python setup_data.py            # downloads the dataset into data/raw/
python main.py                  # writes data/processed/orders_table.csv and items_table.csv
pytest
```

`setup_data.py` uses `kagglehub`. If Kaggle asks for credentials, create an API token in your Kaggle account settings (see the kagglehub documentation). Logs are written to `logs/pipeline.log`. CI runs on Python 3.12, and I developed on 3.14. To open the notebook, run `pip install jupyter`.

## Tests

```bash
pytest
```

The 8 tests use small hand-built tables, so they run in about a second without the Kaggle data.

Covered:
- the order table has one row per order, and item and payment totals are not double counted
- the latest review wins when an order has several
- `safe_merge` rejects a right-hand table with duplicate keys
- `check_totals` passes on consistent data and raises when a total is off
- `clean_data` removes a planted duplicate row
- `validate_inputs` raises when tables are missing

Not covered: `build_item_table`, `quality_report`, the per-column checks in `validate_inputs`, and a full run on the real data (`python main.py` does that).

## Using the output

```python
import pandas as pd

items = pd.read_csv("data/processed/items_table.csv")
items.groupby("product_category_name_english")["price"].sum().nlargest(5)
```

Use the items table for revenue by category or seller. Summing prices on the orders table is fine for order-level totals, but never join the two tables back together on `order_id`.