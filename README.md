[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/Nvxy3054)
# ETL Pipeline — Amman Digital Market

## Overview

This project implements a Python ETL (Extract, Transform, Load) pipeline for **Amman Digital Market**, a fictional Jordanian online marketplace. The pipeline:

1. **Extracts** raw data from four PostgreSQL tables (`customers`, `products`, `orders`, `order_items`)
2. **Transforms** the data by filtering bad records, computing line totals, and aggregating to a customer-level analytics summary
3. **Validates** the transformed data against a set of data quality rules
4. **Loads** the final summary to a new `customer_analytics` PostgreSQL table and to `output/customer_analytics.csv`

---

## Setup

### 1. Start PostgreSQL container

```bash
docker run -d --name postgres-m3-int \
  -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=amman_market \
  -p 5432:5432 -v pgdata_m3_int:/var/lib/postgresql/data \
  postgres:15-alpine
```

### 2. Load schema and seed data

```bash
psql -h localhost -U postgres -d amman_market -f schema.sql
psql -h localhost -U postgres -d amman_market -f seed_data.sql
```

Verify with:

```bash
psql -h localhost -U postgres -d amman_market -c "\dt"
# Should show: customers, order_items, orders, products
```

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

---

## How to Run

```bash
python etl_pipeline.py
```

The pipeline will print progress at every stage:

```
============================================================
ETL Pipeline — Amman Digital Market
============================================================

[1/4] Connecting to database...
  Connection successful.

[2/4] Extracting tables...
  [EXTRACT] customers: 112 rows
  [EXTRACT] products: 30 rows
  [EXTRACT] orders: 515 rows
  [EXTRACT] order_items: ~1200 rows
  Total rows extracted: ...

[3/4] Transforming data...
  [TRANSFORM] Orders after removing cancelled: N (removed M)
  [TRANSFORM] Suspicious items (qty > 100) removed: K
  [TRANSFORM] Customer summary rows: ...

[4/5] Validating data quality...
  [VALIDATE] no_null_customer_id: PASS
  ...

[5/5] Loading results...
  [LOAD] Wrote N rows to PostgreSQL table 'customer_analytics'
  [LOAD] Wrote N rows to output/customer_analytics.csv
```

To use a custom database URL, set the `DATABASE_URL` environment variable:

```bash
DATABASE_URL="postgresql+psycopg://user:pass@host:5432/dbname" python etl_pipeline.py
```

---

## Output

`output/customer_analytics.csv` contains one row per customer who placed at least one non-cancelled order with no suspicious line items:

| Column | Description |
|---|---|
| `customer_id` | Primary key from the `customers` table |
| `customer_name` | Full name of the customer |
| `city` | City of the customer (may be NULL in source data) |
| `total_orders` | Number of distinct non-cancelled orders |
| `total_revenue` | Sum of `quantity × unit_price` across all qualifying order items |
| `avg_order_value` | `total_revenue / total_orders` |
| `top_category` | Product category generating the highest revenue for this customer |

---

## Quality Checks

The `validate()` function runs five checks on the transformed DataFrame. Any failure raises a `ValueError` and halts the pipeline.

| Check | Why it matters |
|---|---|
| **No null `customer_id`** | Every row must be traceable to a specific customer; a null ID means a join failure or corrupted data |
| **No null `customer_name`** | Analytics without an identifiable customer name are meaningless |
| **`total_revenue > 0`** | A customer with zero revenue in the summary indicates a logic error (all items filtered out yet the customer appears) |
| **No duplicate `customer_id`** | Each customer must appear exactly once; duplicates would inflate row counts and confuse downstream consumers |
| **`total_orders > 0`** | A customer with zero orders in the summary means the aggregation is inconsistent |

### Known data quality issues in seed data

| Issue | Handling |
|---|---|
| ~10 % of orders have `status = 'cancelled'` | Filtered out during transform before aggregation |
| Some customers have `NULL city` | Preserved in the output (not a blocking issue) |
| 7 `order_items` rows have `quantity > 100` | Treated as data-entry errors; filtered out before computing line totals |

---

## Run Tests

```bash
pytest tests/test_etl.py -v
```

Tests cover:
- `test_transform_filters_cancelled` — cancelled orders are excluded from totals
- `test_transform_filters_suspicious_quantity` — items with `quantity > 100` are excluded
- `test_validate_catches_nulls` — `validate()` raises `ValueError` on null `customer_id`

---

## License

This repository is provided for educational use only. See [LICENSE](LICENSE) for terms.

You may clone and modify this repository for personal learning and practice, and reference code you wrote here in your professional portfolio. Redistribution outside this course is not permitted.
