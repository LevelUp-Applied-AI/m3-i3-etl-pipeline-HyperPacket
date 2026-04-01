"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""
import os

import pandas as pd
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------------
# Default connection string — override via DATABASE_URL environment variable
# ---------------------------------------------------------------------------
DEFAULT_DB_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/amman_market"


# ---------------------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------------------
def extract(engine):
    """Extract all source tables from PostgreSQL into DataFrames.

    Args:
        engine: SQLAlchemy engine connected to the amman_market database

    Returns:
        dict: {"customers": df, "products": df, "orders": df, "order_items": df}
    """
    tables = ["customers", "products", "orders", "order_items"]
    data = {}
    for table in tables:
        df = pd.read_sql(f"SELECT * FROM {table}", engine)
        print(f"  [EXTRACT] {table}: {len(df)} rows")
        data[table] = df
    return data


# ---------------------------------------------------------------------------
# TRANSFORM
# ---------------------------------------------------------------------------
def transform(data_dict):
    """Transform raw data into customer-level analytics summary.

    Steps:
    1. Join orders with order_items and products
    2. Compute line_total (quantity * unit_price)
    3. Filter out cancelled orders (status = 'cancelled')
    4. Filter out suspicious quantities (quantity > 100)
    5. Aggregate to customer level: total_orders, total_revenue,
       avg_order_value, top_category

    Args:
        data_dict: dict of DataFrames from extract()

    Returns:
        DataFrame: customer-level summary with columns:
            customer_id, customer_name, city, total_orders,
            total_revenue, avg_order_value, top_category
    """
    customers = data_dict["customers"]
    products = data_dict["products"]
    orders = data_dict["orders"]
    order_items = data_dict["order_items"]

    # Step 1: Filter out cancelled orders
    active_orders = orders[orders["status"] != "cancelled"].copy()
    print(f"  [TRANSFORM] Orders after removing cancelled: {len(active_orders)} "
          f"(removed {len(orders) - len(active_orders)})")

    # Step 2: Join order_items to active orders
    items = order_items.merge(active_orders[["order_id", "customer_id"]], on="order_id", how="inner")

    # Step 3: Filter out suspicious quantities (> 100)
    suspicious = items[items["quantity"] > 100]
    print(f"  [TRANSFORM] Suspicious items (qty > 100) removed: {len(suspicious)}")
    items = items[items["quantity"] <= 100].copy()

    # Step 4: Join products to get unit_price and category
    items = items.merge(
        products[["product_id", "product_name", "category", "unit_price"]],
        on="product_id",
        how="left",
    )

    # Step 5: Compute line_total
    items["line_total"] = items["quantity"] * items["unit_price"]

    # Step 6: Join customers to get customer_name and city
    items = items.merge(
        customers[["customer_id", "customer_name", "city"]],
        on="customer_id",
        how="left",
    )

    # Step 7: Aggregate to customer level
    # -- total_orders: count of distinct orders per customer
    order_counts = (
        items.groupby("customer_id")["order_id"]
        .nunique()
        .reset_index(name="total_orders")
    )

    # -- total_revenue: sum of line_total per customer
    revenue = (
        items.groupby("customer_id")["line_total"]
        .sum()
        .reset_index(name="total_revenue")
    )

    # -- top_category: category with highest revenue per customer
    cat_revenue = (
        items.groupby(["customer_id", "category"])["line_total"]
        .sum()
        .reset_index(name="cat_revenue")
    )
    top_cat = (
        cat_revenue.sort_values("cat_revenue", ascending=False)
        .drop_duplicates(subset="customer_id")
        [["customer_id", "category"]]
        .rename(columns={"category": "top_category"})
    )

    # -- Build customer_name / city lookup (deduplicated)
    customer_info = customers[["customer_id", "customer_name", "city"]].drop_duplicates("customer_id")

    # Step 8: Merge all aggregates together
    summary = (
        order_counts
        .merge(revenue, on="customer_id")
        .merge(top_cat, on="customer_id")
        .merge(customer_info, on="customer_id")
    )

    # Step 9: Compute avg_order_value
    summary["avg_order_value"] = summary["total_revenue"] / summary["total_orders"]

    # Step 10: Round monetary columns for readability
    summary["total_revenue"] = summary["total_revenue"].round(2)
    summary["avg_order_value"] = summary["avg_order_value"].round(2)

    # Step 11: Reorder columns as specified
    summary = summary[
        ["customer_id", "customer_name", "city", "total_orders", "total_revenue",
         "avg_order_value", "top_category"]
    ].sort_values("customer_id").reset_index(drop=True)

    print(f"  [TRANSFORM] Customer summary rows: {len(summary)}")
    return summary


# ---------------------------------------------------------------------------
# VALIDATE
# ---------------------------------------------------------------------------
def validate(df):
    """Run data quality checks on the transformed DataFrame.

    Checks:
    - No nulls in customer_id or customer_name
    - total_revenue > 0 for all customers
    - No duplicate customer_ids
    - total_orders > 0 for all customers

    Args:
        df: transformed customer summary DataFrame

    Returns:
        dict: {check_name: bool} for each check

    Raises:
        ValueError: if any critical check fails
    """
    results = {}

    # Check 1: No nulls in customer_id
    check = "no_null_customer_id"
    passed = df["customer_id"].notna().all()
    results[check] = bool(passed)
    print(f"  [VALIDATE] {check}: {'PASS' if passed else 'FAIL'}")

    # Check 2: No nulls in customer_name
    check = "no_null_customer_name"
    passed = df["customer_name"].notna().all()
    results[check] = bool(passed)
    print(f"  [VALIDATE] {check}: {'PASS' if passed else 'FAIL'}")

    # Check 3: total_revenue > 0 for all customers
    check = "positive_total_revenue"
    passed = (df["total_revenue"] > 0).all()
    results[check] = bool(passed)
    print(f"  [VALIDATE] {check}: {'PASS' if passed else 'FAIL'}")

    # Check 4: No duplicate customer_ids
    check = "no_duplicate_customer_id"
    passed = not df["customer_id"].duplicated().any()
    results[check] = bool(passed)
    print(f"  [VALIDATE] {check}: {'PASS' if passed else 'FAIL'}")

    # Check 5: total_orders > 0 for all customers
    check = "positive_total_orders"
    passed = (df["total_orders"] > 0).all()
    results[check] = bool(passed)
    print(f"  [VALIDATE] {check}: {'PASS' if passed else 'FAIL'}")

    # Raise on any failure
    failed = [k for k, v in results.items() if not v]
    if failed:
        raise ValueError(f"Data quality checks FAILED: {failed}")

    return results


# ---------------------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------------------
def load(df, engine, csv_path):
    """Load customer summary to PostgreSQL table and CSV file.

    Args:
        df: validated customer summary DataFrame
        engine: SQLAlchemy engine
        csv_path: path for CSV output
    """
    # Ensure output directory exists
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)

    # Write to PostgreSQL
    df.to_sql("customer_analytics", engine, if_exists="replace", index=False)
    print(f"  [LOAD] Wrote {len(df)} rows to PostgreSQL table 'customer_analytics'")

    # Write to CSV
    df.to_csv(csv_path, index=False)
    print(f"  [LOAD] Wrote {len(df)} rows to {csv_path}")


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------
def main():
    """Orchestrate the ETL pipeline: extract → transform → validate → load."""
    db_url = os.environ.get("DATABASE_URL", DEFAULT_DB_URL)
    csv_output = os.path.join(os.path.dirname(__file__), "output", "customer_analytics.csv")

    print("=" * 60)
    print("ETL Pipeline — Amman Digital Market")
    print("=" * 60)

    # 1. Connect
    print("\n[1/4] Connecting to database...")
    engine = create_engine(db_url)
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    print("  Connection successful.")

    # 2. Extract
    print("\n[2/4] Extracting tables...")
    data = extract(engine)
    total_extracted = sum(len(df) for df in data.values())
    print(f"  Total rows extracted: {total_extracted}")

    # 3. Transform
    print("\n[3/4] Transforming data...")
    summary = transform(data)
    print(f"  Customer summary rows: {len(summary)}")

    # 4. Validate
    print("\n[4/5] Validating data quality...")
    checks = validate(summary)
    passed = sum(v for v in checks.values())
    print(f"  Checks passed: {passed}/{len(checks)}")

    # 5. Load
    print("\n[5/5] Loading results...")
    load(summary, engine, csv_output)

    print("\n" + "=" * 60)
    print("ETL pipeline completed successfully.")
    print(f"  Customers in analytics table: {len(summary)}")
    print(f"  Output CSV: {csv_output}")
    print("=" * 60)


if __name__ == "__main__":
    main()
