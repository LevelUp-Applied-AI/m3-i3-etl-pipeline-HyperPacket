"""Tests for the ETL pipeline — Amman Digital Market."""
import pandas as pd
import pytest

from etl_pipeline import transform, validate


# ---------------------------------------------------------------------------
# Helpers: minimal DataFrames that satisfy the transform() join chain
# ---------------------------------------------------------------------------

def _base_data_dict():
    """Return a minimal but complete data_dict for testing."""
    customers = pd.DataFrame({
        "customer_id": [1, 2],
        "customer_name": ["Alice", "Bob"],
        "city": ["Amman", "Irbid"],
        "email": ["alice@test.com", "bob@test.com"],
        "registration_date": ["2024-01-01", "2024-01-02"],
    })
    products = pd.DataFrame({
        "product_id": [1, 2],
        "product_name": ["Widget A", "Widget B"],
        "category": ["Electronics", "Books"],
        "unit_price": [10.0, 20.0],
    })
    orders = pd.DataFrame({
        "order_id": [101, 102, 103],
        "customer_id": [1, 1, 2],
        "order_date": ["2024-02-01", "2024-02-02", "2024-02-03"],
        "status": ["completed", "completed", "completed"],
    })
    order_items = pd.DataFrame({
        "item_id": [1, 2, 3],
        "order_id": [101, 102, 103],
        "product_id": [1, 2, 1],
        "quantity": [2, 1, 3],
    })
    return {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
    }


# ---------------------------------------------------------------------------
# Test 1: cancelled orders are excluded
# ---------------------------------------------------------------------------

def test_transform_filters_cancelled():
    """Cancelled orders must be excluded from the customer summary."""
    data = _base_data_dict()

    # Add a cancelled order for customer 1
    cancelled_order = pd.DataFrame({
        "order_id": [999],
        "customer_id": [1],
        "order_date": ["2024-03-01"],
        "status": ["cancelled"],
    })
    data["orders"] = pd.concat([data["orders"], cancelled_order], ignore_index=True)

    # Add an item for the cancelled order
    cancelled_item = pd.DataFrame({
        "item_id": [999],
        "order_id": [999],
        "product_id": [1],
        "quantity": [5],
    })
    data["order_items"] = pd.concat([data["order_items"], cancelled_item], ignore_index=True)

    result = transform(data)

    # Customer 1 should still appear, but the cancelled order must not count
    customer1 = result[result["customer_id"] == 1].iloc[0]

    # With the cancelled order excluded, customer 1 has exactly 2 completed orders
    assert customer1["total_orders"] == 2, (
        f"Expected 2 orders for customer 1 (cancelled excluded), got {customer1['total_orders']}"
    )

    # Revenue must NOT include the cancelled item (5 * 10.0 = 50 extra)
    # Expected revenue: order 101 → 2*10=20, order 102 → 1*20=20 → total=40
    assert customer1["total_revenue"] == pytest.approx(40.0), (
        f"Expected total_revenue=40.0, got {customer1['total_revenue']}"
    )


# ---------------------------------------------------------------------------
# Test 2: suspicious quantities (> 100) are excluded
# ---------------------------------------------------------------------------

def test_transform_filters_suspicious_quantity():
    """Items with quantity > 100 must be excluded from the summary."""
    data = _base_data_dict()

    # Replace one legitimate item with a suspicious quantity
    data["order_items"] = pd.DataFrame({
        "item_id": [1, 2, 3, 4],
        "order_id": [101, 101, 102, 103],
        "product_id": [1, 2, 2, 1],
        "quantity": [2, 999, 1, 3],  # item 2 has qty=999 → should be excluded
    })

    result = transform(data)

    # Customer 1: order 101 (item qty=2 → 2*10=20; item qty=999 excluded),
    #             order 102 (item qty=1 → 1*20=20). Total = 40.
    customer1 = result[result["customer_id"] == 1].iloc[0]
    assert customer1["total_revenue"] == pytest.approx(40.0), (
        f"Expected total_revenue=40.0 (suspicious qty excluded), got {customer1['total_revenue']}"
    )

    # Both orders should still be counted (the order itself is not excluded, just the bad item)
    assert customer1["total_orders"] == 2


# ---------------------------------------------------------------------------
# Test 3: validate raises ValueError on null customer_id
# ---------------------------------------------------------------------------

def test_validate_catches_nulls():
    """validate() must raise ValueError when customer_id contains nulls."""
    bad_df = pd.DataFrame({
        "customer_id": [1, None],       # null customer_id
        "customer_name": ["Alice", "Bob"],
        "city": ["Amman", "Irbid"],
        "total_orders": [3, 2],
        "total_revenue": [150.0, 80.0],
        "avg_order_value": [50.0, 40.0],
        "top_category": ["Electronics", "Books"],
    })

    with pytest.raises(ValueError):
        validate(bad_df)
