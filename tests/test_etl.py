"""Tests for the ETL pipeline.

Write at least 3 tests:
1. test_transform_filters_cancelled — cancelled orders excluded after transform
2. test_transform_filters_suspicious_quantity — quantities > 100 excluded
3. test_validate_catches_nulls — validate() raises ValueError on null customer_id
"""
import pandas as pd
import pytest
from etl_pipeline import transform,validate 

def test_transform_filters_cancelled():

    df_orders = pd.DataFrame({
        "order_id": [1, 2],
        "status": ["completed", "cancelled"],
        "customer_id": [1, 2]
    })
    df_customers = pd.DataFrame({
        "customer_id": [1, 2],
        "customer_name": ["Ahmad", "Fatima"],
        "city": ["Amman", "Irbid"]
    })
    df_products = pd.DataFrame({
        "product_id": [1, 2],
        "category": ["cat1", "cat2"],
        "unit_price": [10, 20]
    })
    df_order_items = pd.DataFrame({
        "order_item_id": [1, 2],
        "order_id": [1, 2],
        "product_id": [1, 2],
        "quantity": [5, 3]
    })

    data_dict = {
        "orders": df_orders,
        "customers": df_customers,
        "products": df_products,
        "order_items": df_order_items
    }

    result = transform(data_dict)
    assert 2 not in result["customer_id"].values


def test_transform_filters_suspicious_quantity():


    df_orders = pd.DataFrame({
        "order_id": [1, 2],
        "status": ["completed", "completed"],
        "customer_id": [1, 2]
    })
    df_customers = pd.DataFrame({
        "customer_id": [1, 2],
        "customer_name": ["Ahmad", "Fatima"],
        "city": ["Amman", "Irbid"]
    })
    df_products = pd.DataFrame({
        "product_id": [1, 2],
        "category": ["cat1", "cat2"],
        "unit_price": [10, 20]
    })
    df_order_items = pd.DataFrame({
        "order_item_id": [1, 2],
        "order_id": [1, 2],
        "product_id": [1, 2],
        "quantity": [50, 150]  # 150 يجب استبعاده
    })

    data_dict = {
        "orders": df_orders,
        "customers": df_customers,
        "products": df_products,
        "order_items": df_order_items
    }

    result = transform(data_dict)

    assert 2 not in result["customer_id"].values


def test_validate_catches_nulls():
        df = pd.DataFrame({
        "customer_id": [1, None],
        "customer_name": ["Ahmad", "Fatima"],
        "total_orders": [1, 2],
        "total_revenue": [100, 200],
        "avg_order_value": [100, 100],
        "top_category": ["cat1", "cat2"],
        "city": ["Amman", "Irbid"]
    })

        with pytest.raises(ValueError):
            validate(df)