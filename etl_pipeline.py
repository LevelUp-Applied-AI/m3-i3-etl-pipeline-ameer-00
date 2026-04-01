"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""
from sqlalchemy import create_engine
import pandas as pd
import os


def extract(engine):
    """Extract all source tables from PostgreSQL into DataFrames.

    Args:
        engine: SQLAlchemy engine connected to the amman_market database

    Returns:
        dict: {"customers": df, "products": df, "orders": df, "order_items": df} 
                        (data frame )
    """
    customers = pd.read_sql("SELECT * FROM customers",engine)
    products = pd.read_sql("SELECT * FROM products",engine)
    orders = pd.read_sql("SELECT * FROM orders",engine)
    orders_items = pd.read_sql("SELECT * FROM order_items",engine)


    return{
            "customers":customers,
            "products":products,
            "orders":orders,
            "order_items":orders_items
        }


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

    # join orders + order_items
    df = orders.merge(order_items, on='order_id')
    # join with products
    df = df.merge(products, on='product_id')
    # join with customers
    df = df.merge(customers, on='customer_id')
    # filter cancelled orders
    df = df[df['status'] != 'cancelled']
    # filter suspicious quantities
    df = df[df["quantity"] <= 100]
    # compute line_total
    df["line_total"] = df['quantity'] * df["unit_price"]

    # aggregate metrics per customer
    total_orders = df.groupby('customer_id')['order_id'].nunique().rename("total_orders")
    total_revenue = df.groupby('customer_id')['line_total'].sum().rename("total_revenue")

    # top category per customer
    category_rev = df.groupby(["customer_id", "category"])["line_total"].sum().reset_index()
    top_category = (
        category_rev.sort_values(["customer_id", "line_total"], ascending=[True, False])
        .drop_duplicates("customer_id")
        .set_index("customer_id")["category"]
        .rename("top_category")
    )

    # combine all into summary
    summary = customers[["customer_id", "customer_name", "city"]].copy()
    summary = summary.merge(total_orders, on="customer_id")
    summary = summary.merge(total_revenue, on="customer_id")
    summary = summary.merge(top_category, on="customer_id")

    # compute average order value
    summary["avg_order_value"] = summary["total_revenue"] / summary["total_orders"]

    return summary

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
    
    checks = {}

    checks["no_null_ids"] = df["customer_id"].notnull().all()
    checks["no_null_names"] = df["customer_name"].notnull().all()
    checks["revenue_positive"] = (df["total_revenue"] > 0).all()
    checks["no_duplicates"] = not df["customer_id"].duplicated().any()
    checks["orders_positive"] = (df["total_orders"] > 0).all()

    for k, v in checks.items():
        print(f"{k}: {'PASS' if v else 'FAIL'}")

    if not all(checks.values()):
        raise ValueError("Validation failed!")

    return checks


def load(df, engine, csv_path):
    """Load customer summary to PostgreSQL table and CSV file.

    Args:
        df: validated customer summary DataFrame
        engine: SQLAlchemy engine
        csv_path: path for CSV output
    """
    df.to_sql("customer_analytics", engine, if_exists="replace", index=False)

    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    df.to_csv(csv_path, index=False)

    print(f"Loaded {len(df)} rows")


def main():
    """Orchestrate the ETL pipeline: extract -> transform -> validate -> load."""
    DATABASE_URL = os.getenv(
        "DATABASE_URL",
        "postgresql+psycopg://postgres:postgres@localhost:5432/amman_market"
    )

    engine = create_engine(DATABASE_URL)

    print("Extracting...")
    data = extract(engine)
    print("Extract done")

    print("Transforming...")
    df = transform(data)
    print(f"Transform done: {len(df)} rows")

    print("Validating...")
    validate(df)

    print("Loading...")
    load(df, engine, "output/customer_analytics.csv")

    print("ETL completed successfully ..............")


if __name__ == "__main__":
    main()
