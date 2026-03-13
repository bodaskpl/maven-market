import pytest
from tests.Maven_market.gold_aggregations import (
    build_dim_customers, build_dim_products, build_dim_stores, build_dim_date,
    build_fact_sales, build_fact_returns, build_fact_inventory_snapshot
)

# ==========================================
# 1. DIMENSIONS
# ==========================================
def test_build_dim_customers(spark):
    """Verifies SCD timestamp aliasing and strict column selection."""
    cols = ["customer_id", "first_name", "last_name", "birthdate", "marital_status", "yearly_income", "acct_open_date", "__START_AT", "__END_AT", "DROP_ME"]
    data = [(1, "John", "Doe", "1990", "S", "50K", "2020", "2023-01-01", "2024-01-01", "JUNK")]
    df = spark.createDataFrame(data, cols)
    
    result = build_dim_customers(df)
    assert "effective_from" in result.columns
    assert "DROP_ME" not in result.columns

def test_build_dim_products(spark):
    """Verifies strict selection for products."""
    cols = ["product_id", "product_name", "product_brand", "retail_price", "product_cost", "is_low_fat", "DROP_ME"]
    df = spark.createDataFrame([(1, "Widget", "Brand", 10.0, 5.0, True, "JUNK")], cols)
    
    result = build_dim_products(df)
    assert "DROP_ME" not in result.columns

def test_build_dim_stores(spark):
    """Verifies strict selection for stores."""
    cols = ["store_id", "store_name", "store_city", "sales_district", "sales_region", "DROP_ME"]
    df = spark.createDataFrame([(1, "Store", "City", "Dist", "Reg", "JUNK")], cols)
    
    result = build_dim_stores(df)
    assert "DROP_ME" not in result.columns

def test_build_dim_date_dedup(spark):
    """Verifies that duplicate calendar dates are successfully dropped."""
    cols = ["calendar_date", "calendar_year", "calendar_month", "calendar_quarter", "day_of_week"]
    data = [
        ("2024-01-01", 2024, 1, 1, 2), # Duplicate 1
        ("2024-01-01", 2024, 1, 1, 2), # Duplicate 2
        ("2024-01-02", 2024, 1, 1, 3)  # Unique
    ]
    df = spark.createDataFrame(data, cols)
    
    result = build_dim_date(df)
    assert result.count() == 2  # 3 rows should reduce to 2
    assert "date" in result.columns

# ==========================================
# 2. FACTS
# ==========================================
def test_build_fact_sales_math(spark):
    """Verifies join logic and revenue/cost calculations (including missing products)."""
    sales_cols = ["customer_id", "product_id", "store_id", "transaction_timestamp", "quantity"]
    sales_data = [
        (1, 100, 1, "2024-01-01", 3), # Happy Path
        (2, 999, 1, "2024-01-02", 2)  # Orphan product (missing price)
    ]
    
    prod_cols = ["product_id", "product_name", "product_brand", "retail_price", "product_cost", "is_low_fat"]
    prod_data = [(100, "Widget", "Brand", 10.0, 4.0, True)]
    
    sales_df = spark.createDataFrame(sales_data, sales_cols)
    prod_df = spark.createDataFrame(prod_data, prod_cols)
    
    result_df = build_fact_sales(sales_df, prod_df)
    results = result_df.orderBy("customer_id").collect()
    
    # Happy path checks
    assert results[0]["sales_amount"] == 30.0 # 3 items * 10.0
    assert results[0]["cost_amount"] == 12.0  # 3 items * 4.0
    
    # Edge case: Orphan product evaluates math to Null without crashing
    assert results[1]["sales_amount"] is None
    assert results[1]["cost_amount"] is None

def test_build_fact_returns(spark):
    """Verifies aliasing and strict selection."""
    df = spark.createDataFrame([(1, 1, "2024-01-01", "JUNK")], ["product_id", "store_id", "calendar_date", "DROP_ME"])
    result = build_fact_returns(df)
    
    assert "date" in result.columns
    assert "DROP_ME" not in result.columns

def test_build_fact_inventory_snapshot(spark):
    """Verifies aliasing and strict selection."""
    df = spark.createDataFrame([(1, 1, "2024-01-01", 50, "JUNK")], ["product_id", "store_id", "last_updated_timestamp", "stock_level", "DROP_ME"])
    result = build_fact_inventory_snapshot(df)
    
    assert "date" in result.columns
    assert "DROP_ME" not in result.columns