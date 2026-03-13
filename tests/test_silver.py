import pytest
import datetime
from tests.Maven_market.silver_transform import (
    clean_customers_staging, clean_products_staging, 
    transform_kafka_sales, transform_adls_sales, 
    enrich_stores_with_regions, enrich_returns_with_dates,
    clean_inventory_staging
)

def test_clean_customers_staging(spark):
    """Verifies string trimming and deleted record filtering."""
    cols = ["customer_id", "first_name", "last_name", "birthdate", "marital_status", "yearly_income", "acct_open_date", "_fivetran_deleted", "_fivetran_synced"]
    data = [
        (1, "  John  ", "Doe", "1990-01-01", "S", "50K", "2020-01-01", False, "2024-01-01"),
        (2, "Jane", "Doe", "1990-01-01", "S", "50K", "2020-01-01", True, "2024-01-01") # Deleted
    ]
    df = spark.createDataFrame(data, cols)
    
    result = clean_customers_staging(df).collect()
    
    assert len(result) == 1 # Jane should be dropped
    assert result[0]["first_name"] == "John" # Trimming verified
    assert "operation_timestamp" in result[0]

def test_clean_products_staging(spark):
    """Verifies strict type casting for financial and boolean columns."""
    cols = ["product_id", "product_name", "product_brand", "product_retail_price", "product_cost", "low_fat", "_fivetran_synced"]
    data = [("1", "Widget", "BrandX", "19.99", "5.00", "true", "2024-01-01")]
    df = spark.createDataFrame(data, cols)
    
    result = clean_products_staging(df).first()
    
    assert result["product_id"] == 1
    assert result["retail_price"] == 19.99
    assert result["is_low_fat"] is True

def test_transform_adls_sales(spark):
    """Verifies string-to-timestamp parsing and hardcoded tagging."""
    cols = ["customer_id", "product_id", "store_id", "quantity", "transaction_date"]
    data = [("1", "100", "5", "2", "1/15/2024")]
    df = spark.createDataFrame(data, cols)
    
    result = transform_adls_sales(df).first()
    
    assert result["source"] == "ADLS"
    assert result["transaction_timestamp"] == datetime.datetime(2024, 1, 15, 0, 0)

def test_enrich_stores_with_regions(spark):
    """Verifies left join handles orphan stores correctly."""
    stores_df = spark.createDataFrame([(1, 10), (2, 99)], ["store_id", "region_id"]) # Region 99 doesn't exist
    regions_df = spark.createDataFrame([(10, "West", "District 1")], ["region_id", "sales_region", "sales_district"])
    
    result_df = enrich_stores_with_regions(stores_df, regions_df)
    results = result_df.orderBy("store_id").collect()
    
    assert results[0]["sales_region"] == "West" # Matched
    assert results[1]["sales_region"] is None   # Orphan (Left join keeps the store)

def test_enrich_returns_with_dates(spark):
    """Verifies date math via join."""
    ret_df = spark.createDataFrame([(1, datetime.datetime(2024, 8, 15, 12, 0))], ["return_id", "ingestion_timestamp"])
    cal_df = spark.createDataFrame([(datetime.date(2024, 8, 15),)], ["date"])
    
    result = enrich_returns_with_dates(ret_df, cal_df).first()
    
    assert result["calendar_year"] == 2024
    assert result["calendar_month"] == 8
    assert result["calendar_quarter"] == 3

def test_clean_inventory_staging(spark):
    """Verifies inventory casting and alias."""
    df = spark.createDataFrame([("1", "2", "50", "2024-01-01")], ["product_id", "store_id", "stock_level", "last_updated"])
    result = clean_inventory_staging(df).first()
    
    assert result["stock_level"] == 50
    assert "last_updated_timestamp" in result

def test_transform_kafka_sales(spark):
    """Verifies casting and hardcoded tagging for Kafka sales streams."""
    cols = ["customer_id", "product_id", "store_id", "quantity", "order_timestamp"]
    # Provide string values to prove they get cast to integers properly
    data = [("1", "100", "5", "2", datetime.datetime(2024, 1, 15, 12, 0))]
    df = spark.createDataFrame(data, cols)
    
    result = transform_kafka_sales(df).first()
    
    # Verify the source is tagged correctly
    assert result["source"] == "KAFKA"
    # Verify the timestamp alias worked
    assert "transaction_timestamp" in result
    # Verify the strings were successfully cast to Python integers
    assert isinstance(result["quantity"], int)