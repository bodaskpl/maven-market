# Databricks notebook source
import datetime
from pyspark.sql.functions import col, lit

# 1. THE SOURCE LOGIC (What would normally be in silver_transform.py)
def transform_kafka_sales(df):
    return df.select(
        col("customer_id").cast("int"),
        col("product_id").cast("int"),
        col("store_id").cast("int"),
        col("quantity").cast("int"),
        col("order_timestamp").alias("transaction_timestamp"),
        lit("KAFKA").alias("source")
    )

# 2. THE TEST LOGIC
print("🚀 Running Native Serverless Test...")
cols = ["customer_id", "product_id", "store_id", "quantity", "order_timestamp"]
data = [("1", "100", "5", "2", datetime.datetime(2024, 1, 15, 12, 0))]

# Create the mock dataframe
df = spark.createDataFrame(data, cols)

# Run the function
result = transform_kafka_sales(df).first()

# Assertions
assert result["source"] == "KAFKA"
assert "transaction_timestamp" in result
assert isinstance(result["quantity"], int)

print("✅ TEST PASSED! The logic works perfectly on Serverless.")
