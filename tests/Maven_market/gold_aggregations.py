from pyspark.sql import DataFrame
from pyspark.sql.functions import col

# ==========================================
# DIMENSIONS
# ==========================================
def build_dim_customers(df: DataFrame) -> DataFrame:
    """Selects specific customer fields and aliases SCD Type 2 timestamps."""
    return df.select(
        col("customer_id"), col("first_name"), col("last_name"),
        col("birthdate"), col("marital_status"), col("yearly_income"),
        col("acct_open_date"),
        col("__START_AT").alias("effective_from"),
        col("__END_AT").alias("effective_to")
    )

def build_dim_products(df: DataFrame) -> DataFrame:
    """Selects specific product fields."""
    return df.select(
        col("product_id"), col("product_name"), col("product_brand"),
        col("retail_price"), col("product_cost"), col("is_low_fat")
    )

def build_dim_stores(df: DataFrame) -> DataFrame:
    """Selects specific store fields and regional attributes."""
    return df.select(
        col("store_id"), col("store_name"), col("store_city"),
        col("sales_district"), col("sales_region")
    )

def build_dim_date(df: DataFrame) -> DataFrame:
    """Generates a unique date dimension by dropping duplicates."""
    return (
        df.select(
            col("calendar_date").alias("date"),
            col("calendar_year"), col("calendar_month"),
            col("calendar_quarter"), col("day_of_week")
        )
        .dropDuplicates(["date"])
    )

# ==========================================
# FACTS
# ==========================================
def build_fact_sales(sales_df: DataFrame, products_df: DataFrame) -> DataFrame:
    """Joins sales with products to calculate revenue and cost metrics."""
    return (
        sales_df.alias("s")
        .join(products_df.alias("p"), "product_id", "left")
        .select(
            col("s.customer_id"), col("s.product_id"), col("s.store_id"),
            col("s.transaction_timestamp").alias("date"), col("s.quantity"),
            (col("s.quantity") * col("p.retail_price")).alias("sales_amount"),
            (col("s.quantity") * col("p.product_cost")).alias("cost_amount")
        )
    )

def build_fact_returns(df: DataFrame) -> DataFrame:
    """Selects specific return metrics and aliases the date."""
    return df.select(
        col("product_id"), col("store_id"),
        col("calendar_date").alias("date")
    )

def build_fact_inventory_snapshot(df: DataFrame) -> DataFrame:
    """Selects specific inventory snapshot metrics and aliases the date."""
    return df.select(
        col("product_id"), col("store_id"),
        col("last_updated_timestamp").alias("date"), col("stock_level")
    )