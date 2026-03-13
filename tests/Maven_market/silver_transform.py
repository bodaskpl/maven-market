from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, year, month, quarter, dayofweek, lit, to_timestamp

# --- 1. Customers ---
def clean_customers_staging(df: DataFrame) -> DataFrame:
    """Filters deleted Fivetran records, trims whitespace, and casts dates."""
    return (
        df.filter(col("_fivetran_deleted") == False)
        .select(
            col("customer_id"),
            trim(col("first_name")).alias("first_name"),
            trim(col("last_name")).alias("last_name"),
            col("birthdate").cast("date"),
            col("marital_status"),
            col("yearly_income"),
            col("acct_open_date").cast("date"),
            col("_fivetran_synced").alias("operation_timestamp")
        )
    )

# --- 2. Products ---
def clean_products_staging(df: DataFrame) -> DataFrame:
    """Casts product attributes to strict types for SCD Type 1."""
    return df.select(
        col("product_id").cast("int"),
        col("product_name"),
        col("product_brand"),
        col("product_retail_price").cast("double").alias("retail_price"),
        col("product_cost").cast("double").alias("product_cost"),
        col("low_fat").cast("boolean").alias("is_low_fat"),
        col("_fivetran_synced").alias("operation_timestamp")
    )

# --- 3. Sales (Kafka & ADLS) ---
def transform_kafka_sales(df: DataFrame) -> DataFrame:
    """Casts Kafka sales and tags the source."""
    return df.select(
        col("customer_id").cast("int"),
        col("product_id").cast("int"),
        col("store_id").cast("int"),
        col("quantity").cast("int"),
        col("order_timestamp").alias("transaction_timestamp"),
        lit("KAFKA").alias("source")
    )

def transform_adls_sales(df: DataFrame) -> DataFrame:
    """Parses ADLS sales dates and tags the source."""
    return df.select(
        col("customer_id").cast("int"),
        col("product_id").cast("int"),
        col("store_id").cast("int"),
        col("quantity").cast("int"),
        to_timestamp(col("transaction_date"), "M/d/yyyy").alias("transaction_timestamp"),
        lit("ADLS").alias("source")
    )

# --- 4. Enriched Stores ---
def enrich_stores_with_regions(stores_df: DataFrame, regions_df: DataFrame) -> DataFrame:
    """Performs a stream-to-batch left join to enrich stores with regions."""
    return (
        stores_df.alias("s")
        .join(
            regions_df.alias("r"),
            col("s.region_id") == col("r.region_id"),
            "left"
        )
        .select(
            col("s.*"),
            col("r.sales_district"),
            col("r.sales_region")
        )
    )

# --- 5. Enriched Returns ---
def enrich_returns_with_dates(returns_df: DataFrame, calendar_df: DataFrame) -> DataFrame:
    """Joins returns with calendar to extract year, month, and quarter."""
    return (
        returns_df.alias("r")
        .join(
            calendar_df.alias("c"),
            col("r.ingestion_timestamp").cast("date") == col("c.date"),
            "left"
        )
        .select(
            col("r.*"),
            col("c.date").alias("calendar_date"),
            year(col("c.date")).alias("calendar_year"),
            month(col("c.date")).alias("calendar_month"),
            quarter(col("c.date")).alias("calendar_quarter"),
            dayofweek(col("c.date")).alias("day_of_week")
        )
    )

# --- 6. Inventory ---
def clean_inventory_staging(df: DataFrame) -> DataFrame:
    """Casts inventory fields to strict integers and aliases the timestamp."""
    return df.select(
        col("product_id").cast("int"),
        col("store_id").cast("int"),
        col("stock_level").cast("int"),
        col("last_updated").alias("last_updated_timestamp")
    )