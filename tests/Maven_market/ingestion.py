from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, TimestampType
from pyspark.sql.functions import from_json, col

# ==========================================
# KAFKA SCHEMAS (Data Contracts)
# ==========================================
order_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("order_timestamp", TimestampType(), True)
])

inventory_schema = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("stock_level", IntegerType(), True),
    StructField("last_updated", TimestampType(), True)
])

# ==========================================
# KAFKA LOGIC
# ==========================================
def get_kafka_options(topic: str, bootstrap_servers: str, api_key: str, api_secret: str) -> dict:
    """Generates the options dictionary for Spark Kafka reader."""
    if not topic or not bootstrap_servers:
        raise ValueError("Kafka topic and bootstrap_servers must be provided.")
        
    if not api_key or not api_secret:
        raise ValueError("Kafka credentials (api_key, api_secret) cannot be empty.")
        
    return {
        "kafka.bootstrap.servers": bootstrap_servers,
        "subscribe": topic,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": (
            f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="{api_key}" password="{api_secret}";'
        ),
        "startingOffsets": "latest",
        "failOnDataLoss": "false"
    }

def parse_kafka_payload(df: DataFrame, schema: StructType) -> DataFrame:
    """Unpacks the raw Kafka JSON payload and flattens the schema."""
    return (
        df.select(
            from_json(col("value").cast("string"), schema).alias("parsed_data"),
            col("timestamp").alias("kafka_ingestion_timestamp"),
            "topic", "partition", "offset"
        )
        .select("parsed_data.*", "kafka_ingestion_timestamp", "topic", "partition", "offset")
    )