# (Keep your existing test_get_kafka_options_happy_path and edge case tests here...)

from tests.Maven_market.ingestion import order_schema, inventory_schema, parse_kafka_payload

# ==========================================
# 3. SCHEMA & PARSING TESTS
# ==========================================
def test_kafka_schemas_strict_boundaries():
    """Verifies the Kafka streaming schemas remain locked to exact column counts and types."""
    # Check Orders Schema
    assert len(order_schema.fields) == 7
    assert order_schema["price"].dataType.typeName() == "double"
    assert order_schema["order_timestamp"].dataType.typeName() == "timestamp"
    
    # Check Inventory Schema
    assert len(inventory_schema.fields) == 4
    assert inventory_schema["stock_level"].dataType.typeName() == "integer"

def test_parse_kafka_payload(spark):
    """Verifies that raw Kafka JSON is correctly parsed and flattened."""
    # 1. Arrange: Create a mock raw Kafka DataFrame
    raw_json = '{"order_id": 1, "customer_id": 100, "price": 19.99}'
    mock_data = [(raw_json, "2024-01-01 12:00:00", "orders", 0, 100)]
    mock_cols = ["value", "timestamp", "topic", "partition", "offset"]
    raw_df = spark.createDataFrame(mock_data, mock_cols)
    
    # 2. Act: Parse it using the order schema
    parsed_df = parse_kafka_payload(raw_df, order_schema)
    result = parsed_df.first()
    
    # 3. Assert: Verify the JSON was flattened into standard columns
    assert "order_id" in parsed_df.columns
    assert "kafka_ingestion_timestamp" in parsed_df.columns
    assert result["price"] == 19.99
    assert result["topic"] == "orders"