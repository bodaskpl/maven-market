import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    """Grabs the active Databricks Spark session for testing."""
    return SparkSession.builder.getOrCreate()