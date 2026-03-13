from pyspark.sql import SparkSession

def get_spark_config(key, default_value):
    """Safely retrieve Spark configuration with fallback to default."""
    try:
        # In DLT, 'spark' is a global variable provided by the environment.
        # We use globals() to safely access it if it exists.
        active_spark = globals().get('spark') or SparkSession.builder.getOrCreate()
        return active_spark.conf.get(key, default_value)
    except Exception:
        return default_value

class MavenConfig:
    # ========== DYNAMIC RETRIEVAL FROM DAB VARIABLES ==========
    # These keys match the 'bundle.xxxx' prefix in your pipeline.yml configuration block.
    STORAGE_ACCOUNT = get_spark_config("bundle.storage_account", "sgkgrp4dbxtraining1")
    CONTAINER       = get_spark_config("bundle.container", "mevan-market")
    CATALOG         = get_spark_config("bundle.catalog_name", "maven_market_uc")

    # ========== SCHEMA PATHS ==========
    BRONZE_SCHEMA = "maven_bronze"
    SILVER_SCHEMA = "maven_silver"
    GOLD_SCHEMA = "maven_gold"

    # ========== STORAGE PATHS ==========
    BASE_PATH = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/"

    # ========== DIRECTORY PATHS (Managed Locations) ==========
    RAW_PATH       = f"{BASE_PATH}raw"
    MEDALLION_PATH = f"{BASE_PATH}maven_/medallion/"

    # ========== RAW INGESTION PATHS (Landing Zone) ==========
    TRANSACTIONS_PATH = f"{RAW_PATH}/transactions"
    REFERENCE_PATH    = f"{RAW_PATH}/reference"
    
    # Specific Reference folders
    CALENDAR_PATH = f"{REFERENCE_PATH}/calendar"
    STORES_PATH   = f"{REFERENCE_PATH}/stores"
    REGIONS_PATH  = f"{REFERENCE_PATH}/regions"
    RETURNS_PATH  = f"{REFERENCE_PATH}/returns"

    # ========== STORAGE & UC CREDENTIALS ==========
    # These could also be parameterized if you add them to databricks.yml
    STORAGE_CREDENTIAL     = "my_azure_credential"
    EXTERNAL_LOCATION_NAME = "maven_market_root_loc"