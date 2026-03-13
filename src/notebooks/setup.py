# Databricks notebook source
from config import MavenConfig

print(f"Initializing infrastructure for {MavenConfig.CATALOG}")

# 1. Create the Catalog if it doesn't exist
spark.sql(f"CREATE CATALOG IF NOT EXISTS {MavenConfig.CATALOG} MANAGED LOCATION '{MavenConfig.BASE_PATH}'")

# 2. Create the Schema (Database) within the Catalog
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MavenConfig.CATALOG}.{MavenConfig.BRONZE_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MavenConfig.CATALOG}.{MavenConfig.SILVER_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MavenConfig.CATALOG}.{MavenConfig.GOLD_SCHEMA}")

print("Infrastructure setup complete.")
