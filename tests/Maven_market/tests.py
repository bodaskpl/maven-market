# Databricks notebook source
# MAGIC %pip install pytest

# COMMAND ----------

# DBTITLE 1,Cell 2
import pytest
import sys
import os

# 1. Use the current working directory provided by the Bundle deployment
current_dir = os.getcwd()
project_root = os.path.abspath(os.path.join(current_dir, "..", ".."))

# 2. Setup Pathing
if project_root not in sys.path:
    sys.path.insert(0, project_root)
sys.dont_write_bytecode = True

# 3. Path to tests folder (should point to 'tests' subdirectory, not project root)
test_directory = os.path.join(project_root, "tests")

# 4. Verify test directory exists
if not os.path.exists(test_directory):
    raise Exception(f"Test directory not found: {test_directory}")

# 5. Run Pytest with proper flags for Databricks
print(f"Environment: TEST")
print(f"Launching Pytest against: {test_directory}\n")

# Use -p no:cacheprovider to avoid cache issues in Databricks
exit_code = pytest.main([test_directory, "-v", "-p", "no:cacheprovider"])

# 6. Handle Failure for the Job
if exit_code != 0:
    raise Exception(f"Pytest failed with exit code {exit_code}")

print("\n✅ ALL TESTS PASSED!")
