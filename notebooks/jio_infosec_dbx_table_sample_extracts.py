# Databricks notebook source
# MAGIC %md
# MAGIC # Table Sample Data Extraction
# MAGIC 
# MAGIC Extracts N sample records from all accessible tables across Unity Catalogs
# MAGIC and consolidates into a single target table with JSON-formatted sample data.
# MAGIC 
# MAGIC **Note:** Core logic is in the jio_infosec_lib package.

# COMMAND ----------

# Parameters
dbutils.widgets.text("sample_count", "10", "Number of sample records per table")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")
dbutils.widgets.text("workspace_name", "workspace", "Workspace identifier")
dbutils.widgets.text("config_table", "", "Config Table for incremental processing (empty = full load)")
dbutils.widgets.text("max_workers", "10", "Maximum parallel workers for extraction")
dbutils.widgets.text("batch_size", "1000", "Number of tables to process before writing")
dbutils.widgets.text("retention_days", "90", "Days to retain data (older data will be deleted)")

# COMMAND ----------

import json
from pyspark.sql.functions import col

# Import from protected library
from jio_infosec_lib import run_table_extraction

# COMMAND ----------

# Get parameters
params = {
    "target_table": dbutils.widgets.get("target_table").strip(),
    "workspace_name": dbutils.widgets.get("workspace_name").strip(),
    "config_table": dbutils.widgets.get("config_table").strip(),
    "sample_count": int(dbutils.widgets.get("sample_count").strip()),
    "max_workers": int(dbutils.widgets.get("max_workers").strip()),
    "batch_size": int(dbutils.widgets.get("batch_size").strip()),
    "retention_days": int(dbutils.widgets.get("retention_days").strip()),
}

print("Parameters:")
for k, v in params.items():
    print(f"  {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Extraction

# COMMAND ----------

# Execute extraction (all logic in protected package)
result = run_table_extraction(
    spark=spark,
    dbutils=dbutils,
    **params
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results

# COMMAND ----------

# Display result
print(json.dumps(result, indent=2))

# COMMAND ----------

# Show data preview if successful
if result.get("status") == "SUCCESS":
    target = params["target_table"]
    workspace = params["workspace_name"]
    
    display(
        spark.table(target)
        .filter(col("workspace_name") == workspace)
        .select("workspace_name", "catalog_name", "schema_name", "table_name", "error_msg", "_load_timestamp")
        .orderBy(col("_load_timestamp").desc())
        .limit(20)
    )

# COMMAND ----------

# Exit with result
dbutils.notebook.exit(json.dumps(result))
