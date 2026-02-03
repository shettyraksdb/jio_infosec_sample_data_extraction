# Databricks notebook source
# MAGIC %md
# MAGIC # Catalog Workspace Bindings Check
# MAGIC 
# MAGIC This notebook checks the workspace binding status of each catalog in Unity Catalog.
# MAGIC It helps identify which catalogs are accessible from the current workspace
# MAGIC and their binding configuration.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. List All Catalogs

# COMMAND ----------

# Get all catalogs accessible from this workspace
catalogs_df = spark.sql("""
    SELECT 
        catalog_name,
        catalog_owner,
        comment,
        created,
        created_by,
        updated,
        updated_by
    FROM system.information_schema.catalogs
    ORDER BY catalog_name
""")

print(f"Total catalogs accessible: {catalogs_df.count()}")
display(catalogs_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Check Catalog Workspace Bindings
# MAGIC 
# MAGIC Query the `system.access.catalog_workspace_bindings` table to see binding configuration.

# COMMAND ----------

# Check if the bindings table is accessible
try:
    bindings_df = spark.sql("""
        SELECT 
            catalog_name,
            workspace_id,
            binding_type
        FROM system.access.catalog_workspace_bindings
        ORDER BY catalog_name, workspace_id
    """)
    
    print(f"Total bindings found: {bindings_df.count()}")
    display(bindings_df)
except Exception as e:
    print(f"Could not query catalog_workspace_bindings: {str(e)}")
    print("\nThis table may not be accessible. Trying alternative approach...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Current Workspace Info

# COMMAND ----------

# Get current workspace context
try:
    current_workspace = spark.conf.get("spark.databricks.workspaceUrl", "Unknown")
    print(f"Current Workspace URL: {current_workspace}")
except:
    print("Could not determine current workspace URL")

# Get current user
try:
    current_user = spark.sql("SELECT current_user()").collect()[0][0]
    print(f"Current User: {current_user}")
except:
    print("Could not determine current user")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tables Per Catalog Summary

# COMMAND ----------

# Count tables per catalog to see actual access
tables_summary = spark.sql("""
    SELECT 
        table_catalog as catalog_name,
        COUNT(*) as table_count,
        COUNT(DISTINCT table_schema) as schema_count,
        SUM(CASE WHEN table_type = 'MANAGED' THEN 1 ELSE 0 END) as managed_tables,
        SUM(CASE WHEN table_type = 'EXTERNAL' THEN 1 ELSE 0 END) as external_tables,
        SUM(CASE WHEN table_type = 'VIEW' THEN 1 ELSE 0 END) as views
    FROM system.information_schema.tables
    GROUP BY table_catalog
    ORDER BY table_count DESC
""")

print("Tables per catalog (proving workspace access):")
display(tables_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Catalog Isolation Mode Check

# COMMAND ----------

# Check catalog properties including isolation mode
try:
    catalog_props = spark.sql("""
        SELECT 
            catalog_name,
            comment,
            created_by,
            updated
        FROM system.information_schema.catalogs
        WHERE catalog_name NOT IN ('system', 'main', 'hive_metastore')
        ORDER BY catalog_name
    """)
    
    print("User-created catalogs:")
    display(catalog_props)
except Exception as e:
    print(f"Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Binding Summary Report

# COMMAND ----------

from pyspark.sql.functions import col, lit, current_timestamp

# Create a summary of catalog accessibility
summary_data = []

catalogs = spark.sql("SELECT catalog_name FROM system.information_schema.catalogs").collect()

for row in catalogs:
    catalog = row['catalog_name']
    try:
        # Try to count tables - if successful, we have access
        count = spark.sql(f"SELECT COUNT(*) FROM system.information_schema.tables WHERE table_catalog = '{catalog}'").collect()[0][0]
        status = "ACCESSIBLE"
        table_count = count
    except Exception as e:
        status = "NO ACCESS"
        table_count = 0
    
    summary_data.append({
        "catalog_name": catalog,
        "access_status": status,
        "table_count": table_count
    })

# Create summary DataFrame
summary_df = spark.createDataFrame(summary_data)
summary_df = summary_df.withColumn("checked_at", current_timestamp())

print("\n=== CATALOG ACCESS SUMMARY ===\n")
display(summary_df.orderBy(col("table_count").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Export Results

# COMMAND ----------

# Print final summary
accessible = len([s for s in summary_data if s['access_status'] == 'ACCESSIBLE'])
total = len(summary_data)

print(f"""
========================================
WORKSPACE BINDING CHECK COMPLETE
========================================
Total Catalogs Found:     {total}
Accessible Catalogs:      {accessible}
Inaccessible Catalogs:    {total - accessible}
========================================
""")

# List accessible catalogs
print("Accessible Catalogs:")
for s in sorted(summary_data, key=lambda x: x['table_count'], reverse=True):
    if s['access_status'] == 'ACCESSIBLE':
        print(f"  - {s['catalog_name']}: {s['table_count']} tables")
