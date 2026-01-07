# Databricks notebook source
# MAGIC %md
# MAGIC # Step 1: Validate Source Tables
# MAGIC 
# MAGIC Validates that source tables exist in Unity Catalog using `system.information_schema.tables`.
# MAGIC 
# MAGIC **Input Format:** 3-level namespace → `catalog.schema.table`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Input Widgets (3-Level Namespace)

# COMMAND ----------

# Create widgets for 3-level namespace input
dbutils.widgets.text("source_table_1", "catalog.schema.table", "Source Table 1 (catalog.schema.table)")
dbutils.widgets.text("source_table_2", "catalog.schema.table", "Source Table 2 (catalog.schema.table)")
dbutils.widgets.text("target_table", "catalog.schema.table", "Target Table (catalog.schema.table)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔧 Parse 3-Level Namespace Function

# COMMAND ----------

def parse_3_level_namespace(full_table_name: str) -> dict:
    """
    Parse 3-level namespace: catalog.schema.table
    
    Args:
        full_table_name: 'catalog.schema.table' format
    
    Returns:
        dict with catalog, schema, table keys
    """
    parts = full_table_name.strip().split(".")
    
    if len(parts) != 3:
        raise ValueError(
            f"❌ Invalid format: '{full_table_name}'\n"
            f"   Expected: catalog.schema.table (3-level namespace)"
        )
    
    return {
        "catalog": parts[0].strip(),
        "schema": parts[1].strip(),
        "table": parts[2].strip(),
        "full_name": full_table_name.strip()
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📥 Get Widget Values and Parse

# COMMAND ----------

# Get raw widget values
source_1_raw = dbutils.widgets.get("source_table_1")
source_2_raw = dbutils.widgets.get("source_table_2")
target_raw = dbutils.widgets.get("target_table")

# Parse into 3-level namespace components
source_table_1 = parse_3_level_namespace(source_1_raw)
source_table_2 = parse_3_level_namespace(source_2_raw)
target_table = parse_3_level_namespace(target_raw)

# Display configuration
print("=" * 70)
print("  TABLE CONFIGURATION (3-Level Namespace)")
print("=" * 70)

for label, tbl in [("Source Table 1", source_table_1), 
                   ("Source Table 2", source_table_2), 
                   ("Target Table", target_table)]:
    print(f"\n📌 {label}:")
    print(f"   Full Name : {tbl['full_name']}")
    print(f"   Catalog   : {tbl['catalog']}")
    print(f"   Schema    : {tbl['schema']}")
    print(f"   Table     : {tbl['table']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Check Tables using system.information_schema.tables

# COMMAND ----------

def check_table_in_system_tables(catalog: str, schema: str, table: str) -> dict:
    """
    Query system.information_schema.tables to check if table exists
    """
    query = f"""
        SELECT 
            table_catalog,
            table_schema,
            table_name,
            table_type,
            created,
            last_altered
        FROM system.information_schema.tables
        WHERE LOWER(table_catalog) = LOWER('{catalog}')
          AND LOWER(table_schema) = LOWER('{schema}')
          AND LOWER(table_name) = LOWER('{table}')
    """
    
    df = spark.sql(query)
    exists = df.count() > 0
    
    return {
        "exists": exists,
        "dataframe": df if exists else None
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Source Table 1

# COMMAND ----------

print(f"🔎 Checking: {source_table_1['full_name']}")
result_1 = check_table_in_system_tables(
    source_table_1["catalog"],
    source_table_1["schema"],
    source_table_1["table"]
)

if result_1["exists"]:
    print("✅ FOUND in system.information_schema.tables")
    display(result_1["dataframe"])
else:
    print("❌ NOT FOUND in system.information_schema.tables")

table1_exists = result_1["exists"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Source Table 2

# COMMAND ----------

print(f"🔎 Checking: {source_table_2['full_name']}")
result_2 = check_table_in_system_tables(
    source_table_2["catalog"],
    source_table_2["schema"],
    source_table_2["table"]
)

if result_2["exists"]:
    print("✅ FOUND in system.information_schema.tables")
    display(result_2["dataframe"])
else:
    print("❌ NOT FOUND in system.information_schema.tables")

table2_exists = result_2["exists"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Target Location

# COMMAND ----------

# Check target catalog exists
catalog_query = f"""
    SELECT catalog_name 
    FROM system.information_schema.catalogs
    WHERE LOWER(catalog_name) = LOWER('{target_table["catalog"]}')
"""
target_catalog_exists = spark.sql(catalog_query).count() > 0

# Check target schema exists
schema_query = f"""
    SELECT schema_name 
    FROM system.information_schema.schemata
    WHERE LOWER(catalog_name) = LOWER('{target_table["catalog"]}')
      AND LOWER(schema_name) = LOWER('{target_table["schema"]}')
"""
target_schema_exists = spark.sql(schema_query).count() > 0

print(f"🎯 Target: {target_table['full_name']}")
print(f"   Catalog '{target_table['catalog']}': {'✅ EXISTS' if target_catalog_exists else '❌ NOT FOUND'}")
print(f"   Schema '{target_table['schema']}': {'✅ EXISTS' if target_schema_exists else '❌ NOT FOUND'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Validation Summary

# COMMAND ----------

print("=" * 70)
print("  VALIDATION SUMMARY (system.information_schema.tables)")
print("=" * 70)

results = [
    ("Source Table 1", source_table_1['full_name'], table1_exists),
    ("Source Table 2", source_table_2['full_name'], table2_exists),
    ("Target Catalog", target_table['catalog'], target_catalog_exists),
    ("Target Schema", f"{target_table['catalog']}.{target_table['schema']}", target_schema_exists)
]

for label, name, status in results:
    icon = "✅" if status else "❌"
    print(f"   {icon} {label}: {name}")

all_valid = table1_exists and table2_exists and target_catalog_exists and target_schema_exists

print("=" * 70)
if all_valid:
    print("   ✅ ALL VALIDATIONS PASSED - Ready for Step 2")
    dbutils.notebook.exit("SUCCESS")
else:
    print("   ❌ VALIDATION FAILED - Fix issues above")
    raise Exception("Validation failed: One or more tables not found in system.information_schema.tables")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔎 Helper: Discover Tables
# MAGIC 
# MAGIC Run the SQL below to find available tables in your catalog.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Uncomment and modify to discover tables:
# MAGIC -- SELECT table_catalog, table_schema, table_name, table_type
# MAGIC -- FROM system.information_schema.tables
# MAGIC -- WHERE table_catalog = 'your_catalog_name'
# MAGIC -- ORDER BY table_schema, table_name
