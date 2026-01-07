# jio_infosec_dbx_pii_config_table_extracts - DAB Deployment Guide

This guide provides step-by-step instructions to deploy the PII Config Table Extracts solution using Databricks Asset Bundles (DAB).

---

## Prerequisites

### 1. Install Databricks CLI (v0.200+)

```bash
# macOS (using Homebrew)
brew tap databricks/tap
brew install databricks

# Linux / WSL
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# Verify installation
databricks --version
```

### 2. Configure Authentication

```bash
# Option A: Configure using OAuth (Recommended)
databricks configure

# Option B: Configure using Personal Access Token
databricks configure --token
```

When prompted:
- **Databricks Host**: Enter your workspace URL (e.g., `https://adb-xxxx.azuredatabricks.net`)
- **Token**: Enter your Personal Access Token (if using token auth)

### 3. Verify Connection

```bash
databricks auth login --host https://your-workspace-url
databricks workspace list /
```

---

## Required Parameters

### Environment Variable (Must be set before deployment)

| Variable | Description | Required | Example |
|----------|-------------|----------|---------|
| `DATABRICKS_HOST` | Databricks workspace URL | ✅ Yes | `https://adb-xxx.azuredatabricks.net` |

### DAB Variables (3-level namespace: `catalog.schema.table`)

| Parameter | Description | Required | Example |
|-----------|-------------|----------|---------|
| `source_table_1` | First source table | Optional* | `catalog1.schema1.table1` |
| `source_table_2` | Second source table | Optional* | `catalog2.schema2.table2` |
| `target_table` | Target table | Optional* | `target_cat.target_schema.consolidated` |
| `env` | Environment name | Optional | `dev` (default) |

*Has default values, but should be overridden with actual table names

---

## Deployment Steps

### Step 1: Navigate to Project Directory

```bash
cd "/Users/rakshith.shetty/Desktop/ril/PII extraction"
```

### Step 2: Set Databricks Host Environment Variable

```bash
# Set the Databricks workspace URL (REQUIRED)
export DATABRICKS_HOST=https://your-workspace.azuredatabricks.net
```

### Step 3: Validate the Bundle

```bash
# Validate with table parameters
databricks bundle validate -t dev \
  --var source_table_1=catalog1.schema1.table1 \
  --var source_table_2=catalog2.schema2.table2 \
  --var target_table=target_catalog.target_schema.consolidated_table
```

Expected output:
```
Name: jio_infosec_dbx_pii_config_table_extracts
Target: dev
Workspace:
  Host: https://your-workspace.azuredatabricks.net
  ...
Validation OK!
```

### Step 4: Deploy to Development

```bash
# Deploy with table parameters
databricks bundle deploy -t dev \
  --var source_table_1=catalog1.schema1.table1 \
  --var source_table_2=catalog2.schema2.table2 \
  --var target_table=target_catalog.target_schema.consolidated_table
```

This will:
- Upload notebooks to `/Workspace/jio_infosec_soc/jio_infosec_dbx_pii_config_table_extracts`
- Create/update the job definition
- Configure job clusters

### Step 5: Run the Job

```bash
# Run the job
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t dev \
  --var source_table_1=catalog1.schema1.table1 \
  --var source_table_2=catalog2.schema2.table2 \
  --var target_table=target_catalog.target_schema.consolidated_table
```

### Step 6: Monitor Execution

```bash
# Check job runs
databricks jobs list --output table

# View run details (replace with actual run ID)
databricks runs get --run-id <RUN_ID>
```

Or monitor in the Databricks UI:
1. Go to **Workflows** → **Jobs**
2. Find `jio_infosec_dbx_pii_config_table_extracts_dev`
3. Click to view run history and logs

---

## Using Environment Variables (Recommended)

Set all parameters as environment variables to avoid repeating them:

```bash
# Set environment variables (DATABRICKS_HOST is required)
export DATABRICKS_HOST="https://your-workspace.azuredatabricks.net"
export SOURCE_TABLE_1="table1"
export SOURCE_TABLE_2="table2"
export TARGET_TABLE="target_catalog.target_schema.consolidated_table"

# Validate
databricks bundle validate -t dev \
  --var source_table_1=$SOURCE_TABLE_1 \
  --var source_table_2=$SOURCE_TABLE_2 \
  --var target_table=$TARGET_TABLE

# Deploy
databricks bundle deploy -t dev \
  --var source_table_1=$SOURCE_TABLE_1 \
  --var source_table_2=$SOURCE_TABLE_2 \
  --var target_table=$TARGET_TABLE

# Run
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t dev \
  --var source_table_1=$SOURCE_TABLE_1 \
  --var source_table_2=$SOURCE_TABLE_2 \
  --var target_table=$TARGET_TABLE
```

---

## Deployment to Other Environments

> **Note:** Ensure `DATABRICKS_HOST` environment variable is set before deploying.

### Deploy to Staging

```bash
databricks bundle deploy -t staging \
  --var source_table_1=$SOURCE_TABLE_1 \
  --var source_table_2=$SOURCE_TABLE_2 \
  --var target_table=$TARGET_TABLE
```

### Deploy to Production

```bash
databricks bundle deploy -t prod \
  --var source_table_1=$SOURCE_TABLE_1 \
  --var source_table_2=$SOURCE_TABLE_2 \
  --var target_table=$TARGET_TABLE
```

---

## Quick Reference Commands

> **Note:** Set `export DATABRICKS_HOST=https://...` before running any command.

| Action | Command |
|--------|---------|
| Validate | `databricks bundle validate -t <target> --var source_table_1=... --var source_table_2=... --var target_table=...` |
| Deploy | `databricks bundle deploy -t <target> --var ...` |
| Run Job | `databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t <target> --var ...` |
| Destroy | `databricks bundle destroy -t <target>` |
| Sync | `databricks bundle sync -t <target>` |

---

## Troubleshooting

### Error: "DATABRICKS_HOST is not set"
```bash
# You must set the DATABRICKS_HOST environment variable
export DATABRICKS_HOST=https://your-workspace.azuredatabricks.net
```

### Error: "Cannot resolve host"
```bash
# Check your Databricks host configuration
databricks auth env
```

### Error: "Authentication failed"
```bash
# Re-authenticate
databricks auth login --host https://your-workspace-url
```

### Error: "Resource not found"
```bash
# Ensure Unity Catalog is enabled and you have access
# Run this in Databricks to check:
# SELECT * FROM system.information_schema.catalogs
```

### View Deployment Logs
```bash
# Enable verbose output
databricks bundle deploy -t dev --verbose
```

---

## Project Structure

```
PII extraction/
├── databricks.yml                                              # Main DAB configuration
├── README.md                                                   # This file
├── resources/
│   └── jio_infosec_dbx_pii_config_table_extracts_job.yml      # Job definition
├── notebooks/
│   └── jio_infosec_dbx_pii_config_table_extracts_validate.py  # Step 1: Validate tables
└── src/
    └── jio_infosec_dbx_pii_config_table_extracts.py           # Main notebook
```

### Deployed Workspace Structure

```
/Workspace/jio_infosec_soc/jio_infosec_dbx_pii_config_table_extracts/
├── notebooks/
│   └── jio_infosec_dbx_pii_config_table_extracts_validate
├── src/
│   └── jio_infosec_dbx_pii_config_table_extracts
└── resources/
    └── jio_infosec_dbx_pii_config_table_extracts_job
```

---

## Next Steps

After successful deployment of Step 1:
1. Run the job to validate source tables exist
2. Proceed to Step 2: Add consolidation logic
3. Create the `jio_infosec_dbx_pii_config_table_extracts_consolidate` notebook

---

## Support

For issues with:
- **DAB/CLI**: [Databricks CLI Documentation](https://docs.databricks.com/dev-tools/cli/index.html)
- **Unity Catalog**: [Unity Catalog Documentation](https://docs.databricks.com/data-governance/unity-catalog/index.html)
- **Asset Bundles**: [DAB Documentation](https://docs.databricks.com/dev-tools/bundles/index.html)
