# JIO InfoSec Data Extraction

Automated extraction of PII configurations, table samples, and volume samples from Unity Catalog across multiple Databricks workspaces.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Data Flow](#data-flow)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage Examples](#usage-examples)
- [Job Details](#job-details)
- [Project Structure](#project-structure)
- [Troubleshooting](#troubleshooting)

---

## Overview

This solution provides a unified workflow with four sequential extraction tasks that run across multiple Databricks workspaces:

| Task | Purpose | Execution Order | Target Table |
|------|---------|-----------------|--------------|
| **Table Samples** | Extract sample records from tables | 1st | `infosec_dbx_table_sample_data` |
| **Volume Samples** | Extract sample data from files | 2nd (after table) | `infosec_dbx_volume_sample_data` |
| **PII Column Mapping** | Consolidate PII column tag mappings | 3rd (parallel with mask) | `infosec_dbx_pii_tag_column_mapping` |
| **PII Mask Mapping** | Consolidate PII masking configurations | 3rd (parallel with column) | `infosec_dbx_pii_tag_mask_mapping` |

**Workflow Schedule**: Single daily run (default: 3 AM IST) executes all tasks sequentially on a shared cluster.

### Key Features

- Multi-workspace deployment with single command
- Automatic deduplication (keeps latest successful entry per item)
- Configurable retention policies
- Parallel processing for performance
- Delta Lake MERGE for efficient updates
- Sequential task execution with dependency management

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           MULTI-WORKSPACE DEPLOYMENT                          │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐                     │
│   │  Workspace  │    │  Workspace  │    │  Workspace  │                     │
│   │    DEV      │    │   STAGING   │    │    PROD     │                     │
│   └──────┬──────┘    └──────┬──────┘    └──────┬──────┘                     │
│          │                  │                  │                             │
│          └──────────────────┼──────────────────┘                             │
│                             │                                                │
│                             ▼                                                │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                    SHARED LIBRARY (UC Volume)                        │   │
│   │   /Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/  │
│   │                    jio_infosec_lib-1.0.1-py3-none-any.whl           │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                             │                                                │
│                             ▼                                                │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │              WORKFLOW (Sequential Execution)                         │   │
│   │   Task 1: Table Samples → Task 2: Volume Samples →                  │   │
│   │   Task 3a: PII Column Mapping ┐                                     │   │
│   │   Task 3b: PII Mask Mapping   ┘ (parallel)                          │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                             │                                                │
│                             ▼                                                │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                    TARGET DELTA TABLES                               │   │
│   │   jio_infosec_prod.pii_data_classification.*                        │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Data Flow

### Table Sample Extraction Flow

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Unity Catalog  │     │   Spark SQL     │     │  Target Table   │
│    Tables       │────▶│  TABLESAMPLE    │────▶│  Delta MERGE    │
│                 │     │   (N rows)      │     │                 │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                       │                       │
        ▼                       ▼                       ▼
   Discover all          Extract sample           Deduplicate by
   accessible            records with             (catalog, schema,
   tables                metadata                  table) keys
```

### Volume Sample Extraction Flow

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   UC Volumes    │     │   File Reader   │     │  Target Table   │
│  (CSV, JSON,    │────▶│  (Spark/Python) │────▶│  Delta MERGE    │
│   Parquet...)   │     │                 │     │                 │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                       │                       │
        ▼                       ▼                       ▼
   List files in         Read N rows from        Store with file
   each volume           supported formats        metadata
```

---

## Prerequisites

| Requirement | Version | Purpose |
|-------------|---------|---------|
| Python | 3.9+ | Build scripts and local development |
| Databricks CLI | v0.200+ | Bundle deployment and authentication |
| pip packages | `build`, `wheel` | Wheel building |

### Install Dependencies

```bash
# Install Python build tools
pip install build wheel setuptools

# Install Databricks CLI (if not installed)
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# Verify installation
databricks --version
python --version
```

---

## Installation

### Step 1: Configure Workspace Profiles

Edit `scripts/profiles_config.json` with your workspace details:

```json
{
  "profiles": [
    {
      "name": "adb-dev",
      "host": "https://adb-1234567890.11.azuredatabricks.net/",
      "auth_type": "oauth",
      "comment": "Development workspace"
    },
    {
      "name": "adb-prod",
      "host": "https://adb-0987654321.22.azuredatabricks.net/",
      "auth_type": "oauth",
      "comment": "Production workspace"
    }
  ]
}
```

### Step 2: Create and Authenticate Profiles

```bash
# Create CLI profiles
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json

# Authenticate each profile (opens browser for OAuth)
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json --login
```

### Step 3: Build and Upload Library

```bash
# Build the wheel package
python scripts/build_protected_wheel.py

# Upload to Unity Catalog Volume (repeat for each workspace)
databricks fs cp dist/jio_infosec_lib-1.0.1-py3-none-any.whl \
  dbfs:/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/ \
  --profile adb-dev --overwrite

databricks fs cp dist/jio_infosec_lib-1.0.1-py3-none-any.whl \
  dbfs:/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/ \
  --profile adb-prod --overwrite
```

### Step 4: Deploy Jobs

```bash
# Deploy to all configured workspaces
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=your-service-principal-id \
  --yes
```

---

## Configuration

### Deployment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `run_as_identity` | **Required** | Service principal ID or user email for workflow execution |
| `notification_email` | `none@disabled.local` | Email for failure alerts (set to real email to enable) |
| `schedule_cron` | `0 0 3 * * ?` | Workflow schedule (default: daily 3 AM) |
| `schedule_timezone` | `Asia/Kolkata` | Timezone for workflow schedule |

### Table Sample Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `target_table_samples` | `jio_infosec_prod.pii_data_classification.infosec_dbx_table_sample_data` | Target Delta table |
| `sample_count` | `10` | Number of sample rows per table |
| `sample_batch_size` | `1000` | Tables processed per batch |
| `sample_retention_days` | `90` | Days to retain old data |
| `sample_max_workers` | `5` | Parallel extraction threads |
| `config_table` | `jio_infosec_prod.pii_data_classification.infosec_table_extraction_config` | Config table for incremental tracking |

### Volume Sample Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `target_table_volumes` | `jio_infosec_prod.pii_data_classification.infosec_dbx_volume_sample_data` | Target Delta table |
| `volume_sample_rows` | `10` | Sample rows per file |
| `volume_max_files` | `5` | Max files to sample per volume |
| `volume_retention_days` | `90` | Days to retain old data |
| `volume_max_workers` | `5` | Parallel extraction threads |

### Cluster Configuration

| Setting | Value |
|---------|-------|
| Node Type | `Standard_E8s_v5` (Memory Optimized) |
| Autoscaling | 1-8 workers |
| Spark Version | `17.3.x-scala2.13` |
| Data Security | `SINGLE_USER` |

---

## Usage Examples

### Example 1: Deploy to All Workspaces

```bash
# Deploy with default settings
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=sp-infosec-automation \
  --yes

# Output:
# ============================================================
# Deploying to: adb-dev
# ============================================================
# [1/2] Validating bundle... ✓
# [2/2] Deploying bundle... ✓
# Deployment successful!
```

### Example 2: Deploy to Specific Workspaces

```bash
# Deploy only to dev and staging
python scripts/deploy_to_all_workspaces.py \
  --profiles adb-dev,adb-staging \
  --var run_as_identity=sp-infosec-automation \
  --yes
```

### Example 3: Deploy with Custom Schedule

```bash
# Run workflow at 6 AM UTC instead of default 3 AM IST
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=sp-infosec-automation \
  --var schedule_cron="0 0 6 * * ?" \
  --var schedule_timezone="UTC" \
  --yes
```

### Example 4: Deploy with Email Notifications

```bash
# Enable failure notifications
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=sp-infosec-automation \
  --var notification_email=infosec-team@company.com \
  --yes
```

### Example 5: Manual Workflow Execution

```bash
# Set profile
export DATABRICKS_CONFIG_PROFILE=adb-prod

# Run the entire workflow (all tasks)
databricks bundle run jio_infosec_dbx_table_volume_sample_extracts_workflow -t prod
```

### Example 6: Check Workflow Status

```bash
# List recent workflow runs
databricks jobs list --output json | jq '.jobs[] | select(.settings.name | contains("workflow"))'

# Get specific workflow run details
databricks runs get --run-id 12345

# View task-level details
databricks runs get --run-id 12345 --output json | jq '.tasks'
```

---

## Job Details

The workflow runs four sequential tasks on a shared cluster:

### 1. Table Sample Extraction (Task 1)

**Purpose**: Extracts sample records from all accessible tables for data discovery.

**Process**:
1. Discovers all tables via `system.information_schema.tables`
2. Extracts N sample rows using `TABLESAMPLE`
3. Stores as JSON with metadata in target Delta table
4. Deduplicates by keeping latest successful entry per table

**Output Schema**:
```
catalog_name      STRING    - Source catalog
schema_name       STRING    - Source schema  
table_name        STRING    - Source table
sample_data       STRING    - JSON array of sample rows
row_count         LONG      - Actual rows extracted
column_count      INT       - Number of columns
extract_timestamp TIMESTAMP - When extracted
workspace_name    STRING    - Source workspace
error_msg         STRING    - Error message if failed
```

### 2. Volume Sample Extraction (Task 2)

**Purpose**: Extracts sample data from files stored in Unity Catalog Volumes.

**Supported Formats**: CSV, JSON, Parquet, Delta, Text

**Process**:
1. Discovers all volumes via `system.information_schema.volumes`
2. Lists files in each volume (up to `volume_max_files`)
3. Reads sample rows based on file format
4. Stores with file metadata in target Delta table

**Output Schema**:
```
volume_catalog    STRING    - Source catalog
volume_schema     STRING    - Source schema
volume_name       STRING    - Volume name
file_path         STRING    - Full file path
file_format       STRING    - Detected format
sample_data       STRING    - JSON array of sample rows
row_count         LONG      - Rows extracted
extract_timestamp TIMESTAMP - When extracted
workspace_name    STRING    - Source workspace
error_msg         STRING    - Error if failed
```

### 3. PII Config Extraction (Tasks 3a & 3b - Parallel)

**Purpose**: Consolidates PII tag configuration tables from all Unity Catalogs.

**Task 3a - Column Mapping**:
- Source: `*.*.pii_tag_column_mapping`
- Target: `infosec_dbx_pii_tag_column_mapping`
- Merge keys: `catalog_name`, `schema_name`, `table_name`, `column_name`

**Task 3b - Mask Mapping**:
- Source: `*.*.pii_tag_mask_mapping`
- Target: `infosec_dbx_pii_tag_mask_mapping`
- Merge keys: `catalog_name`, `schema_name`, `table_name`, `tag_name`

**Note**: Tasks 3a and 3b run in parallel after volume sampling completes.

---

## Project Structure

```
PII_extraction/
│
├── databricks.yml                 # DAB bundle configuration
├── pyproject.toml                 # Python package config
├── README.md                      # This file
│
├── notebooks/                     # Databricks notebooks (entry points)
│   ├── jio_infosec_dbx_pii_config_table_extracts_consolidate.py
│   ├── jio_infosec_dbx_table_sample_extracts.py
│   └── jio_infosec_dbx_volume_sample_extracts.py
│
├── resources/                     # Workflow YAML configuration
│   └── jio_infosec_dbx_table_volume_sample_extracts_workflow.yml
│
├── scripts/                       # Deployment and build scripts
│   ├── build_protected_wheel.py   # Build wheel package
│   ├── deploy_to_all_workspaces.py# Multi-workspace deployment
│   ├── create_databricks_profiles.py # Profile setup
│   └── profiles_config.json       # Workspace configuration
│
└── src/                           # Source code (packaged as wheel)
    └── jio_infosec_lib/
        ├── __init__.py            # Package exports
        ├── utils.py               # Shared utilities & schemas
        ├── pii_extractor.py       # PII config extraction logic
        ├── table_extractor.py     # Table sample extraction logic
        └── volume_extractor.py    # Volume sample extraction logic
```

---

## Troubleshooting

### Common Errors

| Error | Cause | Solution |
|-------|-------|----------|
| `Authentication failed (401)` | Expired OAuth token | Run `databricks auth login --profile <profile>` |
| `ModuleNotFoundError: jio_infosec_lib` | Wheel not uploaded | Upload wheel to UC Volume path |
| `Table not found` | Target table doesn't exist | Job auto-creates table on first run |
| `Permission denied` | Insufficient privileges | Verify service principal has required permissions |
| `State conflict` | Concurrent deployments | Auto-resolved with destroy & retry |

### Verify Wheel Upload

```bash
# Check if wheel exists in volume
databricks fs ls dbfs:/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/ \
  --profile adb-prod
```

### Check Job Logs

```bash
# Get recent runs for the workflow
databricks runs list --job-id <job_id> --limit 5 --output json

# Get logs for a specific run
databricks runs get-output --run-id <run_id>

# Get task-specific logs
databricks runs get --run-id <run_id> --output json | jq '.tasks[] | select(.task_key == "tsk_extract_table_samples")'
```

### Force Redeploy

```bash
# Destroy existing deployment and redeploy
DATABRICKS_CONFIG_PROFILE=adb-prod databricks bundle destroy -t prod --auto-approve \
  --var run_as_identity=sp-infosec-automation

python scripts/deploy_to_all_workspaces.py \
  --profiles adb-prod \
  --var run_as_identity=sp-infosec-automation \
  --yes
```

---

## License

Proprietary - Internal use only.

---

## Support

For issues or questions, contact the InfoSec Data Engineering team.
