# JIO InfoSec Data Extraction

Extracts PII configurations, table samples, and volume samples from Unity Catalog across multiple Databricks workspaces.

## Overview

This solution provides three extraction jobs:

| Job | Description | Schedule |
|-----|-------------|----------|
| **PII Config Extraction** | Consolidates PII configuration tables across catalogs | Daily 3 AM IST |
| **Table Sample Extraction** | Extracts sample records from all accessible tables | Daily 4 AM IST |
| **Volume Sample Extraction** | Extracts sample data from files in UC Volumes | Daily 5 AM IST |

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Unity Catalog Volume                         │
│  /Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/
│                    jio_infosec_lib-1.0.0.whl                    │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Databricks Jobs                               │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐             │
│  │ PII Config  │  │   Table     │  │   Volume    │             │
│  │ Extraction  │  │  Samples    │  │  Samples    │             │
│  └─────────────┘  └─────────────┘  └─────────────┘             │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Target Delta Tables                           │
│  • infosec_dbx_pii_tag_column_mapping                           │
│  • infosec_dbx_pii_tag_mask_mapping                             │
│  • infosec_dbx_table_sample_data                                │
│  • infosec_dbx_volume_sample_data                               │
└─────────────────────────────────────────────────────────────────┘
```

## Prerequisites

1. **Databricks CLI v0.200+**
2. **Python 3.9+**
3. **Databricks OAuth Authentication**

## Quick Start

### 1. Setup Profiles

```bash
# Edit profile configuration
vim scripts/profiles_config.json

# Create Databricks CLI profiles
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json

# Authenticate (for each profile)
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json --login
```

### 2. Build and Upload Wheel

```bash
# Build the wheel
python scripts/build_protected_wheel.py

# Upload to Unity Catalog Volume (for each workspace)
databricks fs cp dist/jio_infosec_lib-1.0.0-py3-none-any.whl \
  dbfs:/Volumes/jio_infosec_prod/pii_data_classification/infosec_libraries/ \
  --profile <profile> --overwrite
```

### 3. Deploy Jobs

```bash
# Deploy to all workspaces
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=<service-principal-id> --yes

# Deploy to specific profiles
python scripts/deploy_to_all_workspaces.py \
  --profiles adb-dev,adb-prod \
  --var run_as_identity=<service-principal-id> --yes
```

### 4. Run Jobs

```bash
export DATABRICKS_CONFIG_PROFILE=<profile>

# Run PII extraction
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t prod

# Run table sample extraction
databricks bundle run jio_infosec_dbx_table_sample_extracts -t prod

# Run volume sample extraction
databricks bundle run jio_infosec_dbx_volume_sample_extracts -t prod
```

## Configuration

### Key Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `run_as_identity` | **Required** | Service principal ID or user email |
| `target_table_samples` | `jio_infosec_prod.pii_data_classification.infosec_dbx_table_sample_data` | Table samples target |
| `target_table_volumes` | `jio_infosec_prod.pii_data_classification.infosec_dbx_volume_sample_data` | Volume samples target |
| `sample_count` | `10` | Sample records per table |
| `volume_sample_rows` | `10` | Sample rows per file |
| `retention_days` | `90` | Data retention period |

### Compute Configuration

- **Node Type**: Standard_E8s_v5 (Memory Optimized)
- **Autoscaling**: 1-8 workers
- **Spark Version**: 17.3.x-scala2.13
- **Data Security Mode**: SINGLE_USER

## Project Structure

```
PII_extraction/
├── databricks.yml                    # DAB bundle configuration
├── pyproject.toml                    # Python package configuration
├── notebooks/
│   ├── jio_infosec_dbx_pii_config_table_extracts_consolidate.py
│   ├── jio_infosec_dbx_table_sample_extracts.py
│   └── jio_infosec_dbx_volume_sample_extracts.py
├── resources/
│   ├── jio_infosec_dbx_pii_config_table_extracts_job_cluster.yml
│   ├── jio_infosec_dbx_table_sample_extracts_job.yml
│   └── jio_infosec_dbx_volume_sample_extracts_job.yml
├── scripts/
│   ├── build_protected_wheel.py      # Wheel build script
│   ├── deploy_to_all_workspaces.py   # Multi-workspace deployment
│   ├── create_databricks_profiles.py # Profile management
│   ├── cleanup_duplicate_jobs.py     # Job cleanup utility
│   └── profiles_config.json          # Profile configuration
└── src/
    └── jio_infosec_lib/              # Core library
        ├── __init__.py
        ├── utils.py
        ├── pii_extractor.py
        ├── table_extractor.py
        └── volume_extractor.py
```

## Troubleshooting

| Error | Solution |
|-------|----------|
| Authentication failed (401) | Run `databricks auth login --profile <profile>` |
| Wheel not found | Build and upload wheel to UC Volume |
| Module not found | Verify wheel is uploaded to correct volume path |
| State conflict | Auto-resolved with destroy & retry |

## License

Proprietary - Internal use only.
