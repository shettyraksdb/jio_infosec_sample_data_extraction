# PII Config Table Extracts

Extracts PII configuration tables from multiple Unity Catalogs and consolidates them into target Delta tables using MERGE.

## Overview

This solution:
- Scans all accessible Unity Catalogs for specified source tables
- Extracts and consolidates data from multiple sources
- Merges data into target tables using configurable key columns
- Tracks source origin with `_source_table` and `_extract_timestamp` columns

### Tables Processed

| Source Table | Target Table | Merge Keys |
|--------------|--------------|------------|
| `pii_tag_column_mapping` | `infosec_dbx_pii_tag_column_mapping` | catalog_name, schema_name, table_name, column_name |
| `pii_tag_mask_mapping` | `infosec_dbx_pii_tag_mask_mapping` | pii_tag, masking_function, _source_table |

---

## Prerequisites

1. **Databricks CLI v0.200+**
   ```bash
   databricks --version
   ```

2. **Python 3.8+**

3. **Databricks Authentication** (OAuth)
   ```bash
   databricks auth login --host https://adb-xxxx.azuredatabricks.net --profile <profile-name>
   ```

---

## Quick Start

### 1. Setup Profiles

```bash
# Edit profiles configuration
vim scripts/profiles_config.json

# Create profiles
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json

# Authenticate (for each profile)
python scripts/create_databricks_profiles.py --config scripts/profiles_config.json --login
```

### 2. Deploy

```bash
# Deploy to all workspaces
python scripts/deploy_to_all_workspaces.py --var run_as_identity=user@domain.com --yes

# Deploy to specific profiles
python scripts/deploy_to_all_workspaces.py --profiles adb-123,adb-456 --var run_as_identity=user@domain.com --yes

# Exclude specific profiles
python scripts/deploy_to_all_workspaces.py --exclude-profiles adb-789 --var run_as_identity=user@domain.com --yes
```

### 3. Run Job

```bash
export DATABRICKS_CONFIG_PROFILE=<profile>
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t prod
```

---

## Configuration

### Deployment Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `run_as_identity` | **Required** | User email or service principal ID |
| `source_table_1` | `pii_tag_column_mapping` | First source table name |
| `source_table_2` | `pii_tag_mask_mapping` | Second source table name |
| `target_table_1` | `rs01_esprod.default.infosec_dbx_pii_tag_column_mapping` | First target table |
| `target_table_2` | `rs01_esprod.default.infosec_dbx_pii_tag_mask_mapping` | Second target table |
| `schedule_cron` | `0 0 3 * * ?` | Job schedule (daily at 3 AM) |
| `schedule_timezone` | `Asia/Kolkata` | Schedule timezone |
| `notification_email` | `none@disabled.local` | Email for failure alerts |
| `node_type_id` | `Standard_E4s_v5` | VM type (memory optimized v5) |
| `min_workers` | `2` | Minimum autoscale workers |
| `max_workers` | `8` | Maximum autoscale workers |

### Custom Schedule

```bash
# Run at 6 AM UTC
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=user@domain.com \
  --var schedule_cron="0 0 6 * * ?" \
  --var schedule_timezone="UTC" --yes
```

### Email Notifications

```bash
# Enable failure notifications
python scripts/deploy_to_all_workspaces.py \
  --var run_as_identity=user@domain.com \
  --var notification_email=team@company.com --yes
```

---

## Project Structure

```
PII_extraction/
├── databricks.yml                           # DAB configuration
├── README.md
├── notebooks/
│   └── jio_infosec_dbx_pii_config_table_extracts_consolidate.py
├── resources/
│   └── jio_infosec_dbx_pii_config_table_extracts_job_cluster.yml
└── scripts/
    ├── create_databricks_profiles.py        # Profile management
    ├── deploy_to_all_workspaces.py          # Multi-workspace deployment
    └── profiles_config.json                 # Profile configuration
```

---

## Compute Configuration

- **Node Type**: Standard_E4s_v5 (Memory Optimized v5)
- **Autoscaling**: 2-8 workers
- **Spark Version**: 17.3.x-scala2.13
- **Data Security Mode**: SINGLE_USER

---

## Troubleshooting

| Error | Solution |
|-------|----------|
| Authentication failed (401) | Run `databricks auth login --profile <profile>` |
| Deployment lock error | Use `--force-lock` flag |
| State conflict | Auto-resolved (destroy & retry) |
| Variable not set | Add `--var run_as_identity=user@domain.com` |

### Manual Destroy

```bash
DATABRICKS_CONFIG_PROFILE=<profile> databricks bundle destroy -t prod --auto-approve --var run_as_identity=user@domain.com
```

---

## License

Internal use only.
