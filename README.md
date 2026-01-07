# jio_infosec_dbx_pii_config_table_extracts

Extracts PII config tables from multiple Unity Catalogs and consolidates them into target tables using Delta MERGE.

---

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

### 1. Install Databricks CLI (v0.200+)

#### Option A: Download from GitHub (Recommended for restricted environments)

1. **Download the CLI zip** from GitHub releases:
   - Go to: https://github.com/databricks/cli/releases
   - Download the appropriate version for your OS:
     - macOS (Intel): `databricks_cli_X.X.X_darwin_amd64.zip`
     - macOS (Apple Silicon): `databricks_cli_X.X.X_darwin_arm64.zip`
     - Windows: `databricks_cli_X.X.X_windows_amd64.zip`
     - Linux: `databricks_cli_X.X.X_linux_amd64.zip`

2. **Extract the zip file**:
   ```bash
   # macOS/Linux
   unzip databricks_cli_X.X.X_darwin_arm64.zip -d ~/databricks-cli
   
   # Windows (PowerShell)
   Expand-Archive -Path databricks_cli_X.X.X_windows_amd64.zip -DestinationPath C:\databricks-cli
   ```

3. **Add to PATH**:
   ```bash
   # macOS/Linux - Add to ~/.zshrc or ~/.bashrc
   echo 'export PATH="$HOME/databricks-cli:$PATH"' >> ~/.zshrc
   source ~/.zshrc
   
   # Windows (PowerShell) - Add to system PATH
   [Environment]::SetEnvironmentVariable("Path", $env:Path + ";C:\databricks-cli", "User")
   ```

4. **Verify installation**:
   ```bash
   databricks --version
   ```

#### Option B: Using Package Managers

```bash
# macOS (using Homebrew)
brew tap databricks/tap
brew install databricks

# Linux / WSL
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# Verify installation
databricks --version
```

### 2. Install PowerShell Core (for deploy.ps1)

```bash
# macOS
brew install powershell/tap/powershell

# Verify
pwsh --version
```

### 3. Configure Databricks Authentication

#### Option A: Personal Access Token (PAT)

```bash
# Configure a profile with PAT
databricks configure --profile <profile-name>
```

When prompted:
- **Databricks Host**: Enter your workspace URL (e.g., `https://adb-xxxx.azuredatabricks.net`)
- **Token**: Enter your Personal Access Token

#### Option B: Service Principal (Recommended for Production)

1. **Create a Service Principal** in Azure AD or Databricks Account Console

2. **Add credentials to ~/.databrickscfg**:
   ```ini
   [my-service-principal]
   host = https://adb-xxxx.azuredatabricks.net
   client_id = <service-principal-client-id>
   client_secret = <service-principal-client-secret>
   ```

3. **Or use environment variables**:
   ```bash
   export DATABRICKS_HOST=https://adb-xxxx.azuredatabricks.net
   export DATABRICKS_CLIENT_ID=<service-principal-client-id>
   export DATABRICKS_CLIENT_SECRET=<service-principal-client-secret>
   ```

4. **Verify authentication**:
   ```bash
   databricks auth env --profile my-service-principal
   ```

#### Option C: Azure CLI Authentication

```bash
# Login with Azure CLI
az login

# Configure Databricks to use Azure CLI auth
databricks configure --profile <profile-name> --azure
```

**Note**: When deploying with a service principal, provide the SP's application ID (UUID format) as the "Run As Identity" in the deploy script.

---

## Quick Start Deployment

### Option 1: Using Deploy Script (Recommended)

```bash
# Navigate to project directory
cd /path/to/PII_extraction

# Run the deployment script
pwsh ./deploy.ps1
```

The script will:
1. Display available Databricks profiles
2. Prompt you to select a profile
3. Allow you to customize table parameters (or use defaults)
4. Validate and deploy the bundle
5. Show the command to run the job

### Option 2: Manual Deployment

```bash
# Set profile
export DATABRICKS_CONFIG_PROFILE=<your-profile>

# Validate
databricks bundle validate -t prod

# Deploy
databricks bundle deploy -t prod

# Run
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t prod
```

---

## Deployment Parameters

| Parameter | Default Value | Description |
|-----------|---------------|-------------|
| `source_table_1` | `pii_tag_column_mapping` | Source table name (searched across all catalogs) |
| `source_table_2` | `pii_tag_mask_mapping` | Source table name (searched across all catalogs) |
| `target_table_1` | `rs01_esprod.default.infosec_dbx_pii_tag_column_mapping` | Target table (catalog.schema.table) |
| `target_table_2` | `rs01_esprod.default.infosec_dbx_pii_tag_mask_mapping` | Target table (catalog.schema.table) |
| `run_as_identity` | **Required** | User email or service principal ID to run the job as |

### Custom Parameters

```bash
databricks bundle deploy -t prod \
  --var source_table_1=my_source_table \
  --var target_table_1=my_catalog.my_schema.my_target
```

---

## Running the Job

### After Deployment

```bash
# Set profile and run
export DATABRICKS_CONFIG_PROFILE=<your-profile>
databricks bundle run jio_infosec_dbx_pii_config_table_extracts -t prod
```

### Monitor in Databricks UI

1. Go to **Workflows** → **Jobs**
2. Find `jio_infosec_dbx_pii_config_table_extracts_prod`
3. Click to view run history and logs

---

## Project Structure

```
PII_extraction/
├── databricks.yml           # Main DAB configuration
├── deploy.ps1               # PowerShell deployment script
├── deploy.sh                # Bash deployment script
├── README.md                # This file
├── notebooks/
│   └── jio_infosec_dbx_pii_config_table_extracts_consolidate.py  # Main notebook
└── resources/
    └── jio_infosec_dbx_pii_config_table_extracts_job.yml         # Job definition
```

### Deployed Workspace Structure

```
/Workspace/jio_infosec_soc/jio_infosec_dbx_pii_config_table_extracts/
└── files/
    └── notebooks/
        └── jio_infosec_dbx_pii_config_table_extracts_consolidate.py
```

---

## Job Tasks

| Task | Description |
|------|-------------|
| `tsk_pii_tag_column_mapping` | Extract `pii_tag_column_mapping` from all catalogs → merge to target |
| `tsk_pii_tag_mask_mapping` | Extract `pii_tag_mask_mapping` from all catalogs → merge to target |

Both tasks run in parallel using serverless compute.

---

## How It Works

1. **Discovery**: Queries `system.information_schema.tables` to find all instances of the source table
2. **Extraction**: Reads data from each accessible source table
3. **Tagging**: Adds `_source_table` and `_extract_timestamp` columns
4. **Merge**: Uses Delta MERGE to upsert data based on configured key columns

### Merge Behavior

- **Matching rows**: Updated with new values
- **New rows**: Inserted
- **Missing rows in source**: Retained in target (no deletes)

---

## Troubleshooting

### Error: "No merge keys defined for table"
The source table name doesn't match any configured merge keys. Update `TABLE_MERGE_KEYS` in the consolidate notebook.

### Error: "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE"
Multiple source rows have the same merge key values. Add more columns to the merge key or deduplicate source data.

### Error: "Authentication failed"
```bash
databricks auth login --host https://your-workspace-url
```

### View Deployment Logs
```bash
databricks bundle deploy -t prod --verbose
```

---

## Support

- [Databricks CLI Documentation](https://docs.databricks.com/dev-tools/cli/index.html)
- [Unity Catalog Documentation](https://docs.databricks.com/data-governance/unity-catalog/index.html)
- [DAB Documentation](https://docs.databricks.com/dev-tools/bundles/index.html)
