# Production Deployment Guide - JIO InfoSec Lib v1.0.0

## 📦 Package Contents

This deployment package contains:
- ✅ Pre-built wheel file (25 KB)
- ✅ Complete documentation
- ✅ Verification scripts
- ✅ Databricks workflow configurations
- ✅ Installation instructions

## 🚀 Quick Start (5 Minutes)

### Step 1: Upload to Databricks

**Option A: Via DBFS**
```bash
# Upload the wheel file to DBFS
databricks fs cp jio_infosec_lib-1.0.0-py3-none-any.whl dbfs:/FileStore/libraries/
```

**Option B: Via UI**
1. Open Databricks workspace
2. Go to **Data** → **Add Data**
3. Upload `jio_infosec_lib-1.0.0-py3-none-any.whl`
4. Note the DBFS path

### Step 2: Install on Cluster

**Method 1: Cluster Library (Recommended for Production)**
1. Go to your cluster → **Libraries** tab
2. Click **Install New**
3. Library Source: **Upload**
4. Drop zone: Upload `jio_infosec_lib-1.0.0-py3-none-any.whl`
5. Click **Install**
6. Restart cluster

**Method 2: Notebook Installation (For Testing)**
```python
%pip install /dbfs/FileStore/libraries/jio_infosec_lib-1.0.0-py3-none-any.whl
```

### Step 3: Verify Installation

Run the verification script in a notebook:
```python
%run ./verify_installation
```

Or manually verify:
```python
from jio_infosec_lib.table_extractor import run_table_extraction
print("✅ Installation successful!")
```

## 📋 Production Deployment Checklist

### Pre-Deployment

- [ ] Review `OPTIMIZATION_CHANGES.md` for performance improvements
- [ ] Review `TECHNICAL_OVERVIEW.md` for architecture
- [ ] Check cluster configuration meets requirements (min 8 cores)
- [ ] Verify target catalog and schema exist
- [ ] Create config table (if using incremental mode)

### Deployment

- [ ] Upload wheel file to DBFS
- [ ] Install library on production cluster
- [ ] Restart cluster
- [ ] Run verification script
- [ ] Test with small dataset first

### Post-Deployment

- [ ] Monitor first run logs for "Applied Delta merge optimizations"
- [ ] Check batch size logs for memory warnings
- [ ] Run OPTIMIZE on target tables after first load
- [ ] Set up monitoring for job metrics
- [ ] Document actual performance metrics

## 🎯 Recommended Configuration

### For 30k Rows (Your Current Scale)

```python
result = run_table_extraction(
    spark=spark,
    dbutils=dbutils,
    target_table="catalog.schema.table_samples",
    workspace_name="production",
    config_table="catalog.schema.table_config",  # For incremental processing
    sample_count=10,          # Samples per table
    max_workers=10,           # Parallel workers
    batch_size=500,           # 🔥 Optimized from 10
    retention_days=90
)
```

### For Larger Scale (100k+ Rows)

```python
result = run_table_extraction(
    spark=spark,
    dbutils=dbutils,
    target_table="catalog.schema.table_samples",
    workspace_name="production",
    config_table="catalog.schema.table_config",
    sample_count=10,
    max_workers=15,           # More workers
    batch_size=1000,          # Larger batches
    retention_days=90
)
```

### Cluster Configuration

**Minimum (Testing):**
- 8 cores, 16 GB RAM
- Databricks Runtime 13.3 LTS or higher
- Auto-scaling: 2-8 workers

**Recommended (Production):**
- 16+ cores, 32+ GB RAM
- Databricks Runtime 14.3 LTS or higher
- Auto-scaling: 4-16 workers
- Spot instances for cost optimization

## 📊 Expected Performance

### Before Optimization (v0.x)
- Batch size: 10
- Merge operations: 3,000 (for 30k rows)
- Total row scans: ~90M
- Duration: Hours
- Memory: High usage, frequent OOM

### After Optimization (v1.0.0)
- Batch size: 500
- Merge operations: 60 (for 30k rows)
- Total row scans: ~1.8M
- Duration: Minutes
- Memory: 30-50% lower usage

**Expected Speedup: 50-100x faster** ⚡

## 🔧 Databricks Job Configuration

### Using Workflow File

Import the workflow configuration:

```bash
databricks jobs create --json-file resources/jio_infosec_dbx_table_volume_sample_extracts_workflow.yml
```

Or use the Databricks UI:
1. Go to **Workflows** → **Create Job**
2. Configure task with library installed
3. Set parameters in job configuration

### Job Parameters

```json
{
  "target_table": "catalog.schema.table_samples",
  "workspace_name": "production",
  "config_table": "catalog.schema.table_config",
  "sample_count": 10,
  "max_workers": 10,
  "batch_size": 500,
  "retention_days": 90
}
```

### Schedule

Recommended schedules:
- **Initial Load:** On-demand
- **Incremental Updates:** Daily at 2 AM
- **Full Refresh:** Weekly (if needed)

## 🔍 Monitoring & Troubleshooting

### Key Metrics to Monitor

1. **Job Duration**
   - Target: <30 minutes for 30k rows
   - Alert if >1 hour

2. **Batch Size Warnings**
   - Look for "Large batch detected" in logs
   - Reduce batch_size if warnings appear

3. **Memory Usage**
   - Monitor executor memory in Spark UI
   - Alert if >80% utilization

4. **Success Rate**
   - Target: >95% table success rate
   - Review failed tables for patterns

### Log Messages to Watch For

**✅ Success Indicators:**
```
Applied Delta merge optimizations
Batch stats: 500 rows, 12.5 MB
Batch 1: Wrote 500 rows (total: 500)
```

**⚠️ Warning Signs:**
```
Large batch detected: 52.3 MB - consider reducing batch_size
Failed to write batch: [error message]
```

**🔥 Critical Issues:**
```
OutOfMemoryError
Task 5 in stage 174.0 failed 4 times
Container killed by YARN for exceeding memory limits
```

### Common Issues & Solutions

**Issue 1: "materialize source taking longer than expected"**
- ✅ **Fixed in v1.0.0** with DataFrame caching

**Issue 2: Task failures with OOM**
- Solution: Reduce `batch_size` to 200-300
- Solution: Increase executor memory
- Solution: Reduce `max_workers`

**Issue 3: Slow merge operations**
- Check: Are Spark configs applied? (Look for log message)
- Solution: Ensure cluster has Databricks Runtime 13.3+
- Solution: Run OPTIMIZE on target table

**Issue 4: Many small files in target table**
- Check: `DESCRIBE DETAIL target_table` → numFiles
- Solution: Run `OPTIMIZE target_table`
- Solution: Enable auto-compaction (already configured)

## 🔐 Security & Compliance

### Permissions Required

**Service Principal / User needs:**
- READ on system.information_schema.tables
- READ on all catalogs/schemas to sample
- CREATE/WRITE on target catalog/schema
- CREATE/WRITE on config catalog/schema

### Data Handling

- Sample data is stored as JSON in Delta tables
- Retention period enforced via housekeeping (default 90 days)
- No data leaves Databricks environment
- All operations logged for audit

## 📈 Scaling Recommendations

### Current Scale → Large Scale (1M+ rows)

When scaling beyond 100k rows:

1. **Increase batch size:** 1000-2000
2. **More workers:** 20-30
3. **Larger cluster:** 32+ cores
4. **Consider partitioning:** Partition target table by workspace or date
5. **Optimize scheduling:** Run during off-peak hours

### Multi-Workspace Deployment

For multiple workspaces:
1. Deploy same wheel to all workspaces
2. Use separate config tables per workspace
3. Centralize target tables in shared catalog
4. Use workspace_name parameter to distinguish sources

## 📞 Support & Maintenance

### Version Information
- **Current Version:** 1.0.0
- **Release Date:** 2026-02-13
- **Python Compatibility:** 3.9+
- **Databricks Runtime:** 13.3 LTS+

### Documentation
- `README.md` - Project overview
- `TECHNICAL_OVERVIEW.md` - Architecture details
- `OPTIMIZATION_CHANGES.md` - Performance improvements
- `WHEEL_BUILD.md` - Build instructions

### Rollback Procedure

If issues occur:
1. Uninstall current version from cluster
2. Install previous version (if available)
3. Restart cluster
4. Document issues for investigation

### Update Procedure

When new version is released:
1. Test in development environment first
2. Review changelog for breaking changes
3. Schedule maintenance window
4. Update production clusters one at a time
5. Monitor first run closely

## ✅ Post-Deployment Validation

Run this validation checklist after deployment:

```python
# 1. Check installation
from jio_infosec_lib import table_extractor
print("✅ Module imported")

# 2. Run test extraction (small scale)
result = run_table_extraction(
    spark=spark,
    dbutils=dbutils,
    target_table="catalog.schema.test_samples",
    workspace_name="test",
    sample_count=5,
    max_workers=5,
    batch_size=100,
    retention_days=7
)

# 3. Verify result
assert result["status"] == "SUCCESS"
print(f"✅ Test run successful: {result['tables_sampled']} tables processed")

# 4. Check logs for optimization messages
# Look for: "Applied Delta merge optimizations"

# 5. Verify target table
test_count = spark.sql("SELECT COUNT(*) FROM catalog.schema.test_samples").collect()[0][0]
print(f"✅ Target table has {test_count} rows")

print("\n🎉 Deployment validation complete!")
```

## 🎯 Success Criteria

Deployment is successful when:
- ✅ Installation verification passes
- ✅ Test run completes without errors
- ✅ Logs show optimization messages
- ✅ Performance is 10x+ faster than before
- ✅ No memory warnings or OOM errors
- ✅ Target table populated correctly

---

**Need Help?** Review the documentation files included in this package or check the troubleshooting section above.
