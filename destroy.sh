for profile in adb-workspace-dev adb-2132568641746826 adb-2324704851134961; do
  echo "Destroying bundle in $profile..."
  DATABRICKS_CONFIG_PROFILE=$profile \
  databricks bundle destroy -t prod --auto-approve \
    --var run_as_identity=rakshith.shetty@databricks.com --force-lock
done
