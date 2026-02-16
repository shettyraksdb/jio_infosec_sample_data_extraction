#!/bin/bash
# wait_for_storage.sh
# Ensures ephemeral storage is available before job execution

MAX_WAIT=60
COUNTER=0

echo "Checking ephemeral storage availability..."

while [ ! -d "/local_disk0/.ephemeral_nfs" ] && [ $COUNTER -lt $MAX_WAIT ]; do
  echo "Waiting for ephemeral storage... ($COUNTER/$MAX_WAIT)"
  sleep 1
  COUNTER=$((COUNTER+1))
done

if [ ! -d "/local_disk0/.ephemeral_nfs" ]; then
  echo "ERROR: Ephemeral storage not available after ${MAX_WAIT}s"
  exit 1
fi

echo "✓ Ephemeral storage ready at /local_disk0/.ephemeral_nfs"
exit 0

