#!/usr/bin/env bash
# Time three consecutive requests to /api/ping. Run it after the app has been idle for
# 30+ minutes: the first request is the cold start, the next two are warm.
#   KEY=$(az functionapp keys list -g $RG -n $APP --query functionKeys.default -o tsv)
#   APP=$APP KEY=$KEY tools/coldstart.sh "label"
set -euo pipefail
echo "== $(date -u +%FT%TZ)  ${1:-}"
for i in 1 2 3; do
  curl -s -o /dev/null -w "request $i: %{http_code}  connect %{time_connect}s  first byte %{time_starttransfer}s  total %{time_total}s\n" \
    "https://$APP.azurewebsites.net/api/ping?code=$KEY"
done
