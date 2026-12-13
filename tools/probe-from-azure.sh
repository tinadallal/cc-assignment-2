#!/usr/bin/env bash
# Measure /api/ping latency from inside Azure (an ACI container in the same region), so the
# result does not include the client's own network - on the IE campus network a proxy adds
# multi-second delays to some HTTPS requests. The function key is passed as a *secure*
# environment variable, so it is not readable back through the control plane.
#   RG=... APP=... KEY=... tools/probe-from-azure.sh <name> "<label>" [requests]
set -euo pipefail
NAME=$1 LABEL=$2 N=${3:-10}
SCRIPT='echo "== $(date -u +%FT%TZ) probe from ACI ($LABEL)"; i=1; while [ $i -le $N ]; do curl -s -o /dev/null -w "request $i: %{http_code}  connect %{time_connect}s  tls %{time_appconnect}s  first byte %{time_starttransfer}s  total %{time_total}s\n" "https://$APP.azurewebsites.net/api/ping?code=$KEY"; i=$((i+1)); sleep 1; done'
az container create -g "$RG" -n "$NAME" -l "${REGION:-francecentral}" --image curlimages/curl:8.11.1 \
  --os-type Linux --cpu 0.5 --memory 0.5 --restart-policy Never \
  --environment-variables APP="$APP" LABEL="$LABEL" N="$N" --secure-environment-variables KEY="$KEY" \
  --command-line "sh -c '$SCRIPT'" -o none
until [ "$(az container show -g "$RG" -n "$NAME" --query 'containers[0].instanceView.currentState.state' -o tsv)" = "Terminated" ]; do sleep 3; done
az container logs -g "$RG" -n "$NAME"
az container delete -g "$RG" -n "$NAME" --yes -o none
