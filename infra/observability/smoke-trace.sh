#!/usr/bin/env bash
# Phase 0 exit criterion: a request to ws-gateway produces a trace that
# is queryable in Tempo. Used locally via `make smoke` and by CI.
set -euo pipefail

NS_APP=dougtv
NS_OBS=observability
SERVICE_NAME=ws-gateway

echo "==> Waiting for ws-gateway to be ready"
kubectl -n "$NS_APP" rollout status deploy/ws-gateway --timeout=120s

echo "==> Generating traffic"
kubectl -n "$NS_APP" run smoke-curl --rm -i --restart=Never --quiet \
  --image=curlimages/curl:latest -- \
  sh -c 'for i in $(seq 1 20); do curl -sf http://ws-gateway.dougtv.svc.cluster.local:8080/api/v1/ping >/dev/null; done; echo generated'

echo "==> Waiting for the batch span processor to flush"
sleep 15

echo "==> Querying Tempo for traces from $SERVICE_NAME"
RESULT=$(kubectl -n "$NS_OBS" run tempo-query --rm -i --restart=Never --quiet \
  --image=curlimages/curl:latest -- \
  curl -sf --get \
    --data-urlencode "q={ resource.service.name = \"$SERVICE_NAME\" }" \
    --data-urlencode "limit=5" \
    "http://tempo.observability.svc.cluster.local:3200/api/search")

echo "$RESULT"

if echo "$RESULT" | grep -q '"traceID"'; then
  echo
  echo "PASS: traces from $SERVICE_NAME are queryable in Tempo."
  exit 0
fi

echo
echo "FAIL: no traces found for $SERVICE_NAME." >&2
echo "Debug with:" >&2
echo "  kubectl -n $NS_APP logs -l app.kubernetes.io/name=ws-gateway --tail=50" >&2
echo "  kubectl -n $NS_OBS logs -l app.kubernetes.io/name=opentelemetry-collector --tail=50" >&2
exit 1
