#!/usr/bin/env bash
# Asserts that a service's traces are queryable in Tempo.
#
# With no argument this is the Phase 0 exit criterion: a request to
# ws-gateway produces a trace. With a service name it asserts that
# service's traces instead and generates no traffic of its own, because
# the caller has already produced it — an RTMP publish, for instance,
# cannot be driven by curl.
set -euo pipefail

NS_APP=dougtv
NS_OBS=observability
SERVICE_NAME="${1:-ws-gateway}"

if [ "$SERVICE_NAME" = "ws-gateway" ]; then
  echo "==> Waiting for ws-gateway to be ready"
  kubectl -n "$NS_APP" rollout status deploy/ws-gateway --timeout=120s

  echo "==> Generating traffic"
  kubectl -n "$NS_APP" run smoke-curl --rm -i --restart=Never --quiet \
    --image=curlimages/curl:latest -- \
    sh -c 'for i in $(seq 1 20); do curl -sf http://ws-gateway.dougtv.svc.cluster.local:8080/api/v1/ping >/dev/null; done; echo generated'
fi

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
