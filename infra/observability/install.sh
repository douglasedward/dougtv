#!/usr/bin/env bash
# Installs the observability stack into the current kubectl context.
# Idempotent: re-running upgrades in place.
#
# Chart versions are pinned so a cluster rebuilt months from now is the
# same cluster. Resolved 2026-08-19:
#   tempo                   1.24.4   (app 2.9.0)
#   loki                    7.3.0    (app 3.6.12)
#   kube-prometheus-stack   88.5.0   (app v0.93.1)
#   opentelemetry-collector 0.170.0  (app 0.158.0)
set -euo pipefail

NS=observability

echo "==> Adding Helm repos"
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null
helm repo update >/dev/null

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -

cd "$(dirname "$0")"

echo "==> Installing Tempo"
helm upgrade --install tempo grafana/tempo \
  --version 1.24.4 \
  --namespace "$NS" --values values/tempo.yaml --wait --timeout 5m

echo "==> Installing Loki"
helm upgrade --install loki grafana/loki \
  --version 7.3.0 \
  --namespace "$NS" --values values/loki.yaml --wait --timeout 10m

echo "==> Installing kube-prometheus-stack"
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  --version 88.5.0 \
  --namespace "$NS" --values values/kube-prometheus-stack.yaml --wait --timeout 10m

echo "==> Installing the OTel Collector"
helm upgrade --install otel-collector open-telemetry/opentelemetry-collector \
  --version 0.170.0 \
  --namespace "$NS" --values values/otel-collector.yaml --wait --timeout 5m

echo
echo "Stack installed. Pin the chart versions now that they resolved:"
helm list -n "$NS" -o table
echo
echo "Grafana:  kubectl -n $NS port-forward svc/kube-prometheus-stack-grafana 3001:80"
echo "          then http://localhost:3001  (admin / dougtv)"
