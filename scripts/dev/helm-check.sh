#!/usr/bin/env bash
# Validates the Helm chart without a cluster: helm lint (with the values
# schema), helm template with the default values and with a multi-replica
# variant, and kubeconform against the Kubernetes 1.31 schemas (strict, CRDs
# skipped). Helm and kubeconform run from pinned images; nothing is installed.
# Rendered manifests go to tmp/helm/ (gitignored).
#
#   scripts/dev/helm-check.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
HELM_IMAGE="alpine/helm:4.3.2@sha256:a3b9d617c0c30a6c488cebb429c4ba83995a26dc2184599af5fd408a361b2e67"
KUBECONFORM_IMAGE="ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43f95aa6425306e1ab8d6fcad72acb9049158f38e574c085ea1ec0f64e"
CHART=deploy/helm/streamforge
OUT=tmp/helm
mkdir -p "$OUT"
ROOT="$(pwd -W 2>/dev/null || pwd)"
run() { MSYS_NO_PATHCONV=1 docker run --rm --network none -v "$ROOT:/work:ro" -w /work "$@"; }

run "$HELM_IMAGE" lint --strict "$CHART"
run "$HELM_IMAGE" lint --strict "$CHART" --set services.processor.replicas=3 --set services.aggregator.replicas=2
run "$HELM_IMAGE" template sf "$CHART" --namespace streamforge >"$OUT/default.yaml"
run "$HELM_IMAGE" template sf "$CHART" --namespace streamforge \
  --set services.processor.replicas=3 --set services.aggregator.replicas=2 \
  --set serviceMonitor.enabled=true --set networkPolicy.egress.kafkaCIDRs[0]=10.0.0.0/16 >"$OUT/replicas.yaml"

# The schema must refuse unsafe values.
for bad in "securityContext.readOnlyRootFilesystem=false" "podSecurityContext.runAsNonRoot=false" \
  "postgres.dsn=postgres://u:secret@db/x" "extraEnv.SF_POSTGRES_PASSWORD=x" "services.query.replicas=-1"; do
  if run "$HELM_IMAGE" template sf "$CHART" --set "$bad" >/dev/null 2>&1; then
    echo "schema accepted $bad" >&2
    exit 1
  fi
  echo "schema refuses $bad"
done

# kubeconform downloads the Kubernetes JSON schemas (network); the
# ServiceMonitor CRD has no schema there and is skipped.
for f in default replicas; do
  MSYS_NO_PATHCONV=1 docker run --rm -v "$ROOT/$OUT:/m:ro" "$KUBECONFORM_IMAGE" \
    -strict -summary -kubernetes-version 1.31.0 -skip ServiceMonitor "/m/$f.yaml"
done
grep -c '^kind:' "$OUT/default.yaml" | sed 's/^/default render: kinds /'
