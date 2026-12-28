#!/usr/bin/env bash
# Kiểm tra cú pháp và chạy unit test cho PrometheusRule của nền tảng. Cần kustomize, yq, promtool.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

kustomize build gitops/apps/observability-dashboards/base \
  | yq 'select(.kind == "PrometheusRule" and .metadata.name == "platform-alerts") | .spec' > "$work/platform-alerts.rules.yaml"
cp tests/alerts/*.test.yaml "$work/"
promtool check rules "$work/platform-alerts.rules.yaml"
promtool test rules "$work"/*.test.yaml
