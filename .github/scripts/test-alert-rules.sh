#!/usr/bin/env bash
# Kiểm tra cú pháp, chạy unit test cho PrometheusRule của nền tảng và kiểm tra mỗi alert có runbook. Cần kustomize, yq, promtool.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

kustomize build gitops/apps/observability-dashboards/base \
  | yq 'select(.kind == "PrometheusRule" and .metadata.name == "platform-alerts") | .spec' > "$work/platform-alerts.rules.yaml"
cp tests/alerts/*.test.yaml "$work/"
promtool check rules "$work/platform-alerts.rules.yaml"
promtool test rules "$work"/*.test.yaml

missing=0
while IFS= read -r alert; do
  if ! grep -qx "## $alert" docs/runbooks/alerts.md; then
    echo "::error::$alert chưa có mục trong docs/runbooks/alerts.md"
    missing=1
  fi
  if ! grep -qi "alerts.md#$alert\"\?$" "$work/platform-alerts.rules.yaml"; then
    echo "::error::$alert thiếu hoặc sai runbook_url"
    missing=1
  fi
done < <(yq '.groups[].rules[].alert' "$work/platform-alerts.rules.yaml")
exit "$missing"
