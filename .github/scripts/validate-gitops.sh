#!/usr/bin/env bash
# Cách dùng: validate-gitops.sh <student|test|prod>
#  1. Render và kiểm tra schema mọi kustomization trong gitops (mọi môi trường).
#  2. Với môi trường đích: mọi app trong ApplicationSet workloads phải có đường dẫn tương ứng
#     và không còn placeholder CHANGE_ME trong manifest đã render hoặc Helm values.
set -euo pipefail
env_name="${1:?cần tên môi trường}"
cd "$(dirname "$0")/../.."

failed=0
error() { echo "::error::$*"; failed=1; }
rendered=$(mktemp)
trap 'rm -f "$rendered"' EXIT

shopt -s nullglob
for dir in gitops/apps/platform-baseline gitops/apps/edge gitops/apps/*/overlays/* gitops/jobs/*; do
  echo "== $dir"
  if ! kustomize build "$dir" > "$rendered"; then
    error "kustomize build lỗi: $dir"
  elif [[ ! -s "$rendered" ]]; then
    error "kustomize build không sinh ra resource nào: $dir"
  elif ! kubeconform -strict -ignore-missing-schemas -summary "$rendered"; then
    error "kubeconform lỗi: $dir"
  fi
done

echo "== Môi trường đích: $env_name"
paths=$(grep -oE 'path: gitops/apps/[^,} ]+' gitops/appsets/workloads.yaml | sed 's/^path: //')
[[ -n "$paths" ]] || error "Không đọc được path nào từ gitops/appsets/workloads.yaml"
while IFS= read -r path; do
  dir="${path//ENV/$env_name}"
  if [[ ! -d "$dir" ]]; then
    error "ApplicationSet workloads tham chiếu $dir nhưng thư mục không tồn tại"
  elif kustomize build "$dir" > "$rendered" && grep -n 'CHANGE_ME' "$rendered"; then
    error "Còn placeholder CHANGE_ME trong $dir"
  fi
done <<< "$paths"

for file in gitops/values/*/base.yaml gitops/values/*/"$env_name".yaml; do
  if grep -Hn 'CHANGE_ME' "$file"; then
    error "Còn placeholder CHANGE_ME trong $file"
  fi
done

exit "$failed"
