#!/usr/bin/env bash
# In ra tag mới nhất trong ACR được build từ đúng nội dung input của image tại HEAD.
# Cách dùng: resolve-image-tag.sh <acr> <image> <path>...
#
# Tag là SHA của commit đã build image. So theo nội dung các path nên đúng cả với squash merge.
# Cần checkout với fetch-depth: 0. Exit 2 = không có image phù hợp; exit khác 0 = lỗi.
set -euo pipefail
acr="${1:?}" image="${2:?}"
shift 2
(($#)) || { echo "thiếu path" >&2; exit 1; }

tags=$(az acr repository show-tags --name "$acr" --repository "easymlops/$image" \
  --orderby time_desc -o tsv) || exit 1

while IFS= read -r candidate; do
  [[ "$candidate" =~ ^[0-9a-f]{40}$ ]] || continue
  git cat-file -e "$candidate^{commit}" 2>/dev/null || continue
  if git diff --quiet "$candidate" HEAD -- "$@"; then
    echo "$candidate"
    exit 0
  fi
done <<< "$tags"
exit 2
