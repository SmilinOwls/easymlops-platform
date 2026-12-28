#!/usr/bin/env bash
# Promote một image từ ACR môi trường trước sang ACR môi trường đích, theo digest.
#
# Tag trong ACR là SHA của commit đã build image, nên thường KHÁC commit đang được promote
# (image chỉ được build khi input của nó đổi). Script chọn tag mới nhất trong ACR nguồn mà
# toàn bộ input của image tại commit đó giống hệt HEAD; so theo nội dung nên đúng cả với squash merge.
# Tag được giữ nguyên qua các môi trường. Cần checkout với fetch-depth: 0.
#
# Biến bắt buộc: SOURCE_ACR, TARGET_ACR, IMAGE_NAME, IMAGE_PATHS (cách nhau bằng dấu cách)
set -euo pipefail
: "${SOURCE_ACR:?}" "${TARGET_ACR:?}" "${IMAGE_NAME:?}" "${IMAGE_PATHS:?}"

repository="easymlops/$IMAGE_NAME"
read -ra paths <<< "$IMAGE_PATHS"

digest_of() { az acr repository show --name "$1" --image "$2" --query digest -o tsv; }

if ! tags=$(az acr repository show-tags --name "$SOURCE_ACR" --repository "$repository" \
  --orderby time_desc -o tsv); then
  echo "::error::Không đọc được danh sách tag của $SOURCE_ACR/$repository"
  exit 1
fi

tag=""
while IFS= read -r candidate; do
  [[ "$candidate" =~ ^[0-9a-f]{40}$ ]] || continue
  git cat-file -e "$candidate^{commit}" 2>/dev/null || continue
  if git diff --quiet "$candidate" HEAD -- "${paths[@]}"; then
    tag="$candidate"
    break
  fi
done <<< "$tags"

if [[ -z "$tag" ]]; then
  echo "::error::$SOURCE_ACR/$repository không có image nào được build từ đúng nội dung hiện tại của: $IMAGE_PATHS. Build (hoặc promote) ở môi trường trước rồi chạy lại."
  exit 1
fi

reference="$repository:$tag"
source_digest=$(digest_of "$SOURCE_ACR" "$reference")
if [[ ! "$source_digest" =~ ^sha256:[a-f0-9]{64}$ ]]; then
  echo "::error::Digest nguồn không hợp lệ: $source_digest"
  exit 1
fi

echo "Promote $reference ($source_digest)"
az acr import --name "$TARGET_ACR" \
  --source "$SOURCE_ACR.azurecr.io/$repository@$source_digest" \
  --image "$reference" \
  --force

target_digest=$(digest_of "$TARGET_ACR" "$reference")
if [[ "$target_digest" != "$source_digest" ]]; then
  echo "::error::Digest không khớp sau promote. Nguồn=$source_digest Đích=$target_digest"
  exit 1
fi

echo "Đã xác minh: $reference -> $target_digest"
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  echo "- \`$IMAGE_NAME\`: đặt tag \`$tag\` trong GitOps (\`$target_digest\`)" >> "$GITHUB_STEP_SUMMARY"
fi
