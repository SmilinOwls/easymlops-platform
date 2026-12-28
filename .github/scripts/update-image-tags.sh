#!/usr/bin/env bash
# Cập nhật tag image của môi trường student trong GitOps khi image đang khai báo cũ hơn source tại HEAD.
# Image có input không đổi so với tag hiện tại được giữ nguyên.
# Biến bắt buộc: ACR_NAME, SUMMARY_FILE (nhận bảng markdown các thay đổi; rỗng nếu không có gì đổi)
set -euo pipefail
: "${ACR_NAME:?}" "${SUMMARY_FILE:?}"
cd "$(dirname "$0")/../.."
: > "$SUMMARY_FILE"

while IFS=$'\t' read -r image paths file; do
  read -ra path_list <<< "$paths"

  # Mỗi file khai báo đúng một tag SHA: "newTag: <sha>", "tag: <sha>" hoặc "<image>:<sha>"
  pattern="(newTag: |tag: |/$image:)[0-9a-f]{40}"
  matches=$(grep -oE "$pattern" "$file" || true)
  if [[ $(grep -c . <<< "$matches") -ne 1 ]]; then
    echo "::error file=$file::Cần đúng một tag SHA cho image $image"
    exit 1
  fi
  current="${matches: -40}"

  if git cat-file -e "$current^{commit}" 2>/dev/null \
    && git diff --quiet "$current" HEAD -- "${path_list[@]}"; then
    echo "$image: ${current:0:7} đã khớp source"
    continue
  fi

  rc=0
  latest=$(.github/scripts/resolve-image-tag.sh "$ACR_NAME" "$image" "${path_list[@]}" < /dev/null) || rc=$?
  if [[ $rc -eq 2 ]]; then
    echo "::warning::$image: tag ${current:0:7} đã cũ nhưng ACR chưa có image build từ source hiện tại. Chạy workflow images cho $image."
    continue
  elif [[ $rc -ne 0 ]]; then
    echo "::error::$image: không đọc được tag từ ACR"
    exit 1
  fi

  sed -i "s/$current/$latest/" "$file"
  echo "$image: ${current:0:7} -> ${latest:0:7}"
  echo "| \`$image\` | $current | $latest |" >> "$SUMMARY_FILE"
done < <(jq -r '.[] | select(.gitops) | [.image, .paths, .gitops] | @tsv' .github/images.json)
