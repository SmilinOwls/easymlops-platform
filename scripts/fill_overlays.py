#!/usr/bin/env python3
"""Điền placeholder CHANGE_ME_* trong overlay/values của MỘT môi trường từ `terraform output -json`.

  cd infra/terraform/stack && terraform output -json > /tmp/tf.json
  python scripts/fill_overlays.py --env student --outputs /tmp/tf.json --tag <git-sha>
  git diff   # rà soát rồi commit

Chỉ sửa: gitops/apps/*/overlays/<env>/** và gitops/values/*/<env>.yaml. Token không nhận ra được giữ nguyên
và liệt kê (exit 1) để không bỏ sót.
"""
import argparse
import glob
import json
import os
import re
import sys

TOKEN = re.compile(r"CHANGE_ME[A-Z0-9_]*")


def token_map(outputs: dict, tag: str = "") -> dict:
    """outputs: dict dạng `terraform output -json` ({"name": {"value": ...}}) hoặc đã bóc value."""
    def val(k):
        v = outputs.get(k)
        return v["value"] if isinstance(v, dict) and "value" in v else v

    m = {
        "CHANGE_ME_KV": val("key_vault_name"),
        "CHANGE_ME_TENANT": val("tenant_id"),
        "CHANGE_ME_ACR": val("acr_login_server"),
        "CHANGE_ME_STORAGE": val("storage_account"),
        "CHANGE_ME_PG_HOST": val("postgres_fqdn"),
    }
    for name, cid in (val("workload_client_ids") or {}).items():
        up = name.upper().replace("-", "_")
        m[f"CHANGE_ME_CLIENT_{up}"] = cid        # token mới: CHANGE_ME_CLIENT_<WORKLOAD>
        m[f"CHANGE_ME_{up}_CLIENT_ID"] = cid     # token cũ ở overlay Flink: CHANGE_ME_FLINK_CLIENT_ID
    if tag:
        m["CHANGE_ME_IMAGE_TAG"] = tag
    return {k: v for k, v in m.items() if v}


def target_files(root: str, env: str):
    pats = [
        os.path.join(root, "gitops/apps/*/overlays", env, "**/*.yaml"),
        os.path.join(root, "gitops/values/*", f"{env}.yaml"),
    ]
    out = []
    for p in pats:
        out += glob.glob(p, recursive=True)
    return sorted(set(out))


def fill_text(text: str, mapping: dict):
    left = []

    def sub(m):
        t = m.group(0)
        if t in mapping:
            return mapping[t]
        left.append(t)
        return t

    return TOKEN.sub(sub, text), left


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", required=True)
    ap.add_argument("--outputs", required=True, help="file JSON từ `terraform output -json`")
    ap.add_argument("--tag", default="", help="tag image (git SHA) cho CHANGE_ME_IMAGE_TAG")
    ap.add_argument("--root", default=".")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    mapping = token_map(json.load(open(args.outputs)), args.tag)
    unresolved = {}
    changed = 0
    for f in target_files(args.root, args.env):
        text = open(f).read()
        new, left = fill_text(text, mapping)
        if left:
            unresolved[f] = sorted(set(left))
        if new != text:
            changed += 1
            if not args.dry_run:
                open(f, "w").write(new)
    print(f"{'(dry-run) ' if args.dry_run else ''}đã cập nhật {changed} file")
    for f, toks in unresolved.items():
        print(f"CHƯA điền được {f}: {', '.join(toks)}", file=sys.stderr)
    return 1 if unresolved else 0


if __name__ == "__main__":
    sys.exit(main())
