"""Render feature_store.yaml từ template + biến môi trường (secret không nằm trong git/ConfigMap).

Dùng `$VAR` hoặc `${VAR}`; `$$` để ghi dấu `$`. Thiếu biến => thoát mã 2 và liệt kê tên biến thiếu.
"""
import argparse
import os
import re
import sys
from string import Template
from typing import Mapping, Set

_PLACEHOLDER = re.compile(r"\$(?:\{(\w+)\}|(\w+))")


def required_vars(text: str) -> Set[str]:
    text = text.replace("$$", "")
    return {a or b for a, b in _PLACEHOLDER.findall(text)}


def render(text: str, env: Mapping[str, str]) -> str:
    missing = sorted(v for v in required_vars(text) if not env.get(v))
    if missing:
        raise KeyError(", ".join(missing))
    return Template(text).substitute(env)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--template", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    try:
        rendered = render(open(args.template).read(), os.environ)
    except KeyError as e:
        print(f"render_config: thiếu biến môi trường: {e.args[0]}", file=sys.stderr)
        return 2
    fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)  # chứa mật khẩu
    with os.fdopen(fd, "w") as f:
        f.write(rendered)
    print(f"render_config: đã ghi {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
