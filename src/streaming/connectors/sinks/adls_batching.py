"""Logic thuần (không import pyflink/azure) để ghi JSON Lines lên ADLS Gen2.

Layout đường dẫn tương thích kiểu Hive mà S3 sink trước đây tạo ra:
    year=YYYY/month=MM/day=dd/hour=HH/part-<subtask>-<key>-<first_ts_us>.jsonl
Tên file được suy ra từ thời điểm bản ghi đầu tiên của batch, nên khi Flink restore state
và ghi lại cùng batch, file bị ghi đè đúng tên (không sinh file trùng).
"""
import json
import zlib
from datetime import datetime, timezone
from typing import Any, Iterable, Optional, Protocol


def shard_of(value: str, shards: int) -> int:
    """Chọn key ổn định cho key_by (crc32), không cần parse JSON."""
    return zlib.crc32(value.encode("utf-8")) % shards


def partition_path(ts_us: int) -> str:
    dt = datetime.fromtimestamp(ts_us / 1_000_000, tz=timezone.utc)
    return f"year={dt:%Y}/month={dt:%m}/day={dt:%d}/hour={dt:%H}"


def file_path(ts_us: int, subtask: int, key: int) -> str:
    return f"{partition_path(ts_us)}/part-{subtask:03d}-{key:03d}-{ts_us}.jsonl"


def to_jsonl_line(raw: str, strip_schema: bool = True) -> Optional[str]:
    """Chuẩn hoá 1 record thành 1 dòng JSON. Trả None nếu không parse được.

    strip_schema=True bỏ khối "schema" nhúng trong mỗi message (chiếm phần lớn dung lượng);
    DAG downstream chỉ đọc "payload" nên không bị ảnh hưởng.
    """
    try:
        obj: Any = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(obj, dict):
        return None
    if strip_schema:
        obj.pop("schema", None)
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


class _FileClient(Protocol):
    def upload_data(self, data: bytes, overwrite: bool = ...) -> Any: ...


class _FileSystemClient(Protocol):
    def get_file_client(self, file_path: str) -> _FileClient: ...


class AdlsBatchWriter:
    def __init__(self, filesystem: _FileSystemClient):
        self._fs = filesystem

    def write(self, lines: Iterable[str], first_ts_us: int, subtask: int, key: int) -> str:
        data = ("\n".join(lines) + "\n").encode("utf-8")
        path = file_path(first_ts_us, subtask, key)
        self._fs.get_file_client(path).upload_data(data, overwrite=True)
        return path
