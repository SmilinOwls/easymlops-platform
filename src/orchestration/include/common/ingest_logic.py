"""Logic thuần (không import airflow) của bước ingest, để test được độc lập."""
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Protocol, Set, Tuple

CHECKPOINT_NAME = "_checkpoint.json"


class ObjectStore(Protocol):
    def check(self) -> None: ...
    def list_keys(self, prefix: str) -> Set[str]: ...
    def read_bytes(self, key: str) -> bytes: ...
    def read_text(self, key: str) -> Optional[str]: ...
    def write_text(self, key: str, text: str) -> None: ...


def parse_records(text: str) -> List[Dict[str, Any]]:
    """Hỗ trợ JSON object đơn (S3 sink cũ), JSON array và JSON Lines (Flink ADLS sink)."""
    text = text.strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        return [r for r in data if isinstance(r, dict)]
    out = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            obj = json.loads(line)
            if isinstance(obj, dict):
                out.append(obj)
    return out


def checkpoint_key(prefix: str) -> str:
    return f"{prefix}/{CHECKPOINT_NAME}"


def load_checkpoint(store: ObjectStore, prefix: str) -> Set[str]:
    raw = store.read_text(checkpoint_key(prefix))
    if not raw:
        return set()
    return set(json.loads(raw).get("processed_keys", []))


def save_checkpoint(store: ObjectStore, prefix: str, keys: Set[str]) -> None:
    store.write_text(
        checkpoint_key(prefix), json.dumps({"processed_keys": sorted(keys)})
    )


def read_one(store: ObjectStore, key: str) -> Tuple[str, List[Dict], int]:
    raw = store.read_bytes(key)
    return key, parse_records(raw.decode("utf-8")), len(raw)


def read_files(
    store: ObjectStore,
    keys: List[str],
    max_records: int,
    max_workers: int = 8,
    chunk_size: int = 1000,
) -> Dict[str, Any]:
    """Đọc song song theo từng chunk, dừng khi đạt max_records (phần còn lại để lần chạy sau)."""
    records: List[Dict] = []
    done: List[str] = []
    errors: List[str] = []
    total_bytes = 0
    truncated = False
    for i in range(0, len(keys), chunk_size):
        if len(records) >= max_records:
            truncated = True
            break
        chunk = keys[i : i + chunk_size]
        with ThreadPoolExecutor(max_workers=min(max_workers, len(chunk))) as ex:
            futures = {ex.submit(read_one, store, k): k for k in chunk}
            for fut in as_completed(futures):
                key = futures[fut]
                try:
                    _, recs, nbytes = fut.result()
                except Exception as e:  # file hỏng không được làm hỏng cả lần chạy
                    errors.append(f"{key}: {e}")
                    continue
                records.extend(recs)
                done.append(key)
                total_bytes += nbytes
    return {
        "records": records,
        "processed_keys": sorted(done),
        "errors": errors,
        "bytes": total_bytes,
        "truncated": truncated,
    }
