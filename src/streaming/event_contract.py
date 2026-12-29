"""Hợp đồng dữ liệu của sự kiện hành vi, do phía tiêu thụ (Flink) sở hữu.

Khối "schema" nằm trong message do producer tự khai nên không thể dùng làm căn cứ duy nhất:
gửi schema rỗng thì mọi payload đều "hợp lệ". Logic thuần, không import pyflink.
Đổi kiểu hoặc thêm trường bắt buộc: sửa cả src/producer/avro_schemas/ecommerce_events.avsc (có test đối chiếu).
"""
import math
from datetime import datetime
from typing import Any, Optional

EVENT_TYPES = ("view", "cart", "purchase", "remove_from_cart")
_TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S UTC",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S%z",
    "%Y-%m-%d %H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%fZ",
)


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_text(v: Any) -> bool:
    return isinstance(v, str) and v.strip() != ""


def _is_time(v: Any) -> bool:
    if _is_int(v):  # Debezium MicroTimestamp/Timestamp
        return v >= 0
    if not isinstance(v, str):
        return False
    for fmt in _TIME_FORMATS:
        try:
            datetime.strptime(v, fmt)
            return True
        except ValueError:
            continue
    return False


def _is_price(v: Any) -> bool:
    return (_is_int(v) or isinstance(v, float)) and math.isfinite(v) and v > 0


REQUIRED = {
    "event_time": (_is_time, "must be a valid timestamp"),
    "event_type": (lambda v: isinstance(v, str) and v in EVENT_TYPES, f"should be one of: {', '.join(EVENT_TYPES)}"),
    "product_id": (lambda v: _is_int(v) and v > 0, "must be a positive integer"),
    "category_id": (lambda v: _is_int(v) or _is_text(v), "must be an integer or string"),
    "price": (_is_price, "should be a number greater than 0"),
    "user_id": (lambda v: _is_int(v) and v > 0, "must be a positive integer"),
    "user_session": (_is_text, "must be a non-empty string"),
}
OPTIONAL_TEXT = ("category_code", "brand")


def contract_error(payload: Any) -> Optional[str]:
    """Trả về mô tả lỗi đầu tiên, hoặc None nếu payload đúng hợp đồng."""
    if not isinstance(payload, dict):
        return "Payload must be an object"
    for name, (check, message) in REQUIRED.items():
        if payload.get(name) is None:
            return f"Field {name} is required"
        if not check(payload[name]):
            return f"Field {name} {message}"
    for name in OPTIONAL_TEXT:
        value = payload.get(name)
        if value is not None and not isinstance(value, str):
            return f"Field {name} must be a string or null"
    return None
