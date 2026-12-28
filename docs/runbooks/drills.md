# Diễn tập sự cố

Mục đích là chứng minh runbook dùng được và có số đo thật. Chỉ chạy trên student, khi không có việc nào khác đang chạy. Sửa runbook ngay khi có bước sai.

| # | Kịch bản | Cách tạo | Đạt khi |
|---|---|---|---|
| 1 | Model xấu | Đổi alias `current` sang version khác | API dùng lại version cũ sau khi rollback |
| 2 | Redis mất dữ liệu | `kubectl -n feast delete pod` của Redis | API trả đủ feature sau khi restart `feast-ingest` |
| 3 | Kafka không khởi động được | `kubectl cordon` node `data`, rồi xóa pod `tracking-dual-0`; `uncordon` để kết thúc | Telegram báo `KafkaBrokerNotReady`, sau đó báo hết |
| 4 | Bản deploy lỗi | Merge PR đặt tag image không tồn tại cho `mlflow` | Khôi phục bằng `git revert` |
| 5 | Mất dữ liệu PostgreSQL | Ghi lại số dòng, làm bước 1–2 và 6 của [restore-postgres.md](restore-postgres.md) | Số dòng ở server mới đúng với thời điểm đã chọn |

Kịch bản 5 không ghi đè server gốc. Làm đủ cả bước 3–5 với database `mlflow` khi đã quen.

## Kết quả

Phát hiện = từ lúc tạo sự cố đến lúc có tin Telegram. Khôi phục = đến lúc dịch vụ chạy đúng.

| Ngày | Kịch bản | Phát hiện | Khôi phục | Dữ liệu mất | Vướng mắc, thay đổi sau đó |
|---|---|---|---|---|---|
| 2026-12-28 | 1. Model xấu | Không có alert cho chất lượng model | Đạt, chưa ghi thời gian | Không | Serving chỉ đổi model khi có request; đã bổ sung vào [rollback.md](rollback.md#model-lỗi) |
