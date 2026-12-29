# Runbook (Student / AKS)

| Tình huống | Runbook |
|---|---|
| Nhận alert trên Telegram | [alerts.md](alerts.md) |
| Bản deploy hoặc model mới gây lỗi | [rollback.md](rollback.md) |
| Mất hoặc hỏng dữ liệu PostgreSQL, secret, file trên ADLS | [restore-postgres.md](restore-postgres.md), [restore-azure.md](restore-azure.md) |
| Tập xử lý sự cố, ghi thời gian khôi phục | [drills.md](drills.md) |

## Trước khi bắt đầu

```bash
az login
az aks get-credentials -g rg-easymlops-student -n aks-easymlops-student --admin
kubectl get nodes
```

`kubectl` bị timeout thường do IP của bạn đã đổi: cập nhật `api_authorized_ips` trong `infra/terraform/stack/envs/student.tfvars` rồi apply.

Các lệnh dùng `bash`, chạy từ thư mục gốc repository.

## Nguyên tắc

1. Ghi lại giờ bắt đầu và triệu chứng trước khi sửa.
2. Khôi phục dịch vụ trước, tìm nguyên nhân sau. Lưu log trước khi xóa pod: `kubectl logs --previous`.
3. Sửa bằng Git. Argo CD tự đưa cluster về đúng `main`, nên thay đổi bằng `kubectl edit` sẽ bị ghi đè.
4. Không xóa PVC, database, `Kafka` hoặc `KafkaNodePool` để "thử lại": `deleteClaim: true` nên xóa Kafka là mất toàn bộ topic.

## Dữ liệu nào khôi phục được

| Dữ liệu | Cơ chế | Giới hạn |
|---|---|---|
| PostgreSQL (Airflow, MLflow, DWH, Feast registry) | Point-in-time restore | 7 ngày, tạo server mới |
| Data lake, artifact MLflow (ADLS) | Soft delete | 14 ngày; ghi đè thì không khôi phục được |
| Secret Key Vault | Soft delete | 30 ngày |
| Redis (online store) | Không backup; `feast-ingest` nạp lại từ DWH khi khởi động | Chỉ có dữ liệu đã vào DWH |
| Feature đang nạp (`feast-ingest`) | Đọc tiếp từ vị trí Kafka đã ghi trong PostgreSQL | Dừng quá 24 giờ thì mất phần quá hạn của topic |
| Kafka | Không backup, một broker | Retention topic 1–3 ngày |
| Flink | Không checkpoint, đọc từ `latest` | Mất sự kiện đến trong lúc job dừng |
| Cấu hình | Git, Terraform | |
