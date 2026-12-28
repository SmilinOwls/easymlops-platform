# Khôi phục PostgreSQL

Azure tạo một **server mới** tại thời điểm chọn. Runbook này chép từng database từ server đó về server gốc, nên Terraform, DNS và mật khẩu không phải đổi. Server mới tính phí đến khi bị xóa.

Áp dụng khi server gốc còn chạy nhưng dữ liệu bị xóa hoặc hỏng. Nếu **server gốc đã bị xóa**, không chạy `terraform apply` để tạo lại; xem [hướng dẫn khôi phục server đã xóa của Azure](https://learn.microsoft.com/azure/postgresql/flexible-server/how-to-restore-dropped-server) ngay vì thời hạn chỉ vài ngày.

## 1. Tạo server tại thời điểm trước sự cố

Đổi `RESTORE_TIME` (giờ **UTC**, trong 7 ngày gần nhất):

```bash
RG=rg-easymlops-student
SRC=psql-easymlops-student
NEW=psql-easymlops-restore
RESTORE_TIME="2026-01-31T08:30:00Z"
az postgres flexible-server show -g $RG -n $SRC --query "{state:state, earliest:backup.earliestRestoreDate}"
```

```bash
az postgres flexible-server restore -g $RG -n $NEW --source-server $SRC --restore-time "$RESTORE_TIME" --yes
NEW_HOST=$NEW.postgres.database.azure.com
```

Server mới dùng cùng subnet, private DNS và mật khẩu với server gốc.

## 2. Mở pod công cụ và xem dữ liệu

```bash
kubectl apply -f docs/runbooks/db-toolbox.yaml
kubectl -n db-bootstrap wait --for=condition=Ready pod/db-toolbox --timeout=180s
kubectl -n db-bootstrap exec -i db-toolbox -- sh -s -- count $NEW_HOST mlflow < docs/runbooks/restore-db.sh
```

Dữ liệu chưa đúng thì xóa server mới và chọn thời điểm khác. Chưa có gì thay đổi ở server gốc.

## 3. Dừng ứng dụng dùng database

| Database | Ứng dụng cần dừng |
|---|---|
| `mlflow` | `mlflow/mlflow` |
| `airflow` | `airflow/airflow-scheduler`, `airflow/airflow-webserver` và pod task |
| `dwh` | như `airflow`, thêm `feast/feast-ingest`, `feast/feature-retrieval` |
| `feast_registry` | `feast/feast-ingest`, `feast/feature-retrieval` |

Dừng Argo CD trước, nếu không nó sẽ bật lại ứng dụng:

```bash
kubectl -n argocd scale statefulset argocd-application-controller --replicas=0
kubectl -n mlflow scale deploy mlflow --replicas=0
```

## 4. Khôi phục

**Ghi đè** database trên server gốc:

```bash
kubectl -n db-bootstrap exec -i db-toolbox -- sh -s -- restore $NEW_HOST mlflow < docs/runbooks/restore-db.sh
```

Script từ chối chạy nếu còn ứng dụng kết nối, lưu bản hiện tại vào `/work/*-before-*.dump`, khôi phục trong một transaction rồi so số dòng. Exit khác 0 thì đọc thông báo trước khi thử lại.

Giữ lại bản trước khi khôi phục nếu còn cần, vì xóa pod là mất:

```bash
kubectl -n db-bootstrap exec db-toolbox -- sh -c 'ls -lh /work'
```

```bash
kubectl -n db-bootstrap cp db-toolbox:/work/<file>.dump ./<file>.dump
```

## 5. Bật lại

```bash
kubectl -n mlflow scale deploy mlflow --replicas=1
kubectl -n argocd scale statefulset argocd-application-controller --replicas=1
kubectl -n argocd get applications
```

Bật lại **mọi** ứng dụng đã dừng ở bước 3. Nếu khôi phục `dwh`, restart `feast-ingest` để nạp lại Redis. Khôi phục `mlflow` về quá khứ thì kiểm tra alias `current` theo [rollback.md](rollback.md).

## 6. Dọn dẹp

Chỉ làm khi ứng dụng đã chạy đúng. Kiểm tra kỹ tên server là `...-restore`:

```bash
kubectl -n db-bootstrap delete pod db-toolbox
```

```bash
az postgres flexible-server delete -g rg-easymlops-student -n psql-easymlops-restore
```
