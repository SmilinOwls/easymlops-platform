# Rollback

## Bản deploy lỗi

Rollback bằng `git revert`, không dùng `argocd app rollback` hoặc `kubectl rollout undo`: Argo CD sẽ sync lại bản lỗi.

1. Tìm thay đổi gần nhất của ứng dụng (ví dụ Feast):

```bash
git switch main && git pull
git log --oneline -5 -- gitops/apps/feast gitops/values
```

2. Revert commit đổi tag hoặc cấu hình, mở PR và merge:

```bash
git switch -c revert-feast
git revert <commit>
git push -u origin revert-feast
```

Commit là merge commit thì thêm `-m 1`.

3. Theo dõi. Argo CD kiểm tra Git khoảng 3 phút một lần; để sync ngay:

```bash
kubectl -n argocd annotate application feast-student argocd.argoproj.io/refresh=normal --overwrite
kubectl -n argocd get application feast-student -w
```

4. **Revert cả mã nguồn gây lỗi.** Nếu chỉ revert tag, lần `images` chạy tiếp theo sẽ khiến `update-image-tags` mở PR đưa bản lỗi trở lại. Đừng merge PR đó.

5. **Riêng `ray` (cluster train):** KubeRay không tạo lại pod khi image hoặc spec đổi. Sau khi sync và khi không có lượt train nào đang chạy, xóa pod head để nhận bản mới:

```bash
kubectl -n ray delete pod -l ray.io/node-type=head
```

Giá trị trong ConfigMap `ray-config` thì không cần: lượt train sau tự đọc.

Image cũ vẫn phải còn trong ACR:

```bash
az acr repository show-tags -n easymlopsstudent8v9tw --repository easymlops/feast --orderby time_desc -o tsv | head
```

## Model lỗi

Không cần deploy. Serving chỉ kiểm tra alias `current` **khi có request**, cách nhau ít nhất 60 giây. Không có traffic thì model không đổi.

Xem các version và ghi lại version đang giữ alias:

```bash
kubectl -n mlflow exec -i deploy/mlflow -- python - < docs/runbooks/model-alias.py
```

Chọn version cũ, ví dụ `3`:

```bash
kubectl -n mlflow exec -i deploy/mlflow -- python - 3 < docs/runbooks/model-alias.py
```

Chờ hơn 60 giây, gửi hai request cách nhau vài giây, rồi xác nhận log có `Loaded purchase_prediction_model v3`:

```bash
kubectl -n serving port-forward svc/serving-serve-svc 8000   # gửi request tại http://localhost:8000/docs
```

```bash
kubectl -n serving exec $(kubectl -n serving get pod -l ray.io/node-type=head -o name | head -1) -- \
  sh -c 'grep -rhE "Loaded .* v[0-9]+|Alias|reload check failed" /tmp/ray/session_latest/logs | tail -5'
```

`reload check failed` nghĩa là không nạp được version mới và serving vẫn giữ version cũ: kiểm tra MLflow.

`training_pipeline` chạy hằng tuần sẽ gán lại alias nếu model mới tốt hơn model đang giữ alias. Lý do nằm trong tag `promotion_reason`. Tạm dừng DAG khi đang điều tra:

```bash
kubectl -n airflow exec deploy/airflow-scheduler -c scheduler -- airflow dags pause training_pipeline
```

## Terraform

Revert commit trong `infra/**` qua PR, **đọc plan** rồi mới duyệt apply. Dừng lại nếu plan có `destroy` hoặc `must be replaced` trên PostgreSQL, storage, Key Vault hoặc AKS: revert code không trả lại dữ liệu đã bị xóa.
