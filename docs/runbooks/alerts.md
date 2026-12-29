# Xử lý alert

Mỗi alert trong `platform-alerts.yaml` có một mục cùng tên ở đây; CI báo lỗi nếu thiếu. Alert có sẵn của `kube-prometheus-stack` (`Kube*`, `Node*`, `Prometheus*`) xem tại [runbooks.prometheus-operator.dev](https://runbooks.prometheus-operator.dev).

Bước đầu cho mọi alert:

```bash
kubectl get pods -A | grep -vE "Running|Completed"
kubectl top nodes
kubectl -n argocd get applications
```

Nếu sự cố bắt đầu ngay sau một lần merge, xem [rollback.md](rollback.md) trước.

## PlatformDeploymentUnavailable

**Ảnh hưởng:** tùy ứng dụng trong tin nhắn. `mlflow` hoặc `feature-retrieval` hỏng làm API dự đoán lỗi.

```bash
NS=mlflow APP=mlflow   # lấy từ tin nhắn
kubectl -n $NS describe deploy/$APP
kubectl -n $NS get events --sort-by=.lastTimestamp | tail -20
kubectl -n $NS logs deploy/$APP --all-containers --tail=50
```

- `FailedMount` hoặc lỗi Key Vault, gồm cả `kv-sync`: secret bị thiếu hoặc mất quyền. Kiểm tra secret trong Key Vault, `local.workloads` trong `infra/terraform/stack/main.tf`, rồi [restore-azure.md](restore-azure.md).
- Lỗi kết nối PostgreSQL: server student có thể đang bị tắt.

```bash
az postgres flexible-server show -g rg-easymlops-student -n psql-easymlops-student --query state -o tsv
```

```bash
az postgres flexible-server start -g rg-easymlops-student -n psql-easymlops-student
```

- `ImagePullBackOff`: tag không còn trong ACR. Build lại bằng workflow `images` hoặc rollback.
- `Pending`: xem [AirflowPodPending](#airflowpodpending).
- **Redis vừa restart** thì online store trống (sẽ báo [ServingFeaturesMissing](#servingfeaturesmissing) khi có traffic). Nạp lại:

```bash
kubectl -n feast rollout restart deploy/feast-ingest
```

## PlatformContainerOOMKilled

**Ảnh hưởng:** container đã restart; Redis hoặc Flink restart còn làm mất dữ liệu đang giữ trong RAM.

```bash
NS=ray POD=<pod>   # lấy từ tin nhắn
kubectl -n $NS top pod $POD --containers
kubectl -n $NS logs $POD --previous --tail=50
kubectl describe node -l pool=data | grep -A8 'Allocated resources'
```

- Xảy ra một lần khi training: giảm dữ liệu (`AIRFLOW_VAR_TRAINING_ROW_LIMIT`) trước khi tăng limit.
- Lặp lại: tăng memory limit qua PR, chỉ khi node còn chỗ. Node 8 GiB nên thường phải tạm dừng workload khác.
- Nếu là Redis, restart `feast-ingest` như mục trên.

## KafkaBrokerNotReady

**Ảnh hưởng:** chỉ có một broker, nên toàn bộ streaming dừng. API dự đoán vẫn chạy với feature cũ.

```bash
kubectl -n kafka get kafka,pods,pvc
kubectl -n kafka describe pod -l strimzi.io/cluster=tracking,strimzi.io/kind=Kafka
kubectl -n kafka logs tracking-dual-0 --tail=50
```

- `Pending`: node `data` hết tài nguyên, hoặc ổ đĩa đang gắn ở node khác. Dừng tạm workload `ray` hoặc `serving` qua Git.
- `No space left on device`: ổ 20 GiB đầy. Tăng `size` của `KafkaNodePool` qua PR; đừng xóa PVC.
- Pod treo: `kubectl -n kafka delete pod tracking-dual-0` an toàn, dữ liệu nằm trên PVC.

**Sau khi broker trở lại,** kiểm tra Flink và `feast-ingest` đã kết nối lại chưa. `feast-ingest` đọc tiếp từ vị trí đã ghi. Flink trên student đọc từ `latest` khi khởi động lại, nên có thể bỏ qua sự kiện đến trong lúc dừng; phát lại bằng producer nếu cần.

## FlinkTaskManagerMissing

**Ảnh hưởng:** JobManager chạy nhưng không có gì xử lý sự kiện; data lake không có dữ liệu mới.

```bash
kubectl -n flink get pods -o wide
kubectl -n flink get events --sort-by=.lastTimestamp | tail -20
kubectl -n flink logs deploy/schema-validation --tail=80
```

- TaskManager `Pending`: node `data` thiếu CPU hoặc RAM. Dừng tạm `ray` hoặc `serving` qua Git.
- Không có pod TaskManager: job đã lỗi, đọc exception trong log JobManager. Thường gặp: Kafka chưa sẵn sàng hoặc thiếu quyền ghi ADLS.
- Kafka và ADLS đã ổn mà job vẫn dừng: xem [FlinkJobManagerUnavailable](#flinkjobmanagerunavailable) để khởi động lại.

## FlinkJobManagerUnavailable

**Ảnh hưởng:** schema validation dừng hoàn toàn.

```bash
kubectl -n flink describe flinkdeployment schema-validation | tail -30
kubectl -n flink-operator logs deploy/flink-kubernetes-operator --tail=50
```

Khởi động lại job. Job không có checkpoint: **mất batch đang đệm và bỏ qua sự kiện đến trong lúc dừng.**

```bash
kubectl -n flink rollout restart deploy/schema-validation
```

## AirflowTaskPodFailed

**Ảnh hưởng:** một lần chạy task lỗi. `data_pipeline` retry tối đa 3 lần nên có thể đã tự khỏi.

```bash
kubectl -n airflow get pods --field-selector=status.phase=Failed --sort-by=.metadata.creationTimestamp
kubectl -n airflow logs <pod> --tail=80
kubectl -n airflow exec deploy/airflow-scheduler -c scheduler -- airflow dags list-runs -d data_pipeline -o plain
```

- Lần chạy cuối thành công: không cần làm gì.
- Không có dữ liệu cho giờ đó: Flink không ghi xuống ADLS trong giờ đó, kiểm tra Flink trước.
- Lỗi kết nối Ray khi training: kiểm tra `kubectl -n ray get pods`.
- Sửa xong thì vào Airflow UI, chọn task lỗi → *Clear* để chạy lại.

## AirflowPodPending

**Ảnh hưởng:** task không khởi động được; các lần chạy sau dồn lại.

```bash
kubectl -n airflow describe pod <pod> | tail -15
kubectl describe nodes | grep -A8 'Allocated resources'
```

- `Insufficient cpu/memory`: requests đã đầy, không phải máy đang bận. Dừng tạm workload theo pha qua Git, hoặc chờ autoscaler thêm node cho pool `apps` (tối đa 2).
- `FailedMount`: log Airflow dùng Azure Files, kiểm tra PVC trong namespace `airflow`.
- `untolerated taint`: thiếu toleration hoặc nodeSelector sai.

## ServingHeadNotReady

**Ảnh hưởng:** API dự đoán ngừng phục vụ.

```bash
kubectl -n serving get rayservice,raycluster,pods
kubectl -n serving describe rayservice serving | tail -30
kubectl -n serving logs -l ray.io/node-type=head --all-containers --tail=80
```

- `Pending`: node `data` hết chỗ. Hai RayCluster cùng tồn tại nghĩa là KubeRay đang nâng cấp và bản mới không đủ tài nguyên; rollback thay đổi vừa merge.
- Pod chạy nhưng không Ready: xem mục tiếp theo.

## ServingApplicationUnhealthy

**Ảnh hưởng:** API trả lỗi hoặc không khởi động được.

```bash
kubectl -n serving exec $(kubectl -n serving get pod -l ray.io/node-type=head -o name | head -1) -- serve status
kubectl -n mlflow get pods
kubectl -n feast get pods
```

- Không nạp được model: kiểm tra MLflow và alias `current`, đổi về version cũ theo [rollback.md](rollback.md#model-lỗi).
- Không gọi được Feast: xử lý `feature-retrieval` trước.

## ServingHighErrorRate

**Ảnh hưởng:** hơn 5% request lỗi, gồm cả 4xx.

```bash
kubectl -n serving logs -l ray.io/node-type=head --all-containers --tail=200 | grep -iE "error|exception" | tail -20
kubectl -n feast logs deploy/feature-retrieval --tail=50
```

- `Failed to get features`: Feast hoặc Redis lỗi. Redis vừa restart thì restart `feast-ingest`.
- Phần lớn là 422: client gửi sai schema, không phải lỗi hệ thống.
- `Prediction failed`: model lỗi, chi tiết trong log. Bắt đầu sau khi có model mới: [đổi alias về version cũ](rollback.md#model-lỗi).

## ServingFeaturesMissing

**Ảnh hưởng:** API vẫn trả 200, nhưng hơn nửa số dự đoán dùng giá trị mặc định thay cho feature thật.

```bash
kubectl -n feast get pods
kubectl -n feast exec deploy/redis -- sh -c 'redis-cli -a "$REDIS_PASSWORD" --no-auth-warning dbsize'
kubectl -n feast logs deploy/feast-ingest --tail=50
```

- `dbsize` bằng 0 hoặc rất nhỏ: Redis đã restart. Chạy `kubectl -n feast rollout restart deploy/feast-ingest` để nạp lại từ PostgreSQL.
- `feast-ingest` khởi động lại liên tục: đọc lỗi trong log, thường do PostgreSQL. Dữ liệu không mất nếu sửa trong thời gian lưu của topic (24 giờ).
- Log có `Waiting for feast apply`: Job `feast-apply` của phiên bản này chưa chạy xong. Kiểm tra `kubectl -n feast logs job/feast-apply`.
- Bắt đầu sau khi đổi định nghĩa feature: Feast không ghi đè dòng có cùng thời gian sự kiện, nên cặp cũ trong Redis thiếu feature mới. Restart Redis rồi restart `feast-ingest`:

```bash
kubectl -n feast rollout restart deploy/redis
kubectl -n feast rollout status deploy/redis
kubectl -n feast rollout restart deploy/feast-ingest
```

- Redis có dữ liệu: request hỏi cặp user/product chưa từng có sự kiện. Đây không phải lỗi hệ thống.

## ServingHighLatency

**Ảnh hưởng:** p95 trên 2 giây; client có thể timeout.

```bash
kubectl top nodes
kubectl -n serving top pods --containers
kubectl -n feast top pods
```

- Node `data` gần 100% CPU: thường do training chạy cùng lúc. Chờ xong hoặc dừng DAG training.
- Node còn rảnh: chậm ở Feast hoặc Redis, kiểm tra log `feature-retrieval`.
- Node dòng B hết CPU credit sẽ bị bóp hiệu năng dù pod không đổi; xem metric *CPU Credits Remaining* của VMSS trên Azure Portal.
