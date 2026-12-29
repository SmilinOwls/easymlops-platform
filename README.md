# EasyMLOps Platform

Dự án cá nhân triển khai hệ thống dự đoán khả năng mua hàng trên Azure Kubernetes Service (AKS). Dự án tập trung vào việc xây dựng hạ tầng, triển khai và vận hành các thành phần data engineering và machine learning trên Kubernetes.

Phát triển từ [Customer Purchase Prediction ML System](https://github.com/bmd1905/Customer-Purchase-Prediction-ML-System) của Minh-Duc Bui. Thay vì chạy toàn bộ dịch vụ bằng Docker Compose, phiên bản này sử dụng Terraform, Azure managed services và Argo CD.

## Kiến trúc

```mermaid
flowchart TD
    P[Producer] --> K[Kafka]
    K --> F[Flink]
    F -->|Validated events| K
    F -->|JSON Lines| ADLS[(ADLS Gen2)]
    K --> S[Spark Streaming]
    S --> PG[(PostgreSQL Feature Store)]
    S --> Redis[(Redis)]
    ADLS --> A[Airflow Data Pipeline]
    A --> DWH[(PostgreSQL DWH)]
    PG --> T[Airflow Training Pipeline]
    T --> R[Ray Tune / Train]
    R --> M[MLflow]
    M --> V[Ray Serve]
    Redis --> Feast[Feast API]
    Feast --> V
    Client --> Traefik --> V
```

| Thành phần | Công nghệ |
|---|---|
| Infrastructure | Terraform, AKS, ACR, VNet, ADLS Gen2, PostgreSQL Flexible Server |
| CI/CD và GitOps | GitHub Actions, Argo CD, ApplicationSet, Helm, Kustomize |
| Streaming | Kafka (Strimzi, KRaft), PyFlink, Spark Structured Streaming |
| Data và ML | Airflow, Feast, Redis, Ray, XGBoost, MLflow |
| Serving | KubeRay, Ray Serve, Traefik |
| Security | Workload Identity, Key Vault CSI, NetworkPolicy, cert-manager, BasicAuth |
| Monitoring | Prometheus, Grafana, Alertmanager (Telegram); SigNoz opt-in |

## Luồng xử lý và kết quả triển khai

Các ảnh dưới đây được lưu trong repository từ quá trình triển khai. Chúng minh họa từng thành phần, không phải kết quả benchmark hoặc bằng chứng về trạng thái hiện tại của cluster.

### 1. Streaming và data lake

Producer phát lại dữ liệu từ bộ [eCommerce Behavior Data](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (Kaggle).

Flink đọc topic `tracking.raw_user_behavior`, kiểm tra schema và phân loại sự kiện vào `tracking.user_behavior.validated` hoặc `tracking.user_behavior.invalid`. Dữ liệu được ghi xuống ADLS Gen2, phân vùng theo giờ xử lý (UTC), không theo `event_time` của sự kiện. Kafka sử dụng Strimzi với KRaft.

![Kafka topics](docs/images/kafka-topics.png)

![ADLS containers](docs/images/adls-containers.png)

![Dữ liệu trên ADLS](docs/images/adls-records.png)

### 2. Data pipeline và feature store

Airflow sử dụng KubernetesExecutor để chạy DAG `data_pipeline`, xử lý dữ liệu qua bronze, silver, gold và nạp vào PostgreSQL (schema `dwh`). Pipeline xử lý theo từng giờ và sử dụng `record_hash` để khử trùng lặp.

Spark Streaming đọc validated events từ Kafka, tính feature và ghi vào PostgreSQL (`feature_store.streaming_features`) và Redis. Feast quản lý offline/online feature store. Khi khởi động, job ingest materialize lại toàn bộ lịch sử từ PostgreSQL sang Redis, sau đó chạy incremental mỗi giờ.

Feature hành vi trong phiên (số sự kiện, đã thêm giỏ chưa, thời gian từ đầu phiên...) được định nghĩa một lần trong [`session_features.sql`](src/feature_stores/sql/session_features.sql). `feast-ingest` và materialize cùng đọc view này để ghi Redis.

![Airflow DAGs](docs/images/airflow-dags.png)

![Data pipeline DAG](docs/images/data-pipeline-dag.png)

![Data warehouse và offline store](docs/images/dwh-offine-store.png)

![Feast streaming job](docs/images/feast-streaming-job.png)

### 3. Training và model registry

DAG `training_pipeline` lấy dữ liệu từ offline store và gửi job tới Ray để tuning và training XGBoost.

- **Dự đoán:** xác suất user mua sản phẩm này trong 30 phút tới. Mỗi dòng huấn luyện là hành vi của phiên tính đến một sự kiện.
- **Đánh giá:** train trên phần dữ liệu cũ, chấm trên 20% mới nhất, cách nhau 30 phút để nhãn không lọt sang tập validation.
- **Đưa vào dùng:** model được đăng ký vào MLflow. Alias `current` chỉ chuyển khi validation có ít nhất 50 mẫu dương, AUC từ 0,6 và PR-AUC cao hơn model đang chạy trên cùng tập đó. Lý do nằm trong tag `promotion_reason` của version.

![Training pipeline](docs/images/training-pipeline-dag.png)

![Ray dashboard](docs/images/ray-dashboard.png)

![Ray jobs](docs/images/ray-jobs-detail.png)

![MLflow UI](docs/images/mlflow-ui.png)

![Model registry](docs/images/ml-models.png)

### 4. Model serving

RayService quản lý ứng dụng Ray Serve. API lấy feature từ Feast, nạp model theo alias `current` trong MLflow và trả về dự đoán qua `POST /predict`. Service kiểm tra alias định kỳ (mặc định 60 giây) và tự nạp version mới.

![Serving Swagger UI](docs/images/serving-pipeline-swagger-ui.png)

Kiểm tra từ máy local:

```bash
kubectl -n serving get rayservice,pods
kubectl -n serving port-forward svc/serving-serve-svc 8000
```

```bash
curl -s http://localhost:8000/healthz
curl -s http://localhost:8000/predict \
  -H 'Content-Type: application/json' \
  -d '[{"user_id":530834332,"product_id":1005073,"user_session":"abc"}]'
```

API vẫn trả dự đoán khi feature bị thiếu. Trường `features_complete` cho biết từng dự đoán có đủ feature hay không; alert `ServingFeaturesMissing` báo khi hơn 50% bị thiếu. Model lỗi thì API trả HTTP 500.

### 5. Monitoring

Prometheus và Grafana được cấu hình qua `kube-prometheus-stack`. Repository có dashboard cho Kubernetes, platform workloads, Kafka, Flink, Airflow, Feast và Ray Serve, cùng PodMonitor cho Ray Serve.

Alertmanager gửi cảnh báo qua Telegram ở profile student; cần tạo Secret trước, xem [hướng dẫn cảnh báo](docs/monitoring/alerting.md).

![Grafana dashboards](docs/images/grafana-dashboards.png)

SigNoz có cấu hình riêng nhưng không bật mặc định ở profile student do ClickHouse và ZooKeeper cần thêm tài nguyên. Việc có dashboard hoặc PodMonitor không đảm bảo mọi scrape target đang healthy.

## Hạ tầng và GitOps

Profile chính là `student` trên Azure for Students, region East Asia.

- AKS Free tier, node pool `apps` (1–2 node) và `data` (1 node), SKU `Standard_B2as_v2` (2 vCPU, 8 GiB RAM/node).
- Pool `data` có taint `workload=data:NoSchedule`.
- PostgreSQL Burstable, không HA; Redis chạy trong cluster.
- ACR Basic, ADLS Gen2 LRS, không sử dụng private endpoint ở profile student.
- Workload Identity và Key Vault CSI cho các workload cần truy cập Azure và secret. Mỗi workload chỉ có quyền đọc các secret của nó (`local.workloads` trong `infra/terraform/stack/main.tf`).
- Traefik là điểm vào HTTP(S), DNS wildcard trỏ đến LoadBalancer; cert-manager cấp chứng chỉ riêng cho từng hostname bằng HTTP-01.
- Ray Dashboard không công khai ra Internet; truy cập bằng `kubectl -n ray port-forward svc/ray-head-svc 8265`.
- BasicAuth bảo vệ các route được cấu hình middleware. Xem [hướng dẫn domain access](docs/networking/domain-access.md).

Argo CD quản lý các ApplicationSet từ `gitops/appsets`, với automated sync, prune và self-heal ở root application. Student theo nhánh `main`; cluster test/prod theo nhánh cùng tên. Cấu hình test/prod chưa có đầy đủ overlay cho các workload ML. `gitops-validate` sẽ báo lỗi trên hai nhánh đó cho đến khi bổ sung đủ.

### CI/CD

| Workflow | Công việc |
|---|---|
| [tests](.github/workflows/tests.yml) | Unit test Python |
| [terraform](.github/workflows/terraform.yml) | Pull request: fmt, validate, plan. Push vào `main`/`test`/`prod` hoặc chạy tay: plan rồi apply đúng file plan đó |
| [images](.github/workflows/images.yml) | `main`: build image, push ACR student theo SHA; `test`/`prod`: promote theo digest image được build từ đúng nội dung hiện tại, giữ nguyên tag |
| [update-image-tags](.github/workflows/update-image-tags.yml) | Sau `images` trên `main`: nếu tag của student cũ hơn source, mở hoặc cập nhật PR `ci/update-image-tags` |
| [gitops-validate](.github/workflows/gitops-validate.yml) | Kustomize build và kubeconform cho mọi overlay; với môi trường đích, chặn overlay thiếu và placeholder `CHANGE_ME`; unit test cho alert rule |

Nhánh `main` tương ứng với môi trường student. Luồng thay đổi: pull request → CI → merge → build image (nếu có thay đổi tương ứng) → CI mở PR cập nhật tag trong GitOps → merge → Argo CD sync. PR này cần bật *Settings → Actions → General → Allow GitHub Actions to create and approve pull requests*. Tag của test/prod vẫn cập nhật thủ công theo kết quả promote.

> **Lưu ý:** push thay đổi `infra/**` vào `main` sẽ tự apply cho student nếu plan có thay đổi. Muốn duyệt trước khi apply, cấu hình required reviewers cho GitHub Environment (job plan dùng chung environment nên cũng sẽ chờ duyệt). File plan chứa secret nên được lưu tạm trong container Terraform state, không dùng GitHub artifact.

## Cấu trúc repository

```text
infra/terraform/     Terraform modules và stack theo môi trường
gitops/
  bootstrap/        Argo CD và root application
  appsets/          ApplicationSet
  values/           Helm values
  apps/             Kustomize base và overlays
  jobs/producer/    Job phát lại dữ liệu
images/             Dockerfiles
src/                Streaming, feature store, DAG, producer, serving
tests/              Unit tests
docs/               Tài liệu và ảnh triển khai
.github/workflows/  CI/CD
```

## Triển khai profile student

Yêu cầu: Azure subscription, quota VM phù hợp, Azure CLI, Terraform >= 1.9, kubectl, Helm, Git và storage account cho Terraform backend.

### 1. Provision infrastructure

```bash
az login
cd infra/terraform/stack
terraform init -backend-config=envs/student.backend.hcl
terraform validate
terraform plan -var-file=envs/student.tfvars \
  -var subscription_id="$(az account show --query id -o tsv)"
```

Kiểm tra plan trước khi apply với cùng bộ biến. Cập nhật backend, subscription, IP được phép truy cập API server và các giá trị riêng của môi trường trước khi triển khai. Không commit Terraform state hoặc secret.

### 2. Build image và cấu hình GitOps

Build image bằng workflow GitHub Actions hoặc ACR build với Dockerfile và build context tương ứng. Cập nhật ACR, image tag, managed identity, Key Vault và storage trong overlay/Helm values từ Terraform output.

### 3. Bootstrap Argo CD

Nếu dùng fork, đổi `repoURL` trong `gitops/bootstrap/root-app-student.yaml` và các file `gitops/appsets/*.yaml` sang repository của bạn. Label `env` trong `cluster-secret.yaml` quyết định overlay được triển khai (mặc định `student`).

Từ thư mục gốc repository:

```bash
az aks get-credentials -g rg-easymlops-student -n aks-easymlops-student --admin
helm repo add argo https://argoproj.github.io/argo-helm
helm repo update
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace \
  -f gitops/bootstrap/argocd-values-student.yaml
kubectl apply -f gitops/bootstrap/cluster-secret.yaml \
  -f gitops/bootstrap/root-app-student.yaml
kubectl -n argocd get applications
```

Kiểm tra operator, secret, database bootstrap và các workload phụ thuộc trước khi chạy producer. Helm values không tạo sẵn tài khoản Airflow; tạo thủ công bằng `airflow users create` trong Pod webserver.

Nếu sử dụng domain công khai, thực hiện thêm các bước trong [domain access](docs/networking/domain-access.md).

### 4. Kiểm tra và chạy pipeline

```bash
kubectl -n kafka get kafka,kafkatopic,pods
kubectl -n flink get flinkdeployment
kubectl -n feast get pods,jobs
kubectl -n airflow get pods
kubectl -n ray get raycluster
kubectl -n serving get rayservice
```

Dữ liệu mẫu `src/producer/data/sample.parquet` (1 triệu sự kiện ngày 01/10/2019) có sẵn trong repository và được đóng gói vào producer image. Mặc định Job gửi 100.000 bản ghi với tốc độ 20 sự kiện/giây (khoảng 1,4 giờ), trong đó khoảng 10% cố ý lỗi để kiểm thử nhánh invalid; có thể điều chỉnh trong `gitops/jobs/producer/kustomization.yaml`.

Flink đọc Kafka từ offset `latest`, vì vậy job Flink phải đang chạy trước khi khởi động producer. `feast-ingest` đọc tiếp từ vị trí đã ghi trong PostgreSQL. Kiểm tra image tag/config rồi chạy:

```bash
kubectl -n producer delete job producer --ignore-not-found
kubectl apply -k gitops/jobs/producer
kubectl -n producer logs -f job/producer
```

DAG `data_pipeline` chạy mỗi giờ và `training_pipeline` chạy mỗi tuần; cũng có thể trigger thủ công. Chạy `data_pipeline` cho đúng giờ Flink ghi dữ liệu xuống ADLS (không phải ngày của sự kiện), kiểm tra offline/online store, sau đó chạy `training_pipeline` và kiểm tra model version trong MLflow trước khi gọi API.

## Vận hành và giới hạn

Xử lý alert, rollback và khôi phục dữ liệu: xem [runbook](docs/runbooks/README.md).

- Với quota student, cần cân đối CPU/memory requests và có thể chạy streaming, training, serving theo từng pha. Kafka, Flink, Ray training và Ray Serve cùng dùng một node `data`. Không có kết quả xác nhận toàn bộ stack chịu tải đồng thời.
- Khi Pod Pending, kiểm tra allocatable, requests, node selector và taint/toleration trước khi tăng tài nguyên.
- Khi API lỗi, kiểm tra RayService, endpoints, Feast và alias model trong MLflow. Khi metric không cập nhật, kiểm tra Prometheus targets, PodMonitor và NetworkPolicy.
- TTL của feature view được đặt 3650 ngày để giữ dữ liệu mẫu năm 2019; môi trường thật cần TTL ngắn hơn. Offline store có dữ liệu không đồng nghĩa Redis đã được materialize.
- Ở profile student, Flink chạy stateless và không bật checkpoint; batch đang đệm trước khi ghi ADLS có thể mất nếu job lỗi.
- Model được đánh giá trên dữ liệu mẫu của một ngày với vài trăm mẫu dương, một lần chia theo thời gian. Không dùng metric này để khẳng định chất lượng dự đoán nghiệp vụ.
- Tham số được chọn trên chính tập validation dùng để so sánh với model đang chạy, nên metric của model mới hơi lạc quan.
- Data pipeline sử dụng pandas/XCom, phù hợp với dữ liệu mẫu hơn là khối lượng lớn. Profile student giới hạn 50.000 bản ghi mỗi lần chạy `data_pipeline` và 60.000 dòng cho training. Chưa có benchmark throughput, latency hoặc SLA được công bố.
- BasicAuth không thay thế SSO/RBAC; các client Kafka nội bộ dùng listener 9092 không có TLS/xác thực, PostgreSQL role còn rộng. Profile student không phải cấu hình production-ready.
- Docker Compose và Makefile cũ được giữ để tham khảo, không phản ánh đầy đủ kiến trúc AKS. Repository không có `src/orchestration/docker-compose.orchestration.yaml`, nên các target `*-orchestration` trong Makefile sẽ lỗi và `clean` dừng giữa chừng.

## Kiểm thử

CI dùng Python 3.9 và chỉ cần các thư viện sau, không cần cài toàn bộ dependency của dự án:

```bash
python -m pip install pandas PyYAML jinja2
for d in streaming dags feast producer training serving; do
  python -m unittest discover -s tests/$d -p 'test_*.py'
done
```

Unit test dùng stub cho các thành phần phân tán, không thay thế integration test trên cluster.

## Giấy phép

[MIT](LICENSE). Dự án gốc: [Customer Purchase Prediction ML System](https://github.com/bmd1905/Customer-Purchase-Prediction-ML-System).
