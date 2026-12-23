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
| Monitoring | Prometheus, Grafana; SigNoz opt-in |

## Luồng xử lý và kết quả triển khai

Các ảnh dưới đây được lưu trong repository từ quá trình triển khai. Chúng minh họa từng thành phần, không phải kết quả benchmark hoặc bằng chứng về trạng thái hiện tại của cluster.

### 1. Streaming và data lake

Producer phát lại dữ liệu từ bộ [eCommerce Behavior Data](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (Kaggle).

Flink đọc topic `tracking.raw_user_behavior`, kiểm tra schema và phân loại sự kiện vào `tracking.user_behavior.validated` hoặc `tracking.user_behavior.invalid`. Dữ liệu được ghi xuống ADLS Gen2 theo giờ. Kafka sử dụng Strimzi với KRaft.

![Kafka topics](docs/images/kafka-topics.png)

![ADLS containers](docs/images/adls-containers.png)

![Dữ liệu trên ADLS](docs/images/adls-records.png)

### 2. Data pipeline và feature store

Airflow sử dụng KubernetesExecutor để chạy DAG `data_pipeline`, xử lý dữ liệu qua bronze, silver, gold và nạp vào PostgreSQL (schema `dwh`). Pipeline xử lý theo từng giờ và sử dụng `record_hash` để khử trùng lặp.

Spark Streaming đọc validated events từ Kafka, tính feature và ghi vào PostgreSQL (`feature_store.streaming_features`) và Redis. Feast quản lý offline/online feature store.

![Airflow DAGs](docs/images/airflow-dags.png)

![Data pipeline DAG](docs/images/data-pipeline-dag.png)

![Data warehouse và offline store](docs/images/dwh-offine-store.png)

![Feast streaming job](docs/images/feast-streaming-job.png)

### 3. Training và model registry

DAG `training_pipeline` lấy dữ liệu từ offline store và gửi job tới Ray để tuning và training XGBoost. Model được đăng ký vào MLflow; alias `current` được cập nhật nếu metric đạt ngưỡng cấu hình.

![Training pipeline](docs/images/training-pipeline-dag.png)

![Ray dashboard](docs/images/ray-dashboard.png)

![Ray jobs](docs/images/ray-jobs-detail.png)

![MLflow UI](docs/images/mlflow-ui.png)

![Model registry](docs/images/ml-models.png)

### 4. Model serving

RayService quản lý ứng dụng Ray Serve. API lấy feature từ Feast, nạp model theo alias `current` trong MLflow và trả về dự đoán qua `POST /predict`.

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

API có thể trả dự đoán ngay cả khi feature bị thiếu; response thành công không chứng minh feature store đã có dữ liệu hợp lệ.

### 5. Monitoring

Prometheus và Grafana được cấu hình qua `kube-prometheus-stack`. Repository có dashboard cho Kubernetes, platform workloads, Kafka, Flink, Airflow, Feast và Ray Serve, cùng PodMonitor cho Ray Serve.

![Grafana dashboards](docs/images/grafana-dashboards.png)

SigNoz có cấu hình riêng nhưng không bật mặc định ở profile student do ClickHouse và ZooKeeper cần thêm tài nguyên. Việc có dashboard hoặc PodMonitor không đảm bảo mọi scrape target đang healthy.

## Hạ tầng và GitOps

Profile chính là `student` trên Azure for Students, region East Asia.

- AKS Free tier, node pool `apps` (1–2 node) và `data` (1 node), SKU `Standard_B2as_v2` (2 vCPU, 8 GiB RAM/node).
- Pool `data` có taint `workload=data:NoSchedule`.
- PostgreSQL Burstable, không HA; Redis chạy trong cluster.
- ACR Basic, ADLS Gen2 LRS, không sử dụng private endpoint ở profile student.
- Workload Identity và Key Vault CSI cho các workload cần truy cập Azure và secret.
- Traefik là điểm vào HTTP(S), DNS wildcard trỏ đến LoadBalancer; cert-manager cấp chứng chỉ riêng cho từng hostname bằng HTTP-01.
- BasicAuth bảo vệ các route được cấu hình middleware. Xem [hướng dẫn domain access](docs/networking/domain-access.md).

Argo CD quản lý các ApplicationSet từ `gitops/appsets`, với automated sync, prune và self-heal ở root application. Cấu hình test/prod chưa có đầy đủ overlay cho các workload ML.

### CI/CD

| Workflow | Công việc |
|---|---|
| [tests](.github/workflows/tests.yml) | Unit test Python |
| [terraform](.github/workflows/terraform.yml) | Kiểm tra, plan và apply hạ tầng theo môi trường |
| [images](.github/workflows/images.yml) | Build container image, push ACR theo SHA |
| [gitops-validate](.github/workflows/gitops-validate.yml) | Kustomize build, kubeconform và kiểm tra placeholder |

Luồng thay đổi: pull request → CI → merge → build image (nếu có thay đổi tương ứng) → cập nhật tag trong GitOps → Argo CD sync. Không giả định bước cập nhật tag được tự động hóa hoàn toàn.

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

Kiểm tra operator, secret, database bootstrap và các workload phụ thuộc trước khi chạy producer. Nếu sử dụng domain công khai, thực hiện thêm các bước trong [domain access](docs/networking/domain-access.md).

### 4. Kiểm tra và chạy pipeline

```bash
kubectl -n kafka get kafka,kafkatopic,pods
kubectl -n flink get flinkdeployment
kubectl -n feast get pods,jobs
kubectl -n airflow get pods
kubectl -n ray get raycluster
kubectl -n serving get rayservice
```

Chuẩn bị dữ liệu mẫu `src/producer/data/sample.parquet`, build producer image và kiểm tra image tag/config trước khi chạy:

```bash
kubectl apply -k gitops/jobs/producer
kubectl -n producer logs -f job/producer
```

Chạy DAG `data_pipeline` cho đúng giờ dữ liệu, kiểm tra offline/online store, sau đó chạy `training_pipeline` và kiểm tra model version trong MLflow trước khi gọi API.

## Vận hành và giới hạn

- Với quota student, cần cân đối CPU/memory requests và có thể chạy streaming, training, serving theo từng pha. Không có kết quả xác nhận toàn bộ stack chịu tải đồng thời.
- Khi Pod Pending, kiểm tra allocatable, requests, node selector và taint/toleration trước khi tăng tài nguyên.
- Khi API lỗi, kiểm tra RayService, endpoints, Feast và alias model trong MLflow. Khi metric không cập nhật, kiểm tra Prometheus targets, PodMonitor và NetworkPolicy.
- Dữ liệu lịch sử có thể nằm ngoài TTL của Feast; offline store có dữ liệu không đồng nghĩa Redis có feature còn hiệu lực.
- Nhãn huấn luyện hiện dựa trên event_type của từng dòng, chưa phản ánh chính xác việc mua hàng sau khi thêm vào giỏ. Không dùng metric hiện tại để khẳng định chất lượng dự đoán nghiệp vụ.
- Data pipeline sử dụng pandas/XCom, phù hợp với dữ liệu mẫu hơn là khối lượng lớn. Chưa có benchmark throughput, latency hoặc SLA được công bố.
- BasicAuth không thay thế SSO/RBAC; Kafka nội bộ chưa có xác thực listener, PostgreSQL role còn rộng. Profile student không phải cấu hình production-ready.
- Docker Compose và Makefile cũ được giữ để tham khảo, không phản ánh đầy đủ kiến trúc AKS.

## Kiểm thử

```bash
for d in streaming dags feast producer training serving; do
  python -m unittest discover -s tests/$d -p 'test_*.py'
done
```

Unit test dùng stub cho các thành phần phân tán, không thay thế integration test trên cluster.

## Giấy phép

[MIT](LICENSE). Dự án gốc: [Customer Purchase Prediction ML System](https://github.com/bmd1905/Customer-Purchase-Prediction-ML-System).
