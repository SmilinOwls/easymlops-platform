# EasyMLOps Platform

Nền tảng MLOps end-to-end chạy trên **Azure Kubernetes Service (AKS)**: từ luồng sự kiện hành vi mua sắm theo thời gian thực, kho đặc trưng (feature store), huấn luyện phân tán, đăng ký mô hình, đến dịch vụ dự đoán trực tuyến. Toàn bộ hạ tầng được mô tả bằng **Terraform** và triển khai theo **GitOps (Argo CD)**.

Dự án mở rộng từ [EasyMLOps](./LICENSE) của Minh-Duc Bui (giấy phép MIT): bản gốc chạy bằng Docker Compose, bản này chuyển sang AKS, bổ sung hạ tầng dưới dạng mã, CI/CD, quản lý bí mật qua Key Vault và nhiều sửa lỗi.

> **Trạng thái.** Mã cho hạ tầng và các thành phần dữ liệu, huấn luyện, phục vụ đã có (Giai đoạn 0 đến 6). Quan sát hệ thống (SigNoz, Grafana) đang trong kế hoạch. Nhiều phần được viết và kiểm thử bằng unit test nhưng **chưa có số đo hiệu năng**; xem mục [Hạn chế đã biết](#hạn-chế-đã-biết-và-lộ-trình).

## Mục lục
1. [Bài toán và dữ liệu](#bài-toán-và-dữ-liệu)
2. [Kiến trúc](#kiến-trúc)
3. [Cấu trúc repository](#cấu-trúc-repository)
4. [Môi trường](#môi-trường)
5. [Yêu cầu](#yêu-cầu)
6. [Triển khai (profile student)](#triển-khai-profile-student)
7. [Vận hành](#vận-hành)
8. [Phát triển và kiểm thử](#phát-triển-và-kiểm-thử)
9. [CI/CD](#cicd)
10. [Bảo mật](#bảo-mật)
11. [Chi phí và tài nguyên](#chi-phí-và-tài-nguyên)
12. [Xử lý sự cố](#xử-lý-sự-cố)
13. [Hạn chế đã biết và lộ trình](#hạn-chế-đã-biết-và-lộ-trình)
14. [Giấy phép](#giấy-phép)

## Bài toán và dữ liệu
**Dự đoán một người dùng có mua sản phẩm hay không** tại thời điểm họ thêm sản phẩm vào giỏ.

Dữ liệu: [eCommerce Behavior Data from Multi Category Store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (Kaggle, tháng 10/2019 đến 4/2020, hơn 285 triệu sự kiện). Mỗi sự kiện có `event_time`, `event_type` (`view`, `cart`, `remove_from_cart`, `purchase`), `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`.

Đặc trưng dùng để huấn luyện và phục vụ:

| Đặc trưng | Ý nghĩa |
|---|---|
| `brand`, `category_code_level1`, `category_code_level2` | Thương hiệu, danh mục (mã hoá thành số nguyên khi huấn luyện) |
| `price` | Giá sản phẩm |
| `event_weekday` | Thứ trong tuần |
| `activity_count` | Số hoạt động trong phiên |
| `is_purchased` | Nhãn (mục tiêu) |

> Lưu ý: nhãn hiện lấy từ chính `event_type` của từng dòng, chưa phải "mua sau khi thêm vào giỏ" theo đúng định nghĩa bài toán, nên chỉ số mô hình hiện **chưa có ý nghĩa nghiệp vụ**.

## Kiến trúc

```mermaid
flowchart LR
  P["Producer<br/>(Kubernetes Job)"] -->|raw events| K[("Kafka<br/>Strimzi, KRaft")]
  CDC["Debezium CDC<br/>(tuỳ chọn)"] -.-> K
  K --> F["Flink<br/>kiểm tra schema"]
  F -->|validated / invalid| K
  F -->|JSON Lines| L[("ADLS Gen2<br/>data lake")]
  K -->|validated| S["Spark Streaming<br/>feast-ingest"]
  S --> OFF[("PostgreSQL<br/>feature_store")]
  S --> ON[("Redis<br/>online store")]
  L --> A["Airflow<br/>data_pipeline"]
  A --> DWH[("PostgreSQL<br/>dwh: bronze, silver, gold")]
  OFF --> T["Airflow<br/>training_pipeline"]
  T --> R["Ray Tune / Train"]
  R --> M[("MLflow<br/>registry + artifacts ADLS")]
  M --> SV["Ray Serve<br/>RayService"]
  ON --> FA["Feast API"]
  FA --> SV
  C["Client"] -->|"POST /predict"| SV
```

### Thành phần
| Lớp | Công nghệ | Vai trò |
|---|---|---|
| Hạ tầng | Terraform, AKS, ACR, Key Vault, PostgreSQL Flexible Server, ADLS Gen2 | Cụm, mạng, định danh, dữ liệu nền |
| Danh tính | Entra Workload Identity, Key Vault + Secrets Store CSI | Không dùng khoá tĩnh; bí mật nằm ở Key Vault |
| GitOps | Argo CD (ApplicationSet, app-of-apps), Kustomize, Helm | Mọi thay đổi đi qua Git |
| Truyền sự kiện | Strimzi (Kafka KRaft), Debezium | Topic `raw`, `validated`, `invalid`, CDC |
| Xử lý luồng | Flink (PyFlink) | Kiểm tra schema, ghi JSON Lines vào ADLS |
| Đặc trưng | Feast (SQL registry), Spark Structured Streaming, Redis | Kho offline (PostgreSQL) và online (Redis) |
| Điều phối | Airflow (KubernetesExecutor) | `data_pipeline`, `training_pipeline` |
| Huấn luyện | KubeRay (Ray Tune, Ray Train, XGBoost), MLflow | Tune siêu tham số, huấn luyện, đăng ký model |
| Phục vụ | Ray Serve (RayService), Feast API | `/predict`, tự nạp lại model khi alias `current` đổi |
| Quan sát | SigNoz, Grafana (kế hoạch) | Xem [Hạn chế đã biết](#hạn-chế-đã-biết-và-lộ-trình) |

### Luồng dữ liệu
1. **Producer** (hoặc Debezium CDC) đẩy sự kiện vào `tracking.raw_user_behavior`.
2. **Flink** kiểm tra schema nhúng trong từng message, tách thành `tracking.user_behavior.validated` và `tracking.user_behavior.invalid`, đồng thời ghi JSON Lines (theo giờ) vào hai container ADLS `validated-events` và `invalidated-events`. Ghi at-least-once; trùng được khử bằng `record_hash`.
3. **Spark** (`feast-ingest`) đọc topic `validated`, tính đặc trưng, ghi bảng `feature_store.streaming_features` (offline) và đẩy vào Redis (online).
4. **Airflow `data_pipeline`** (mỗi giờ) đọc đúng một giờ dữ liệu từ ADLS, qua bronze → silver → gold, nạp bảng chiều và bảng sự kiện vào schema `dwh` (idempotent nhờ `record_hash`).
5. **Airflow `training_pipeline`** đọc `feature_store.streaming_features`, gửi job lên **Ray** (tune rồi huấn luyện), đăng ký model vào **MLflow**; chỉ gán alias `current` khi metric đạt ngưỡng.
6. **Ray Serve** nạp model theo alias `current`, lấy đặc trưng online từ Feast API và trả dự đoán.

## Cấu trúc repository
```
.
├── infra/terraform/
│   ├── modules/            network, acr, aks, keyvault, postgres, redis, storage, identity
│   └── stack/              module gốc; envs/{student,test,prod}.tfvars và *.backend.hcl
├── gitops/
│   ├── bootstrap/          values Argo CD, cluster-secret, root app
│   ├── appsets/            infra, operators, observability, data-platform, workloads
│   ├── values/             values Helm theo chart và môi trường (base/student/test/prod)
│   ├── apps/               Kustomize: platform-baseline, kafka, flink, db-bootstrap,
│   │                       airflow-support, feast, mlflow, ray, serving
│   └── jobs/producer/      Job chạy tay (không nằm trong ApplicationSet)
├── images/                 Dockerfile: airflow, feast, flink, kafka-connect, mlflow, producer, ray, serving
├── src/
│   ├── streaming/          Flink: validate schema, sink ADLS
│   ├── feature_stores/     Feast: definitions, ingest Spark, render cấu hình
│   ├── orchestration/      Airflow: dags/ và include/
│   ├── producer/           Công cụ sinh sự kiện (demo/loadtest)
│   ├── serving/            Ray Serve app
│   └── ray/, model_registry/   (di sản compose)
├── tests/                  streaming, dags, feast, producer, training, serving
├── .github/workflows/      terraform, images, tests, gitops-validate
├── docker-compose.*.yaml, Makefile   Chạy cục bộ kiểu cũ (xem mục Phát triển)
└── docs/                   Tài liệu 
```

### Tài liệu chi tiết (`docs/`)
| Tài liệu | Nội dung |
|---|---|
| `networking/domain-access` | Truy cập qua domain thông qua Traefix  |

## Môi trường
| | `student` | `test` | `prod` |
|---|---|---|---|
| Mục đích | Học, kiểm chứng luồng, tiết kiệm | Thử nghiệm | Chạy thật |
| Node | 2 `system`/`apps` + 1 `data` (B-series, 2 vCPU/8GB) | Nhiều zone | Nhiều zone, pool `ml` (Spot) |
| Kafka | 1 node, RF=1 | 1 node | 3 broker, RF=3, trải 3 zone |
| PostgreSQL | Burstable, không HA | General Purpose | HA zone-redundant |
| Redis | Trong cluster | Azure Managed Redis | Azure Managed Redis, HA |
| Mạng | Không private endpoint, API server public | Private | Private, private endpoint |
| Xác thực cụm | Tài khoản cục bộ | Entra RBAC | Entra RBAC |

Profile `student` có overlay đầy đủ cho mọi ứng dụng; `test`/`prod` mới có phần hạ tầng và phần Kafka/Flink, các ứng dụng giai đoạn 4 đến 6 cần thêm overlay.

## Yêu cầu
- Subscription Azure (profile student chạy được với Azure for Students, East Asia). Kiểm tra quota vCPU và SKU:
  ```bash
  az vm list-usage -l eastasia -o table | grep -Ei "regional|BS"
  az vm list-skus -l eastasia --size Standard_B2 --resource-type virtualMachines --query "[?length(restrictions)==\`0\`].name" -o tsv
  ```
- Công cụ: `az`, `terraform >= 1.9`, `kubectl`, `helm`, `git`, Python 3.9 (khớp `.python-version`).
- Một storage account riêng cho Terraform state (đặt trong `envs/<env>.backend.hcl`).
- Tập dữ liệu mẫu `src/producer/data/sample.parquet` (tạo từ `2019-Oct.csv.gz`).

## Triển khai (profile student)
Các bước dưới đây dùng profile `student`; thay `student` bằng môi trường khác khi cần.

### 1. Hạ tầng bằng Terraform
```bash
az login && az account set --subscription <subscription-id>
cd infra/terraform/stack
terraform init -backend-config=envs/student.backend.hcl
terraform fmt -recursive && terraform validate
terraform apply -var-file=envs/student.tfvars -var subscription_id=$(az account show --query id -o tsv)
terraform output -json > /tmp/tf.json        # dùng cho bước điền placeholder
```
Terraform tạo: VNet, AKS (Cilium, Workload Identity), ACR, Key Vault, PostgreSQL, ADLS Gen2 (container `validated-events`, `invalidated-events`, `model-checkpoints`...), các managed identity cho từng workload, và mật khẩu ngẫu nhiên cho từng role PostgreSQL (lưu Key Vault).

### 2. Build image
Image được build bởi workflow `images` khi push lên `main`. Build tay một image:
```bash
az acr build -r <acr-name> -t easymlops/<image>:<tag> -f images/<image>/Dockerfile <context>
```
Context của từng image: `flink` (gốc repo), `kafka-connect`, `mlflow`, `ray` (thư mục `images/<tên>`), `airflow` (`src/orchestration`), `feast` (`src/feature_stores`), `producer`, `serving` (`src/<tên>`).

### 3. Điền placeholder
Mọi giá trị riêng của môi trường nằm trong `gitops/apps/*/overlays/<env>/` và `gitops/values/*/<env>.yaml` dưới dạng `CHANGE_ME_*` (Key Vault, tenant, ACR, storage, client ID của identity, tag image). Điền từ `terraform output` rồi commit. Không để sót:
```bash
grep -rn "CHANGE_ME" gitops/apps/*/overlays/student gitops/values/*/student.yaml
```

### 4. Cài Argo CD và bootstrap
```bash
az aks get-credentials -g rg-easymlops-student -n aks-easymlops-student --admin
helm repo add argo https://argoproj.github.io/argo-helm
helm install argocd argo/argo-cd -n argocd --create-namespace -f gitops/bootstrap/argocd-values-student.yaml
# sửa env: student trong cluster-secret.yaml và repoURL trong root-app-student.yaml
kubectl apply -f gitops/bootstrap/cluster-secret.yaml -f gitops/bootstrap/root-app-student.yaml
```
Argo CD đồng bộ: `infra` (cert-manager, Traefik) → `operators` (Strimzi, KubeRay, Flink operator) → `workloads` và `data-platform`. Pod nào dậy sớm hơn phụ thuộc sẽ tự thử lại. Giao diện: `kubectl -n argocd port-forward svc/argocd-server 8080:80`.

### 5. Khởi tạo dữ liệu nền
Job `db-bootstrap` (PostSync) tạo role và schema trong PostgreSQL; Job `feast-apply` tạo bảng đặc trưng và đăng ký feature view. Kiểm tra:
```bash
kubectl -n db-bootstrap logs job/db-bootstrap        # kết thúc bằng "db-bootstrap: xong"
kubectl -n feast logs job/feast-apply
kubectl -n argocd get applications                   # tất cả Synced/Healthy
```

### 6. Kiểm tra luồng streaming
```bash
kubectl -n kafka get kafka,kafkatopic,pods
kubectl -n flink get flinkdeployment schema-validation        # JOB STATUS = RUNNING
```
Sau đó chạy producer (mục [Vận hành](#vận-hành)) và xác nhận có file trong ADLS:
```bash
az storage fs file list -f validated-events --account-name <storage> --auth-mode login -o table | head
```

## Vận hành

### Chạy producer
Producer chạy như một Job trong cluster (từ máy cá nhân không kết nối được broker). 
```bash
az acr build -r <acr> -t easymlops/producer:v1 -f images/producer/Dockerfile src/producer
kubectl apply -k gitops/jobs/producer && kubectl -n producer logs -f job/producer
kubectl -n producer delete job producer          # dừng / chạy lại
```
Tham số trong ConfigMap `producer-config`: `PRODUCER_MAX_RECORDS`, `PRODUCER_SEND_INTERVAL_SECONDS`, `PRODUCER_INVALID_RATIO` (tỉ lệ event lỗi để thử nhánh invalid). Giữ `PRODUCER_TEARDOWN=false`.

### Pipeline dữ liệu (Airflow)
```bash
kubectl -n airflow exec deploy/airflow-webserver -- airflow users create --username admin --role Admin \
  --firstname A --lastname B --email you@example.com --password '<mật-khẩu>'
kubectl -n airflow port-forward svc/airflow-webserver 8080
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags unpause data_pipeline
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags trigger data_pipeline -e <logical-date-ISO>
```
`data_pipeline` xử lý **một giờ** theo `data_interval_start`: để xử lý giờ `hour=10` hãy đặt logical date là 11:00 UTC. Kết quả: bảng `dwh.fact_events` và các bảng chiều.

### Huấn luyện
```bash
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags unpause training_pipeline
kubectl -n airflow exec deploy/airflow-scheduler -- airflow dags trigger training_pipeline
kubectl -n mlflow port-forward svc/mlflow 5000            # http://localhost:5000
kubectl -n ray port-forward svc/ray-head-svc 8265         # dashboard Ray
```
Thành công khi MLflow có version mới của `purchase_prediction_model` và (nếu đạt ngưỡng) alias `current`. Biến điều chỉnh quy mô nằm trong ConfigMap `ray-config` (`TRAIN_NUM_WORKERS`, `TUNE_NUM_TRIALS`, `PROMOTION_MIN_VALUE`...) và Airflow Variable `TRAINING_ROW_LIMIT`.

### Gọi dịch vụ dự đoán
```bash
kubectl -n serving get rayservice,pods
kubectl -n serving port-forward svc/serving-serve-svc 8000
curl -s localhost:8000/healthz
curl -s localhost:8000/predict -H 'content-type: application/json' \
  -d '[{"user_id": 530834332, "product_id": 1005073, "user_session": "abc"}]'
# {"predictions":[0.xx],"success":true,"model_version":"N"}
```
Cặp `user_id`/`product_id` phải có trong feature store (Spark ingest đã chạy). Khi alias `current` đổi, dịch vụ tự nạp model mới trong tối đa `MODEL_RELOAD_INTERVAL_SECONDS` (60s). 

### Chạy theo pha (profile student)
Cụm student không đủ RAM cho mọi thành phần cùng lúc. Chạy luân phiên:

| Pha | Chạy | Tạm dừng |
|---|---|---|
| A. Nạp dữ liệu | Kafka, Flink, Spark ingest | Ray huấn luyện, Serving |
| B. Huấn luyện | Airflow, MLflow, Ray huấn luyện | Flink, Spark ingest, Serving |
| C. Phục vụ | RayService, Feast API + Redis, MLflow | Ray huấn luyện, Flink |

Tạm dừng một thành phần (tắt auto-sync của Argo CD trước, nếu không nó bị hoàn tác):
```bash
kubectl -n argocd patch application flink-student --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}'
kubectl -n flink patch flinkdeployment schema-validation --type merge -p '{"spec":{"job":{"state":"suspended"}}}'
kubectl -n ray patch raycluster ray --type merge -p '{"spec":{"suspend":true}}'
```

## Phát triển và kiểm thử

### Unit test
Không cần cụm; dùng stub cho Airflow, Flink, Ray. Chạy từng nhóm:
```bash
for d in streaming dags feast producer training serving; do
  python -m unittest discover -s tests/$d -p 'test_*.py'
done
```
Cần `pandas`; các test dùng stub nên không cần cài Airflow/Flink/Ray. CI chạy cùng lệnh này bằng Python 3.9.

### Pre-commit
`.pre-commit-config.yaml` chạy `ruff`, `ruff-format` và kiểm tra YAML/TOML: `pre-commit install`.

### Chạy cục bộ kiểu cũ (Docker Compose)
`docker-compose.*.yaml` và `Makefile` là cách chạy ban đầu của EasyMLOps (Kafka Confluent, MinIO, Airflow Celery, Ray, MLflow...). Chúng **không còn phản ánh** kiến trúc AKS (ví dụ MinIO thay ADLS, Schema Registry, Debezium image cũ) và có thể lỗi thời; chỉ dùng để tham khảo hoặc thử nhanh trên máy. Ứng dụng vẫn hỗ trợ backend cũ qua biến môi trường (`DATA_LAKE_BACKEND=s3`, `STORAGE_BACKEND=s3`, `SCHEMA_REGISTRY_ENABLED=true`).

### Kiểm tra manifest GitOps
```bash
kustomize build gitops/apps/kafka/overlays/student | kubeconform -strict -ignore-missing-schemas -
```
Workflow `gitops-validate` làm việc này cho mọi overlay và chặn `CHANGE_ME` còn sót.

## CI/CD
**Nhánh ứng với môi trường**: `main` → `student`, `test` → `test`, `prod` → `prod`. Mỗi workflow tự chọn môi trường theo nhánh (PR dùng nhánh đích) hoặc theo tham số khi chạy tay (`workflow_dispatch`).

| Workflow | Kích hoạt | Việc làm |
|---|---|---|
| `tests` | PR/push chạm `src/**` hoặc `tests/**` | Unit test (Python 3.9); vòng lặp liệt kê từng nhóm trong `tests/` |
| `terraform` | PR/push chạm `infra/**`, hoặc chạy tay | `fmt -check`, `validate`, `plan`; `apply` theo môi trường (đăng nhập OIDC; môi trường `prod` cần duyệt) |
| `images` | Push lên `main`/`test`/`prod`, hoặc chạy tay | Build image, đẩy lên ACR theo SHA; promote sang ACR của môi trường cao hơn |
| `gitops-validate` | PR/push chạm `gitops/**` | `kustomize build` (v5.8.3) + `kubeconform` cho từng overlay, chặn `CHANGE_ME` còn sót ở môi trường đích |

Luồng thay đổi: PR → CI xanh → merge → CI đẩy image theo SHA → cập nhật tag trong overlay → Argo CD tự đồng bộ. Khi thêm nhóm test hoặc image mới, nhớ thêm vào vòng lặp của `tests` và matrix của `images`. Quét lỗ hổng (Trivy) đang tắt ở profile student; hãy bật lại trước khi lên prod.

## Bảo mật
- **Không có khoá tĩnh**: workload dùng Workload Identity; storage account tắt shared key.
- **Bí mật** ở Key Vault, được CSI driver đồng bộ vào K8s Secret qua Deployment `kv-sync` trong từng namespace. Mật khẩu PostgreSQL sinh ngẫu nhiên, mỗi ứng dụng một role.
- **Mạng**: NetworkPolicy mặc định chặn ingress cho mọi namespace ứng dụng, mở tường minh giữa các namespace.
- **Cần làm trước khi mở ra ngoài**: `/predict`, Airflow, MLflow chưa có xác thực (hiện dùng `port-forward`); listener Kafka `9092` chưa xác thực (chỉ NetworkPolicy chặn); role PostgreSQL là owner của database.
- Không commit `.env`, file state Terraform hay thông tin định danh nhạy cảm (IP cá nhân, subscription ID) vào repo công khai.

## Chi phí và tài nguyên
Profile `student` (credit Azure for Students khoảng 100 USD) cần quản lý chi phí chặt chẽ:
```bash
az aks stop  -g rg-easymlops-student -n aks-easymlops-student        # dừng node khi không dùng
az postgres flexible-server stop -g rg-easymlops-student -n psql-easymlops-student   # tự bật lại sau 7 ngày
```
- Đặt cảnh báo ngân sách ở Cost Management.
- Scheduler Kubernetes xét **request**, không xét tải thực: hạ CPU request, giữ limit cao 
- Không hạ **memory** theo cách này: vượt memory limit là bị OOMKill.
- `terraform destroy` khi hoàn tất buổi học.

## Xử lý sự cố
| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Pod `Pending`, `Insufficient cpu` | Tổng CPU request vượt allocatable; pool `data` chỉ có 1 node | `kubectl describe node`; hạ request; tạm dừng bớt workload |
| Pod `ContainerCreating` mãi, lỗi CSI | Secret chưa có trong Key Vault, hoặc identity thiếu quyền | `kubectl describe pod`; kiểm tra `terraform output`, role `Key Vault Secrets User` |
| `feast-apply` / `feast-ingest` lỗi kết nối DB | Job `db-bootstrap` chưa chạy xong | Chạy lại Job; xem log `db-bootstrap` |
| Flink không ghi ADLS (403) | Thiếu role hoặc sai client ID của SA `flink-job` | Kiểm tra annotation SA và role `Storage Blob Data Contributor` |
| DAG `data_pipeline` skipped | Sai giờ dữ liệu hoặc đã có checkpoint | Xem `data_interval_start` trong log `ingest_raw_data`; xoá `_checkpoint.json` của giờ đó |
| Tune treo, `1.0/2 CPUs` | Train lồng trong Tune thiếu CPU |  |
| `cannot pickle 'Context' object` | Truyền credential async vào adlfs |  |
| `/predict` lỗi 500 | Feast không phản hồi, hoặc chưa có alias `current` | Xem log RayService; kiểm tra `feature-retrieval` và MLflow |
| Argo CD hoàn tác thay đổi thủ công | `selfHeal` bật | Tắt `automated` của Application trước khi sửa tay |

## Hạn chế đã biết và lộ trình
**Hạn chế đã biết**
- **Pipeline dữ liệu chưa scale tới 10k event/s**: `data_pipeline` đọc bằng pandas và truyền qua XCom, chỉ phù hợp quy mô mẫu (có giới hạn `MAX_RECORDS_PER_RUN`). 10k event/s tương đương khoảng 36 triệu bản ghi mỗi giờ. Hướng đi: Spark batch đọc ADLS, ghi Parquet, Airflow chỉ điều phối.
- **Nhãn và metric huấn luyện** chưa phản ánh đúng bài toán (xem mục [Bài toán](#bài-toán-và-dữ-liệu)).
- **Feature thiếu bị che**: khi Feast không có hàng cho cặp user/product, dịch vụ vẫn dự đoán bằng giá trị mặc định thay vì báo lỗi.
- **Chưa có xác thực** cho API và các giao diện; **PostgreSQL role** có quyền rộng.
- Overlay `test`/`prod` cho các ứng dụng giai đoạn 4 đến 6 chưa có.
- Cụm student không đủ tài nguyên chạy mọi thành phần cùng lúc (chạy theo pha).

**Lộ trình**
1. **Quan sát hệ thống**: SigNoz (traces, logs; ứng dụng đã sẵn sàng gửi OTLP qua `OTEL_EXPORTER_OTLP_ENDPOINT`) và Grafana với Prometheus cho metric hạ tầng (Kafka, Flink, Ray, Kubernetes). Cần dư RAM trên cụm.
2. **Pipeline dữ liệu cho đúng quy mô** (Spark batch).
3. **Siết bảo mật**: xác thực API/UI (Entra ID, oauth2-proxy), tách role migration, bật Trivy, xác thực Kafka (mTLS/SASL).
4. **Kiểm thử độ bền**: load test, chaos (xoá pod, mất zone), sao lưu và khôi phục PostgreSQL.
5. Overlay `test`/`prod` đầy đủ và tách identity CI theo môi trường.

## Giấy phép
MIT, xem [`LICENSE`](./LICENSE). 

## References
https://github.com/bmd1905/Customer-Purchase-Prediction-ML-System
