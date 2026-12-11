# EasyMLOps trên AKS (Giai đoạn 1 đến 3)

Phạm vi đã sinh: hạ tầng Terraform, nền GitOps (Argo CD), operators, Kafka (Strimzi, KRaft) + Debezium, Flink, SigNoz, CI.
Chưa có: Airflow, Ray/MLflow, Feast/Spark, Serving, Superset (Giai đoạn 4 đến 6).

Quyết định đã chốt: Strimzi, SigNoz, Argo CD, Terraform, 2 môi trường (test/prod), 10k event/s, không ràng buộc region/compliance (mặc định `southeastasia`).

> **Chưa chạy được `terraform validate`, `kustomize build`, `helm template` trong sandbox (không có mạng).**
> Chỉ mới kiểm tra cú pháp YAML. Chạy workflow `terraform` / `gitops-validate` ở PR đầu tiên và sửa theo kết quả.
> Mọi version chart/image được pin theo hiểu biết của tôi: kiểm tra lại trước khi apply.

## Cấu trúc
```
infra/terraform/modules/*      network, acr, aks, keyvault, postgres, redis, storage(ADLS Gen2), identity
infra/terraform/stack/         root module; envs/{test,prod}.tfvars + *.backend.hcl
gitops/bootstrap/              Argo CD values, root app, cluster secret (label env)
gitops/appsets/                infra, operators, observability, workloads (ApplicationSet theo label env)
gitops/values/<chart>/{base,test,prod}.yaml
gitops/apps/                   platform-baseline (ns, NetworkPolicy), kafka, flink (kustomize base+overlays)
images/                        Dockerfile kafka-connect (Debezium), flink-jobs (PyFlink)
.github/workflows/             terraform, images, gitops-validate
```

## Thứ tự triển khai
1. Tạo storage account cho tfstate, App Registration + federated credential cho GitHub OIDC, nhóm Entra admin. Điền các `TODO` trong `envs/*.tfvars`, `*.backend.hcl`.
2. `terraform init -backend-config=envs/test.backend.hcl && terraform apply -var-file=envs/test.tfvars -var subscription_id=...`
3. Cluster là **private**: dùng runner trong vnet hoặc `az aks command invoke` để cài Argo CD:
   `helm install argocd argo/argo-cd -n argocd --create-namespace -f gitops/bootstrap/argocd-values.yaml`
   rồi `kubectl apply -f gitops/bootstrap/cluster-secret.yaml` (sửa `env`) và `root-app.yaml` (sửa `repoURL`).
4. Lấy `terraform output` và thay các `CHANGE_ME*` trong `gitops/apps/kafka/overlays/<env>` và `flink/overlays/<env>` (client id, Key Vault, tenant, ACR, host DB nguồn CDC).
5. Tạo secret `cdc-db-password` trong Key Vault. Build image qua workflow `images`.
6. Argo CD tự đồng bộ: infra → operators → workloads → SigNoz. Có `retry` nên thứ tự CRD/operator tự hội tụ.

## Sizing 10k event/s (giả định ~1.5KB/event gồm schema nhúng)
- Ingest ≈ 15 MB/s; RF=3 ⇒ ≈ 45 MB/s ghi toàn cụm. 3 broker 2 vCPU/12Gi là dư.
- Retention 24h ⇒ ≈ 1.3 TB logic, ≈ 1.3 TB đĩa mỗi broker (PVC 1.5Ti). Bỏ schema nhúng trong từng message sẽ giảm khoảng 5 lần.
- Flink: code `set_parallelism(4)` ⇒ 2 TaskManager × 2 slot. PyFlink UDF thường là nút thắt: **cần load test** trước khi tin vào 10k/s.
- Test: 1 broker dual-role, RF=1, không đại diện cho hiệu năng prod.

## Khác với đề xuất lần trước
- **ingress-nginx → Traefik**: ingress-nginx đã hết vòng đời (3/2026).
- Node pool `serving` đổi thành `apps` (không taint) để chạy operators, ingress, Airflow, MLflow, Feast, Serving.

## Quyết định còn mở / việc tồn đọng
1. **Sink ADLS**: Confluent Azure Blob sink cần license thương mại. Hai hướng: Lenses stream-reactor (Azure Datalake sink, Apache-2) hoặc để Flink ghi thẳng ADLS. Chưa có KafkaConnector sink.
2. **Kafka bảo mật**: listener plain 9092 chưa xác thực (chỉ NetworkPolicy chặn). Cần thêm mTLS/SASL vào code Flink/Spark/producer rồi tắt plain.
3. **Flink checkpoint** đang trên Azure Files; code cần: `set_parallelism` cấu hình được, `add_jars` theo env, và kiểm chứng `-pym src.streaming.main` với `PythonDriver`.
4. **Postgres**: mới có admin password trong Key Vault; cần Job tạo role/user riêng cho từng DB (Airflow, MLflow, Superset, Feast).
5. **Redis (Azure Managed Redis)**: tên thuộc tính `azurerm_managed_redis` cần xác nhận bằng `terraform validate`.
6. **SigNoz**: values mới ở mức tối thiểu; đối chiếu với `values.yaml` của chart đã pin (và expose UI qua Ingress + Entra).
7. **Terraform CI** đang dùng 1 identity cho cả hai env: nên tách subscription/identity cho prod.
8. Strimzi `template.pod.volumes.csi` và tên CRD field có thể khác theo phiên bản: xác nhận khi sync lần đầu.

---

# Profile `student` (Azure for Students, East Asia, VM nhỏ)

Dùng `envs/student.tfvars`, `gitops/apps/*/overlays/student`, `bootstrap/root-app-student.yaml`, `bootstrap/argocd-values-student.yaml`. Cluster secret đặt `env: student`.

## Khác gì so với test/prod
| Hạng mục | Student |
|---|---|
| Region | `eastasia`, không chia availability zone |
| Node | 2 × `Standard_B2ms` (2 vCPU / 8GB): 1 node `apps` (cũng là system pool), 1 node `data` (taint) |
| AKS | tier Free, API server public (giới hạn bằng `api_authorized_ips`), không Azure Policy, tắt auto-upgrade |
| Danh tính | Không Entra RBAC/GitHub OIDC (tenant trường thường không cho tạo group/app). Chạy Terraform cục bộ bằng `az login`, state local |
| Mạng | Không private endpoint; Key Vault/Storage chỉ bảo vệ bằng RBAC (shared key vẫn tắt) |
| ACR | Basic |
| PostgreSQL | `B_Standard_B1ms`, 32GB, không HA, vẫn trong subnet delegated |
| Redis | Không dùng Azure Managed Redis; sẽ chạy Redis nhỏ trong cluster ở giai đoạn Feast |
| Kafka | 1 node KRaft dual-role, RF=1, PVC 20Gi `managed-csi`, bỏ kafkaExporter. Không deploy Kafka Connect / Debezium (CDC là nguồn demo; Flink đọc `tracking.raw_user_behavior`) |
| Flink | 1 TaskManager 4 slot, stateless, không PVC/HA/checkpoint |
| SigNoz | **Bỏ** (ClickHouse + ZooKeeper quá nặng cho 8GB). Dùng `kubectl logs` / UI Argo CD; bật lại khi có node lớn hơn |

## Kiểm tra trước khi apply
```bash
az login && az account set --subscription <id>
# Region có bị policy của trường chặn không?
az policy assignment list --query "[].{n:displayName,p:parameters}" -o json | grep -i -A3 location
# Quota vCPU và SKU thực sự dùng được ở eastasia
az vm list-usage -l eastasia -o table | grep -Ei "Total Regional|BS"
az vm list-skus -l eastasia --size Standard_B2 --resource-type virtualMachines \
  --query "[?length(restrictions)==\`0\`].name" -o tsv
# Postgres Flexible có được phép ở region này không?
az postgres flexible-server list-skus -l eastasia -o table | head
```
- Quota ≥ 4 vCPU là đủ cho 2 node `B2ms`. Nếu thấp hơn, giảm xuống 1 node (bỏ pool `data`, gỡ taint/toleration + `pool: data` ở overlay Kafka/Flink) hoặc xin tăng quota.
- Nếu `B2ms` không có, thử `Standard_B2s_v2` hoặc `Standard_D2as_v5`/`Standard_D2s_v3` và sửa `student.tfvars`.
- Nếu Postgres báo "location not available for subscription": đổi `location` (ví dụ `southeastasia`) hoặc báo mình để chuyển Postgres vào cluster.

## Triển khai
```bash
cd infra/terraform/stack
terraform init -backend=false        # state local (xoá block backend nếu muốn gọn)
terraform apply -var-file=envs/student.tfvars -var subscription_id=$(az account show --query id -o tsv)
az aks get-credentials -g rg-easymlops-student -n aks-easymlops-student --admin
helm install argocd argo/argo-cd -n argocd --create-namespace -f ../../../gitops/bootstrap/argocd-values-student.yaml
# sửa env: student trong cluster-secret.yaml và repoURL trong root-app-student.yaml rồi:
kubectl apply -f ../../../gitops/bootstrap/cluster-secret.yaml -f ../../../gitops/bootstrap/root-app-student.yaml
```
Vì không có CI trong profile này, build/đẩy image thủ công cho `flink-jobs` (context là gốc repo ứng dụng). Overlay student không dùng image `kafka-connect`.

## Kiểm soát chi phí (quan trọng với credit 100 USD)
Mức giá ước tính, **hãy kiểm tra bằng Azure Pricing Calculator ở East Asia**: 2 × B2ms chạy 24/7 chiếm phần lớn credit (khoảng 100+ USD/tháng), Postgres B1ms, disk, public IP của Load Balancer cộng thêm.
- **Tắt khi không dùng**: `az aks stop -g rg-easymlops-student -n aks-easymlops-student` (không tính tiền node, vẫn tính disk) và `az postgres flexible-server stop -g rg-easymlops-student -n psql-easymlops-student` (tự bật lại sau 7 ngày). Bật lại bằng `start`.
- Đặt **budget + cảnh báo** ở Cost Management (ví dụ 50%/80% credit).
- Khi xong buổi học có thể `terraform destroy` toàn bộ; dữ liệu trong cụm sẽ mất.
- Overlay student không gồm Kafka Connect / Debezium: secret `cdc-db-password` không được Terraform tạo, Postgres không có database/user `cdc`, và `wal_level` chưa phải `logical`.

## Giới hạn cần biết
- 8GB/node là rất sát: nếu pod Kafka/Flink bị OOMKilled, nâng pool `data` lên `Standard_B4ms` (16GB) rồi chỉ chạy lúc cần.
- Không có HA, không có số liệu hiệu năng đại diện: profile này chỉ để học và kiểm chứng luồng, không chứng minh được 10k event/s.
- Airflow + Ray + MLflow + Serving (giai đoạn 4 đến 6) sẽ **không vừa** trên 2 node này cùng lúc với Kafka/Flink. Khi tới đó nên chạy theo từng cụm (tắt streaming khi train) hoặc thêm node tạm thời.


---

## Giai đoạn 6 — Model Serving

Ray Serve được triển khai qua KubeRay RayService; Feast cung cấp online features; MLflow alias `current` điều khiển model version đang phục vụ. OpenTelemetry có thể bật khi SigNoz hoạt động, mặc định log-only cho profile Student.

Xem hướng dẫn triển khai, build image, kiểm tra API, bật SigNoz và rollback tại [PHASE6.md](PHASE6.md).
