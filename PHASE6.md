# Giai đoạn 6 — Model Serving

## Kiến trúc

- KubeRay RayService quản lý Ray Serve và RayCluster; ứng dụng không tự gọi ray.init() hoặc serve.start().
- APIIngress gọi OnlineFeatureService để lấy online features từ Feast API nội bộ, sau đó gọi PredictionService.
- PredictionService đọc MLflow Model Registry alias current. Mỗi 60 giây kiểm tra alias; khi version đổi, model và category_mappings.json được tải cùng nhau rồi mới swap. Nếu tải lỗi, version đang chạy tiếp tục được dùng.
- OpenTelemetry mặc định tắt. Ứng dụng vẫn ghi log và phục vụ request khi SigNoz không được cài.

## Image

GitHub Actions > images:
1. Chọn environment student.
2. Chọn image serving.
3. Chạy workflow trên commit chứa code serving.
4. Copy commit SHA được build vào gitops/apps/serving/overlays/student/kustomization.yaml tại REPLACE_WITH_BUILD_SHA.
5. Commit thay đổi overlay để Argo CD deploy image đã pin.

## Điều kiện trước khi deploy

- KubeRay Operator và CRD rayservices.ray.io phải Ready.
- Feast API: feature-retrieval.feast.svc:8001.
- MLflow: mlflow.mlflow.svc:5000.
- Model Registry phải có registered model purchase_prediction_model và alias current trỏ tới một version hợp lệ.
- Version được alias trỏ tới phải có artifact category_mappings.json trong run tương ứng.
- Serving image phải được push lên ACR trước khi Argo sync.

## Kiểm tra

```bash
kubectl get rayservice -n serving
kubectl get pods -n serving -o wide
kubectl get svc -n serving
kubectl describe rayservice prediction-serving -n serving

# KubeRay tạo service HTTP có hậu tố -serve-svc
kubectl port-forward -n serving svc/prediction-serving-serve-svc 8000:8000
curl -fsS http://127.0.0.1:8000/healthz
curl -fsS -X POST http://127.0.0.1:8000/predict \
  -H 'content-type: application/json' \
  -d '[{"user_id":530834332,"product_id":1005073}]'
```

## Bật SigNoz

Khi SigNoz được bật và collector service tồn tại tại signoz-otel-collector.observability.svc:4317, sửa OTEL_ENABLED thành true trong serveConfigV2 của student overlay. Sau đó sync Argo CD. Nếu exporter không kết nối được, telemetry setup fallback về log-only; không nên xem việc này là health check của SigNoz.

## Giới hạn tài nguyên Student

Student profile chỉ có 2 node B2ms. Ray Serve head dùng khoảng 1Gi request / 2Gi limit và không tạo worker. Không nên chạy đồng thời Ray Tune/Train workload trên node apps với serving, Airflow và Feast. Khi thiếu RAM/CPU, pause các workload huấn luyện hoặc streaming trước; không tăng replica Serve trên cluster 8GB.

## Rollback

Đổi image tag về SHA trước đó trong overlay rồi sync Argo CD. KubeRay sẽ reconcile RayService. Không xóa MLflow model version cũ cho tới khi xác nhận serving đã chạy ổn định với version mới.