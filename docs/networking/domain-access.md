# Truy cập nền tảng bằng domain công khai (Student / AKS)

Nền tảng sử dụng Traefik làm điểm vào HTTP(S) công khai duy nhất. Bản ghi DNS wildcard trỏ đến LoadBalancer của Traefik; các đối tượng Ingress định tuyến request đến những Service kiểu ClusterIP trong cluster.

Các manifest Ingress nằm trong `base/optional/ingress.yaml` của từng workload và hiện đã được tham chiếu bởi Kustomization tương ứng. Vì vậy, sau khi Argo CD đồng bộ các ứng dụng, các route sẽ được tạo tự động. Chỉ bật hostname sau khi DNS, BasicAuth Secret, Traefik và ClusterIssuer đã sẵn sàng.

## 1. Cấu hình DNS

Tạo bản ghi **A wildcard** tại nhà cung cấp DNS:

- Tên/Host: `*` (hoặc `*.tungo232.dpdns.org`, tùy giao diện của nhà cung cấp DNS)
- Loại: `A`
- Giá trị: địa chỉ IPv4 bên ngoài của Service Traefik
- TTL: giá trị mặc định của nhà cung cấp hoặc 300 giây

Sau khi Traefik được triển khai, lấy địa chỉ IP bằng lệnh:

```bash
kubectl get svc -n traefik traefik
```

Nếu Service name khác với tên trên do cấu hình Helm release, kiểm tra toàn bộ Service trong namespace:

```bash
kubectl get svc -n traefik
```

Bản ghi DNS wildcard sẽ bao phủ các hostname sau:

- `airflow.tungo232.dpdns.org`
- `mlflow.tungo232.dpdns.org`
- `feast.tungo232.dpdns.org`
- `serving.tungo232.dpdns.org`

Ray Dashboard **không** được công khai: Ray Jobs API cho phép chạy code tùy ý trong cluster. Truy cập qua port-forward:

```bash
kubectl -n ray port-forward svc/ray-head-svc 8265
```

Lưu ý: DNS wildcard không đồng nghĩa với chứng chỉ TLS wildcard. cert-manager sử dụng HTTP-01 để cấp một chứng chỉ riêng cho từng hostname.

## 2. Tạo Secret BasicAuth (không commit thông tin xác thực)

Tạo file htpasswd sử dụng bcrypt trên máy local. Thay `USERNAME` bằng tên đăng nhập mong muốn; lệnh sẽ yêu cầu nhập mật khẩu:

```bash
htpasswd -nB USERNAME > users
```

Tạo Secret trực tiếp trong cluster từ file local vừa tạo:

```bash
kubectl create secret generic traefik-dashboard-auth --namespace traefik --from-file=users=./users
rm -f users
```

**Không commit** nội dung htpasswd, file local `users`, manifest Secret, mật khẩu hoặc password hash lên Git.

Nếu Secret đã tồn tại và cần cập nhật, chạy lệnh sau trước khi xóa file local:

```bash
kubectl create secret generic traefik-dashboard-auth --namespace traefik --from-file=users=./users --dry-run=client -o yaml | kubectl apply -f -
```

Middleware dùng chung của Traefik có tên `dashboard-auth` và tham chiếu đến Secret này. Các Ingress optional sử dụng middleware đó để yêu cầu BasicAuth.

## 3. ClusterIssuer và các Ingress

PR quản lý `ClusterIssuer/letsencrypt-student` tại `gitops/apps/edge/clusterissuer.yaml`. Tài nguyên này sử dụng Let's Encrypt **Production** với HTTP-01 solver qua IngressClass `traefik`; Argo CD triển khai nó cùng ứng dụng `edge`.

`gitops/values/cert-manager/student.yaml` vẫn chỉ là Helm values của cert-manager, không phải nơi khai báo ClusterIssuer. Secret khóa tài khoản ACME được cert-manager tự tạo trong namespace `cert-manager` theo `privateKeySecretRef`; không tạo hoặc commit Secret này thủ công.

Trước khi đồng bộ các workload Ingress, cần xác nhận:
- cert-manager và Traefik đã hoạt động.
- Wildcard DNS trỏ đúng đến public IP của Traefik.
- TCP 80/443 từ Internet đến Traefik được phép.
- Secret `traefik-dashboard-auth` đã tồn tại trong namespace `traefik`.

Các Kustomization của Airflow, Feast, MLflow và Serving hiện đã tham chiếu `base/optional/ingress.yaml`. Khi Argo CD sync các workload, cert-manager sẽ tạo Certificate và thực hiện HTTP-01 challenge.

NetworkPolicy `allow-traefik-to-acme-solver` được khai báo cho bốn namespace workload, chỉ cho phép Pod Traefik truy cập Pod solver mang label `acme.cert-manager.io/http01-solver: "true"` trên TCP 8089. Đây là cổng mặc định của HTTP-01 solver; nếu cert-manager được cấu hình cổng khác, cần cập nhật policy tương ứng.

**Lưu ý:** issuer đang trỏ đến Let's Encrypt Production. Khi thử nghiệm cấu hình challenge lần đầu, nên dùng ACME staging trên một issuer riêng để tránh chạm rate limit production. Có thể bổ sung email vận hành trong trường `spec.acme.email` của ClusterIssuer để nhận thông báo từ Let's Encrypt.

Tạo Secret BasicAuth trước khi bật route. Sau đó kiểm tra:

```bash
kubectl get pods,svc -n traefik
kubectl get ingress -A
kubectl get clusterissuer letsencrypt-student
kubectl get certificates -A
kubectl get certificaterequests -A
kubectl get challenges -A
```

Kết quả mong đợi sau khi Ingress được bật và issuer sẵn sàng:

- Request từ trình duyệt chưa xác thực nhận HTTP 401 và hiển thị hộp thoại yêu cầu BasicAuth.
- Request đã xác thực được chuyển đến Service tương ứng trong cluster qua HTTPS.
- cert-manager tạo các TLS Secret có tên dạng `*-domain-tls` trong namespace của từng ứng dụng.

## 4. Lưu ý bảo mật

- Không expose Kafka, PostgreSQL, Redis, các cổng Ray GCS/client hoặc endpoint nội bộ của operator ra Internet.
- Giữ traffic giữa các ứng dụng trên Kubernetes Service; không sử dụng public hostname cho giao tiếp nội bộ.
- BasicAuth chỉ là lớp kiểm soát truy cập đơn giản, không thay thế SSO hoặc phân quyền theo từng người dùng. Với môi trường production cần mức bảo vệ cao hơn, hãy cân nhắc VPN hoặc identity-aware proxy.
- Không tạo Ingress cho Ray Dashboard/Jobs API.
- Airflow, MLflow và model prediction API dùng chung một BasicAuth; giới hạn người được cấp thông tin xác thực và rotate thông tin xác thực nếu nghi ngờ bị lộ.
