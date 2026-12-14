# Truy cập nền tảng bằng domain công khai (Student / AKS)

Nền tảng sử dụng Traefik làm điểm vào HTTP(S) công khai duy nhất. Bản ghi DNS wildcard trỏ đến LoadBalancer của Traefik; các đối tượng Ingress định tuyến request đến những Service kiểu ClusterIP trong cluster.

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
- `ray.tungo232.dpdns.org`
- `feast.tungo232.dpdns.org`
- `serving.tungo232.dpdns.org`

Lưu ý: DNS wildcard không đồng nghĩa với chứng chỉ TLS wildcard. cert-manager sử dụng HTTP-01 để cấp một chứng chỉ riêng cho từng hostname.

## 2. Tạo Secret BasicAuth (không commit thông tin xác thực)

Tạo file htpasswd sử dụng bcrypt trên máy local. Thay `USERNAME` bằng tên đăng nhập mong muốn; lệnh sẽ yêu cầu nhập mật khẩu:

```bash
htpasswd -nB USERNAME > users
```

Tạo Secret trực tiếp trong cluster từ file local vừa tạo:

```bash
kubectl create secret generic traefik-dashboard-auth \\
  --namespace traefik \\
  --from-file=users=./users
rm -f users
```

**Không commit** nội dung htpasswd, file local `users`, manifest Secret, mật khẩu hoặc password hash lên Git.

Nếu Secret đã tồn tại và cần cập nhật, chạy lệnh sau trước khi xóa file local:

```bash
kubectl create secret generic traefik-dashboard-auth --namespace traefik --from-file=users=./users --dry-run=client -o yaml | kubectl apply -f -
```

Middleware dùng chung của Traefik có tên `dashboard-auth` và tham chiếu đến Secret này. Tất cả các Ingress công khai được bổ sung trong thay đổi này đều sử dụng middleware đó.

## 3. Triển khai và đồng bộ Argo CD

Sau khi PR được merge, để Argo CD đồng bộ các ứng dụng `traefik`, `edge`, `airflow-support`, `feast`, `mlflow`, `ray` và `serving`.

Hãy tạo Secret BasicAuth trước khi kiểm tra các route Ingress.

Kiểm tra trạng thái triển khai và chứng chỉ:

```bash
kubectl get pods,svc -n traefik
kubectl get ingress -A
kubectl get clusterissuer letsencrypt-prod
kubectl get certificates -A
kubectl get certificaterequests -A
kubectl get challenges -A
```

Kết quả mong đợi:

- Request từ trình duyệt chưa xác thực nhận HTTP 401 và hiển thị hộp thoại yêu cầu BasicAuth.
- Request đã xác thực được chuyển đến Service tương ứng trong cluster qua HTTPS.
- cert-manager tạo các TLS Secret có tên dạng `*-domain-tls` trong namespace của từng ứng dụng.

## 4. Lưu ý bảo mật

- Không expose Kafka, PostgreSQL, Redis, các cổng Ray GCS/client hoặc endpoint nội bộ của operator ra Internet.
- Giữ traffic giữa các ứng dụng trên Kubernetes Service; không sử dụng public hostname cho giao tiếp nội bộ.
- BasicAuth chỉ là lớp kiểm soát truy cập đơn giản, không thay thế SSO hoặc phân quyền theo từng người dùng. Với môi trường production cần mức bảo vệ cao hơn, hãy cân nhắc VPN hoặc identity-aware proxy.
- Ray Dashboard và model prediction API là các giao diện vận hành; giới hạn người được cấp thông tin xác thực và rotate thông tin xác thực nếu nghi ngờ bị lộ.
