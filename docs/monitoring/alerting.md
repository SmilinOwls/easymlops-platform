# Cảnh báo qua Telegram (Student / AKS)

Prometheus đánh giá rule, Alertmanager gửi Telegram. Alert riêng nằm ở `gitops/apps/observability-dashboards/base/platform-alerts.yaml`; các alert về node, ổ đĩa, PVC và CrashLoop là rule mặc định của `kube-prometheus-stack`.

Mỗi tin nhắn có link đến [runbook](../runbooks/alerts.md) tương ứng.

## 1. Tạo bot và lấy chat ID

1. Nhắn `/newbot` cho [@BotFather](https://t.me/BotFather) và lưu token.
2. Nhắn một tin bất kỳ cho bot (hoặc thêm bot vào group rồi nhắn trong group).
3. Lấy `chat.id`; ID của group là số âm:

```bash
read -rsp "Bot token: " BOT_TOKEN; echo
curl -s "https://api.telegram.org/bot$BOT_TOKEN/getUpdates" | jq '.result[].message.chat | {id, type}'
```

## 2. Tạo Secret trong cluster

Chạy từ thư mục gốc repository, cùng terminal với bước trên. Token không được ghi ra đĩa hoặc Git:

```bash
read -rp "Chat ID: " CHAT_ID
sed -e "s|__BOT_TOKEN__|$BOT_TOKEN|" -e "s|__CHAT_ID__|$CHAT_ID|" docs/monitoring/alertmanager-telegram.yaml \
  | kubectl -n monitoring create secret generic alertmanager-telegram \
      --from-file=alertmanager.yaml=/dev/stdin --dry-run=client -o yaml \
  | kubectl apply --server-side -f -
unset BOT_TOKEN
```

Chạy lại lệnh này mỗi khi sửa file mẫu hoặc đổi token. Argo CD không quản lý Secret này.

## 3. Gửi thử

```bash
kubectl -n monitoring exec alertmanager-monitoring-kube-prometheus-alertmanager-0 -c alertmanager -- \
  amtool alert add TestAlert severity=warning namespace=test \
  --annotation=summary="Thử cảnh báo" --alertmanager.url=http://localhost:9093
```

Tin nhắn đến sau khoảng 30 giây. Nếu không có, xem log:

```bash
kubectl -n monitoring logs alertmanager-monitoring-kube-prometheus-alertmanager-0 -c alertmanager --tail=50
```

## 4. Tạm tắt khi bảo trì

```bash
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-alertmanager 9093
```

Mở `http://localhost:9093` và tạo silence. Silence mất khi pod Alertmanager khởi động lại.

## Giới hạn

- Cluster tắt hoặc Prometheus chết thì không có cảnh báo nào. Muốn phát hiện, cần dịch vụ bên ngoài nhận tín hiệu từ alert `Watchdog`.
- Workload bị gỡ hoặc scale về 0 không kích hoạt alert, vì profile student chạy theo pha.
- Chưa có Kafka consumer lag, checkpoint Flink và trạng thái DAG: cần thêm exporter.
- Ngưỡng latency 2000 ms là giá trị khởi đầu, chưa dựa trên load test.
