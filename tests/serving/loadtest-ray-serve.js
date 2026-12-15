import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6";

// Chỉ chạy trên môi trường test/student. Không dùng script này để stress production.
const BASE_URL = (__ENV.BASE_URL || "http://localhost:8000").replace(/\/$/, "");
const USER_ID = Number(__ENV.USER_ID || 530834332);
const PRODUCT_ID = Number(__ENV.PRODUCT_ID || 1005073);
const MAX_VUS = Math.max(1, Math.min(Number(__ENV.MAX_VUS || 5), 5));

const appSuccess = new Rate("ray_serve_app_success");
const appFailure = new Rate("ray_serve_app_failure");

export const options = {
  scenarios: {
    ray_serve_ramp_up: {
      executor: "ramping-vus",
      startVUs: 1,
      stages: [
        { duration: "30s", target: 1 },
        { duration: "60s", target: Math.min(2, MAX_VUS) },
        { duration: "60s", target: Math.min(3, MAX_VUS) },
        { duration: "60s", target: MAX_VUS },
        { duration: "30s", target: 0 },
      ],
      gracefulRampDown: "15s",
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.05"],
    http_req_duration: ["p(95)<5000"],
    ray_serve_app_success: ["rate>0.95"],
  },
  userAgent: "easymlops-ray-serve-k6/1.0",
};

const payload = JSON.stringify([
  {
    user_id: USER_ID,
    product_id: PRODUCT_ID,
    user_session: "k6-ray-serve-load-test",
  },
]);

export default function () {
  const response = http.post(`${BASE_URL}/predict`, payload, {
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    timeout: "30s",
    tags: { service: "ray-serve", endpoint: "predict" },
  });

  let body;
  try {
    body = response.json();
  } catch (_) {
    body = null;
  }

  const transportOk = check(response, {
    "HTTP status is 200": (r) => r.status === 200,
    "response is JSON": () => body !== null,
  });
  const inferenceOk = transportOk && body !== null && body.success === true;

  appSuccess.add(inferenceOk);
  appFailure.add(!inferenceOk);

  check(response, {
    "inference succeeded": () => inferenceOk,
    "prediction array returned": () =>
      inferenceOk && Array.isArray(body.predictions) && body.predictions.length > 0,
  });

  // Giữ nhịp tải nhẹ, tránh vòng lặp request liên tục trên cluster Student nhỏ.
  sleep(1);
}
