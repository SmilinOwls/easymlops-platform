# Public domain access (Student / AKS)

The platform uses Traefik as the only public HTTP(S) entry point. The wildcard DNS record points to the Traefik LoadBalancer; individual Ingress objects route requests to ClusterIP Services.

## DNS

Create a wildcard **A** record with your DNS provider:

- Name/host: `*` (or `*.tungo232.dpdns.org`, depending on the provider UI)
- Type: `A`
- Value: the external IPv4 address of the Traefik Service
- TTL: provider default / 300 seconds

Find the address after Traefik is deployed:

```bash
kubectl get svc -n traefik traefik
```

If the chart release uses a different Service name:

```bash
kubectl get svc -n traefik
```

The wildcard DNS record covers these hostnames:

- `airflow.tungo232.dpdns.org`
- `mlflow.tungo232.dpdns.org`
- `ray.tungo232.dpdns.org`
- `feast.tungo232.dpdns.org`
- `serving.tungo232.dpdns.org`

A wildcard DNS record is not the same as a wildcard TLS certificate. cert-manager uses HTTP-01 to issue a separate certificate for each hostname.

## Create the BasicAuth Secret (never commit credentials)

Create a bcrypt htpasswd file locally. Replace the username and enter a strong password when prompted:

```bash
htpasswd -nB USERNAME > users
```

Create the Secret directly in the cluster from that local file:

```bash
kubectl create secret generic traefik-dashboard-auth \
  --namespace traefik \
  --from-file=users=./users
rm -f users
```

Do not commit the htpasswd output, local `users` file, Secret manifest, password, or hash to Git. If the Secret already exists, use `kubectl create secret generic traefik-dashboard-auth --namespace traefik --from-file=users=./users --dry-run=client -o yaml | kubectl apply -f -` before deleting the local file.

The shared Traefik Middleware `dashboard-auth` references this Secret. All public Ingress routes in this change use that middleware.

## Rollout

After merging the PR, let Argo CD sync the `traefik`, `edge`, `airflow-support`, `feast`, `mlflow`, `ray`, and `serving` applications. Create the BasicAuth Secret before testing the Ingress routes.

Check rollout and certificate status:

```bash
kubectl get pods,svc -n traefik
kubectl get ingress -A
kubectl get clusterissuer letsencrypt-prod
kubectl get certificates -A
kubectl get certificaterequests -A
kubectl get challenges -A
```

Expected behavior:

- Unauthenticated browser requests receive HTTP 401 and a BasicAuth prompt.
- Authenticated requests reach the matching in-cluster Service over HTTPS.
- cert-manager creates TLS Secrets named `*-domain-tls` in each application's namespace.

## Security notes

- Do not expose Kafka, PostgreSQL, Redis, Ray GCS/client ports, or internal operator endpoints.
- Keep application-to-application traffic on Kubernetes Services; do not use public hostnames internally.
- BasicAuth is a lightweight access gate, not SSO or per-user authorization. Use VPN / an identity-aware proxy for stronger production access control.
- The Ray Dashboard and model prediction API are operational interfaces; keep their credentials restricted and rotate them if exposed.
