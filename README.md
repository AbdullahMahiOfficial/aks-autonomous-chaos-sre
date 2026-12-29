if ((Split-Path -Leaf (Get-Location)) -eq "terraform") { cd .. }

$fence = ([char]96).ToString() * 3
$readme = @'
# Autonomous Chaos-SRE & Self-Healing Platform on Azure AKS

A cloud-native chaos engineering, distributed-trace fault localization, and automated remediation platform running on a multi-pool **Azure Kubernetes Service (AKS)** cluster. Provisioned with **Terraform**, hardened with namespace-scoped **RBAC** and **Calico NetworkPolicies**, observed via **Prometheus + Grafana**, and validated with **27 reproducible chaos experiments**.

- **Live Command Center:** [https://chaos-sre.iit-ju.tech](https://chaos-sre.iit-ju.tech)
- **Live Observability (Read-Only Grafana):** [https://gra.iit-ju.tech](https://gra.iit-ju.tech)
- **Benchmark Dataset:** [`benchmarks/chaos-sre-benchmarks.csv`](benchmarks/chaos-sre-benchmarks.csv) | [`benchmarks/chaos-sre-benchmarks.json`](benchmarks/chaos-sre-benchmarks.json)

> **Security Note:** Grafana is exposed publicly in anonymous read-only `Viewer` mode for live telemetry inspection, while **Prometheus** and **Alertmanager** remain strictly internal `ClusterIP` services following least-privilege principles. No credentials, public IPs, registry URLs, or tenant identifiers are stored in this repository.

---

## Architecture

__FENCE__mermaid
flowchart LR
    U[User / Reviewer] -->|HTTPS| CF[Cloudflare Edge Proxy]
    CF --> ING[NGINX Ingress Controller<br/>platform pool]

    ING -->|/| CC[Chaos-SRE Controller<br/>chaos-platform ns]
    ING -->|gra subdomain| G[Grafana Read-Only Viewer<br/>monitoring ns]

    subgraph AKS["Azure Kubernetes Service (3 Isolated Node Pools)"]
        subgraph P["platform pool (tainted)"]
            CC --- PVC[(SQLite Benchmark PVC<br/>managed-csi)]
            PROM[Prometheus<br/>Internal ClusterIP]
            AM[Alertmanager<br/>Internal ClusterIP]
            G --> PROM
        end

        subgraph C["chaos pool (chaos-sandbox ns + Calico NetPol)"]
            GW[api-gateway x2] --> ORD[orders-svc x2] --> PAY[payments-svc x2]
        end

        CC -->|Synthetic 3-Tier Probes<br/>& Scoped K8s API Role| C
        PROM -->|10s ServiceMonitor Scrape| CC
        PROM -->|10s ServiceMonitor Scrape| C
    end
__FENCE__

### Key Isolation & Security Controls
- **3 Dedicated Node Pools:** `system` (critical add-ons), `platform` (tainted `workload-tier=platform:NoSchedule` for controller, Ingress, and monitoring), and `chaos` (isolated sandbox microservices).
- **Zero-Blast-Radius RBAC:** The controller uses a namespace-scoped `Role` and `RoleBinding` limited exclusively to `pods` (`get`, `list`, `delete`) and `deployments` (`get`, `list`, `patch`) inside `chaos-sandbox`—no `ClusterRole`.
- **Calico NetworkPolicy:** `isolate-chaos-sandbox` restricts ingress/egress exclusively to `chaos-sandbox`, `chaos-platform`, `monitoring`, and CoreDNS (`kube-system`).
- **Hardened Containers:** All workloads run as non-root (`UID/GID 10001`), backed by `PodDisruptionBudget` (`minAvailable: 1`) and pod anti-affinity across nodes.
- **Git Secret Hygiene:** Environment-specific values (`terraform.tfvars`, state files, `k8s/local/secrets.env`, local Ingress overrides) are strictly excluded via `.gitignore`.

---

## Live Benchmark Results (27 Experiments)

All metrics below were collected live on AKS and persisted to SQLite (`managed-csi` PVC), then exported directly to [`benchmarks/`](benchmarks/).

### Summary by Remediation Mode

| Remediation Mode | Runs | Mean MTTD (s) | Median MTTD (s) | Mean MTTR (s) | Median MTTR (s) | p95 MTTR (s) | Localization Accuracy | Recovery Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `autonomous_rule` | 12 | 3.22 | 2.31 | **5.76** | 6.54 | **8.23** | **100.0%** | **100.0%** |
| `autonomous_ai`\* | 12 | 3.27 | 2.61 | **5.95** | 6.39 | **8.25** | **100.0%** | **100.0%** |
| `manual_baseline`\*\* | 3 | 4.64 | 5.85 | 25.04 | 25.04 | 25.05 | 100.0% | 100.0% |
| **Overall** | **27** | **3.40** | **2.32** | **7.99** | **7.53** | **25.04** | **100.0%** | **100.0%** |

- **`autonomous_rule` vs. `manual_baseline`:** Mean MTTR dropped from **25.04 s** to **5.76 s** — a **77.0% reduction (4.35x faster recovery)**, while keeping p95 MTTR at **8.23 s**.
- \* **Transparency Note (`llm_configured: false`):** To establish an unbiased, zero-network-jitter baseline without external API dependencies, external LLM inference was intentionally disabled during this benchmark run; `autonomous_ai` executed the built-in telemetry-derived deterministic/heuristic RCA engine (resulting in near-parity with `autonomous_rule`: `5.95 s` vs. `5.76 s`). Optional Azure OpenAI credentials can be mounted via `azure-openai-secret` for live LLM post-mortems.
- \*\* **Manual Baseline Methodology:** Simulated a conservative **25-second operator alert-acknowledgement and triage delay** across three fault classes (`http_500_storm`, `latency_spike`, `dependency_blackhole`) prior to triggering manual remediation.

### Breakdown by Fault Scenario

| Fault Scenario | Runs | Mean MTTD (s) | Median MTTD (s) | Mean MTTR (s) | Median MTTR (s) | p95 MTTR (s) | Localization Accuracy | Recovery Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pod_crash` | 4 | 0.80 | 0.80 | 7.68 | 7.53 | 8.14 | 100.0% | 100.0% |
| `http_500_storm` | 5 | 1.91 | 2.19 | 8.32 | 4.01 | 25.05 | 100.0% | 100.0% |
| `memory_pressure` | 4 | 1.96 | 1.97 | 2.59 | 2.59 | 2.95 | 100.0% | 100.0% |
| `cpu_saturation` | 4 | 3.02 | 3.35 | 4.65 | 5.12 | 5.54 | 100.0% | 100.0% |
| `latency_spike` | 5 | 5.42 | 5.13 | 11.07 | 7.55 | 25.04 | 100.0% | 100.0% |
| `dependency_blackhole` | 5 | 6.41 | 6.57 | 11.80 | 8.39 | 25.04 | 100.0% | 100.0% |

---

## Tech Stack
- **Cloud & IaC:** Azure AKS (Kubernetes v1.36), Azure Container Registry (ACR), Azure Key Vault, Log Analytics, Storage, Terraform (`azurerm`)
- **Networking & Edge:** Azure CNI Overlay, Calico NetworkPolicies, NGINX Ingress Controller, Cloudflare Proxy & TLS
- **Services & Controller:** Python 3.12, FastAPI, Uvicorn, HTTPX, Kubernetes Python Client, SQLite (`managed-csi` PVC)
- **Observability:** `kube-prometheus-stack` (Prometheus, Alertmanager, Grafana), `ServiceMonitor` scraping, `kube-state-metrics`, `node-exporter`

---

## Repository Structure

__FENCE__text
aks-autonomous-chaos-sre/
|-- apps/
|   |-- demo-app/                  # 3-tier checkout service (api-gateway, orders-svc, payments-svc)
|   +-- chaos-controller/          # FastAPI chaos injector, RCA engine, SQLite store & live UI
|-- benchmarks/
|   |-- chaos-sre-benchmarks.csv   # Exported raw dataset (27 runs)
|   +-- chaos-sre-benchmarks.json
|-- k8s/
|   |-- 00-namespaces.yaml         # chaos-platform & chaos-sandbox
|   |-- 01-rbac.yaml               # Least-privilege namespace-scoped Role/RoleBinding
|   |-- 02-network-policies.yaml   # Calico egress/ingress isolation
|   |-- 03-demo-apps.yaml          # 3-tier deployments, Services, PDBs
|   |-- 04-chaos-controller.yaml   # Controller deployment, PVC & Service
|   |-- 05-monitoring-values.yaml  # Helm values for platform-pinned Prometheus/Grafana
|   |-- 06-service-monitors.yaml   # Prometheus ServiceMonitors
|   |-- 07-grafana-dashboard.yaml  # Provisioned Overview dashboard ConfigMap
|   +-- ingress.local.yaml.example # Template (real hostnames stay in gitignored k8s/local/)
+-- terraform/                     # AKS, VNet, ACR, Key Vault, Storage & Log Analytics IaC
__FENCE__

---

## Quick Reproduction Steps

1. **Provision Infrastructure**
   - Inside `terraform/`, copy `terraform.tfvars.example` to `terraform.tfvars`, update region and VM SKUs, then run `terraform init` followed by `terraform apply`.
2. **Build & Push Container Images (No local Docker required)**
   - Run `az acr build` for `apps/demo-app` (`demo-app:v1.0.0`) and `apps/chaos-controller` (`chaos-controller:v1.0.0`) targeting your ACR registry.
3. **Deploy Namespaces, Secrets, RBAC, NetworkPolicies & Workloads**
   - Generate random `CHAOS_TOKEN` and `ADMIN_TOKEN` into gitignored `k8s/local/secrets.env` and create Kubernetes secrets in `chaos-sandbox` and `chaos-platform`.
   - Substitute `${ACR_LOGIN_SERVER}` into `k8s/local/rendered/` and apply manifests `00` through `04`.
4. **Install Ingress & Monitoring**
   - Install `ingress-nginx` and `prometheus-community/kube-prometheus-stack` pinned to the `platform` node pool using `k8s/05-monitoring-values.yaml`, then apply `06` and `07`.
   - Configure host-specific Ingress rules locally from `k8s/ingress.local.yaml.example` (inside gitignored `k8s/local/`).
5. **Run Benchmark Suite & Export**
   - Trigger `POST /api/benchmarks/run-suite` with `X-Admin-Token` and payload `{"repeats": 2}`.
   - Export results via `GET /api/benchmarks/export?format=csv` and `format=json`.

---

## Author
**K M Abdulla Al Mamun** - Cloud, DevOps & DevSecOps Engineer
GitHub: [@AbdullahMahiOfficial](https://github.com/AbdullahMahiOfficial)
'@

$readme = $readme.Replace('__FENCE__', $fence)
Set-Content -Path "README.md" -Value $readme -Encoding UTF8
Get-Item "README.md" | Select-Object Name, Length