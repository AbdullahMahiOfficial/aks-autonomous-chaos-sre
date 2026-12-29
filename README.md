# Autonomous Chaos-SRE & Self-Healing Platform on Azure AKS

[![Azure AKS](https://img.shields.io/badge/Azure-AKS-0078D4?style=flat-square&logo=microsoftazure)](https://chaos-sre.iit-ju.tech)
[![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC?style=flat-square&logo=terraform)](terraform/)
[![Observability](https://img.shields.io/badge/Observability-Prometheus%20%26%20Grafana-F46800?style=flat-square&logo=grafana)](https://gra.iit-ju.tech)
[![Live Benchmarks](https://img.shields.io/badge/Live%20Benchmarks-27%20Runs-16A34A?style=flat-square)](benchmarks/chaos-sre-benchmarks.csv)
[![MTTR Reduction](https://img.shields.io/badge/MTTR%20Reduction-77%25-0EA5E9?style=flat-square)](#live-benchmark-results-27-experiments)

A cloud-native chaos engineering, distributed-trace fault localization, and automated self-healing platform deployed on a multi-pool **Azure Kubernetes Service (AKS)** cluster. Provisioned with **Terraform**, isolated with namespace-scoped **RBAC** and **Calico NetworkPolicies**, monitored via **Prometheus + Grafana**, and validated across **27 live chaos experiments**.

| Resource | Link | Access Mode |
| --- | --- | --- |
| **Chaos-SRE Command Center** | [https://chaos-sre.iit-ju.tech](https://chaos-sre.iit-ju.tech) | Public Sandbox UI & API |
| **Live Observability Dashboard** | [https://gra.iit-ju.tech](https://gra.iit-ju.tech) | Anonymous Read-Only Viewer |
| **Raw Benchmark Dataset** | [`CSV`](benchmarks/chaos-sre-benchmarks.csv) / [`JSON`](benchmarks/chaos-sre-benchmarks.json) | 27 Exported AKS Runs |

> **Security Posture:** Grafana is exposed publicly in anonymous read-only `Viewer` mode for live telemetry inspection, while **Prometheus** and **Alertmanager** remain strictly internal `ClusterIP` services following least-privilege principles. No credentials, public IPs, registry names, or tenant identifiers are committed to this repository.

---

## Architecture

![Autonomous Chaos-SRE Architecture on Azure AKS](docs/architecture.svg)

### Core Engineering & Isolation Controls
- **3 Dedicated Node Pools:** `system` (cluster add-ons), `platform` (tainted `workload-tier=platform:NoSchedule` for controller, Ingress, and monitoring), and `chaos` (isolated sandbox workloads).
- **Zero-Blast-Radius RBAC:** The controller uses a namespace-scoped `Role` and `RoleBinding` limited exclusively to `pods` (`get`, `list`, `delete`) and `deployments` (`get`, `list`, `patch`) inside `chaos-sandbox` — no `ClusterRole`.
- **Network Segmentation:** Calico `NetworkPolicy` restricts ingress/egress exclusively to `chaos-sandbox`, `chaos-platform`, `monitoring`, and CoreDNS (`kube-system`).
- **Hardened Runtime:** Non-root containers (`UID/GID 10001`), `PodDisruptionBudget` (`minAvailable: 1`), and pod anti-affinity across nodes.
- **Clean Secret Hygiene:** Environment-specific files (`terraform.tfvars`, state files, `tfplan`, `k8s/local/secrets.env`, local Ingress overrides) are excluded via `.gitignore`.

---

## Live Benchmark Results (27 Experiments)

All metrics were collected live on AKS, persisted to SQLite (`managed-csi` PVC), and exported directly to [`benchmarks/`](benchmarks/).

### Summary by Remediation Mode

| Remediation Mode | Runs | Mean MTTD (s) | Median MTTD (s) | Mean MTTR (s) | Median MTTR (s) | p95 MTTR (s) | Localization Accuracy | Recovery Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `autonomous_rule` | 12 | 3.22 | 2.31 | **5.76** | 6.54 | **8.23** | **100.0%** | **100.0%** |
| `autonomous_ai`\* | 12 | 3.27 | 2.61 | **5.95** | 6.39 | **8.25** | **100.0%** | **100.0%** |
| `manual_baseline`\*\* | 3 | 4.64 | 5.85 | 25.04 | 25.04 | 25.05 | 100.0% | 100.0% |
| **Overall** | **27** | **3.40** | **2.32** | **7.99** | **7.53** | **25.04** | **100.0%** | **100.0%** |

- **Headline Result:** Automated rule-based remediation reduced Mean MTTR from **25.04 s** to **5.76 s** — a **77.0% reduction (4.35x faster recovery)** with **p95 MTTR at 8.23 s**.
- \* **Methodology Transparency (`llm_configured: false`):** To measure an unbiased, zero-network-jitter baseline without external API latency, external LLM calls were intentionally disabled during this benchmark run; `autonomous_ai` executed the built-in telemetry heuristic RCA engine (`5.95 s` vs. `5.76 s`). Optional Azure OpenAI credentials can be mounted via Kubernetes Secret for live LLM post-mortems.
- \*\* **Manual Baseline:** Modeled a conservative **25-second operator alert-acknowledgement and triage delay** across `http_500_storm`, `latency_spike`, and `dependency_blackhole` prior to invoking manual remediation.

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

## Technology Stack

| Layer | Technologies |
| --- | --- |
| **Cloud & IaC** | Azure AKS, Azure Container Registry (ACR), Key Vault, Log Analytics, Storage, Terraform (`azurerm`) |
| **Networking & Edge** | Azure CNI Overlay, Calico NetworkPolicies, NGINX Ingress Controller, Cloudflare Proxy & TLS |
| **Application & Controller** | Python 3.12, FastAPI, Uvicorn, HTTPX, Kubernetes Python Client, SQLite (`managed-csi` PVC) |
| **Observability** | `kube-prometheus-stack` (Prometheus, Alertmanager, Grafana), `ServiceMonitor`, `kube-state-metrics`, `node-exporter` |

---

## Repository Structure

```text
aks-autonomous-chaos-sre/
|-- apps/
|   |-- demo-app/                  # 3-tier checkout service (api-gateway, orders-svc, payments-svc)
|   +-- chaos-controller/          # FastAPI chaos injector, RCA engine, SQLite store & live UI
|-- benchmarks/
|   |-- chaos-sre-benchmarks.csv   # Exported raw dataset (27 runs)
|   +-- chaos-sre-benchmarks.json
|-- docs/
|   +-- architecture.svg           # Platform architecture diagram
|-- k8s/
|   |-- 00-namespaces.yaml         # chaos-platform & chaos-sandbox
|   |-- 01-rbac.yaml               # Least-privilege namespace-scoped Role/RoleBinding
|   |-- 02-network-policies.yaml   # Calico egress/ingress isolation
|   |-- 03-demo-apps.yaml          # 3-tier deployments, Services, PDBs
|   |-- 04-chaos-controller.yaml   # Controller deployment, PVC & Service
|   |-- 05-monitoring-values.yaml  # Helm values for platform-pinned Prometheus/Grafana
|   |-- 06-service-monitors.yaml   # Prometheus ServiceMonitors
|   |-- 07-grafana-dashboard.yaml  # 14-panel provisioned Overview dashboard ConfigMap
|   +-- ingress.local.yaml.example # Template (real hostnames stay in gitignored k8s/local/)
+-- terraform/                     # AKS, VNet, ACR, Key Vault, Storage & Log Analytics IaC
```

---

## Reproduction Guide

1. **Provision Infrastructure**
   - Inside `terraform/`, copy `terraform.tfvars.example` to `terraform.tfvars`, configure region and VM SKUs, then execute `terraform init` and `terraform apply`.
2. **Build & Push Container Images**
   - Run `az acr build` for `apps/demo-app` (`demo-app:v1.0.0`) and `apps/chaos-controller` (`chaos-controller:v1.0.0`) targeting your ACR instance.
3. **Deploy Core Workloads & Security Policies**
   - Generate random `CHAOS_TOKEN` and `ADMIN_TOKEN` into gitignored `k8s/local/secrets.env` and create Kubernetes secrets in `chaos-sandbox` and `chaos-platform`.
   - Render registry references into `k8s/local/rendered/` and apply manifests `00` through `04`.
4. **Install Ingress & Observability Stack**
   - Install `ingress-nginx` and `prometheus-community/kube-prometheus-stack` pinned to the `platform` pool via `k8s/05-monitoring-values.yaml`.
   - Apply `k8s/06-service-monitors.yaml` and `k8s/07-grafana-dashboard.yaml`, then add host-specific Ingress rules locally using `k8s/ingress.local.yaml.example`.
5. **Run Benchmarks & Export Results**
   - Send `POST /api/benchmarks/run-suite` with header `X-Admin-Token` and JSON body `{"repeats": 2}`.
   - Export datasets via `GET /api/benchmarks/export?format=csv` and `GET /api/benchmarks/export?format=json`.
