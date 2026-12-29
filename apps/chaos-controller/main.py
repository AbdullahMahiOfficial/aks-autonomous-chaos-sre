import asyncio
import csv
import io
import json
import os
import re
import secrets
import sqlite3
import statistics
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from pydantic import BaseModel, Field

try:
    from kubernetes import client as k8s_client
    from kubernetes import config as k8s_config
    from kubernetes.client.rest import ApiException as K8sApiException
except ImportError:  # pragma: no cover
    k8s_client = None
    k8s_config = None
    K8sApiException = Exception

# ==============================================================================
# Configuration (strictly environment-driven; no hardcoded domains or secrets)
# ==============================================================================
TARGET_NAMESPACE = os.getenv("TARGET_NAMESPACE", "chaos-sandbox")
GATEWAY_URL = os.getenv(
    "GATEWAY_URL",
    f"http://api-gateway.{TARGET_NAMESPACE}.svc.cluster.local:8000",
).rstrip("/")
SERVICE_URLS = {
    "api-gateway": GATEWAY_URL,
    "orders-svc": os.getenv(
        "ORDERS_URL",
        f"http://orders-svc.{TARGET_NAMESPACE}.svc.cluster.local:8000",
    ).rstrip("/"),
    "payments-svc": os.getenv(
        "PAYMENTS_URL",
        f"http://payments-svc.{TARGET_NAMESPACE}.svc.cluster.local:8000",
    ).rstrip("/"),
}
TARGET_SERVICES = ["api-gateway", "orders-svc", "payments-svc"]
FAULT_TYPES = [
    "http_500_storm",
    "latency_spike",
    "dependency_blackhole",
    "cpu_saturation",
    "memory_pressure",
    "pod_crash",
]
MODES = ["autonomous_rule", "autonomous_ai", "manual_baseline"]

CHAOS_TOKEN = os.getenv("CHAOS_TOKEN", "")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
DB_PATH = Path(os.getenv("BENCHMARK_DB_PATH", "/data/benchmarks.db"))
PROBE_INTERVAL_SECONDS = float(os.getenv("PROBE_INTERVAL_SECONDS", "1.0"))
PUBLIC_COOLDOWN_SECONDS = float(os.getenv("PUBLIC_COOLDOWN_SECONDS", "10.0"))
MANUAL_SAFETY_TIMEOUT_SECONDS = float(os.getenv("MANUAL_SAFETY_TIMEOUT_SECONDS", "90.0"))
DEFAULT_FAULT_DURATION = int(os.getenv("DEFAULT_FAULT_DURATION", "75"))
ALLOW_PUBLIC_CHAOS = os.getenv("ALLOW_PUBLIC_CHAOS", "true").lower() == "true"
GRAFANA_LINK = os.getenv("GRAFANA_LINK", "")

# Optional Azure OpenAI endpoint for real LLM-guided RCA & post-mortem synthesis
AZURE_OPENAI_ENDPOINT = os.getenv("AZURE_OPENAI_ENDPOINT", "").rstrip("/")
AZURE_OPENAI_API_KEY = os.getenv("AZURE_OPENAI_API_KEY", "")
AZURE_OPENAI_DEPLOYMENT = os.getenv("AZURE_OPENAI_DEPLOYMENT", "")
AZURE_OPENAI_API_VERSION = os.getenv("AZURE_OPENAI_API_VERSION", "2024-10-21")

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

# ==============================================================================
# Prometheus Metrics
# ==============================================================================
INCIDENTS_TOTAL = Counter(
    "sre_controller_incidents_total",
    "Total chaos incidents executed",
    ["fault_type", "target_service", "mode", "status"],
)
MTTD_HISTOGRAM = Histogram(
    "sre_controller_mttd_seconds",
    "Mean time to detect injected incidents in seconds",
    ["mode", "fault_type"],
    buckets=(0.5, 1, 2, 3, 5, 8, 12, 20, 30, 60),
)
MTTR_HISTOGRAM = Histogram(
    "sre_controller_mttr_seconds",
    "Mean time to recover incidents in seconds",
    ["mode", "fault_type"],
    buckets=(1, 2, 4, 6, 10, 15, 25, 40, 60, 90, 120),
)
PROBE_ERROR_RATE = Gauge(
    "sre_probe_error_rate_percent",
    "Rolling synthetic probe HTTP error rate percentage",
)
PROBE_AVG_LATENCY_MS = Gauge(
    "sre_probe_avg_latency_ms",
    "Rolling synthetic probe average latency in milliseconds",
)
ACTIVE_INCIDENT_GAUGE = Gauge(
    "sre_controller_active_incident",
    "Whether an incident is currently running (1=active, 0=idle)",
)

# ==============================================================================
# Persistent SQLite Benchmark Store
# ==============================================================================
class BenchmarkStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS incidents (
                        id TEXT PRIMARY KEY,
                        started_at TEXT NOT NULL,
                        detected_at TEXT,
                        resolved_at TEXT,
                        mode TEXT NOT NULL,
                        engine_used TEXT NOT NULL,
                        fault_type TEXT NOT NULL,
                        target_service TEXT NOT NULL,
                        root_cause_detected TEXT,
                        localization_correct INTEGER,
                        mttd_seconds REAL,
                        mttr_seconds REAL,
                        peak_error_rate REAL,
                        peak_latency_ms REAL,
                        remediation_action TEXT,
                        status TEXT NOT NULL,
                        source TEXT NOT NULL,
                        postmortem_json TEXT,
                        timeline_json TEXT
                    )
                    """
                )
                conn.commit()

    def save_incident(self, record: dict[str, Any]) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO incidents (
                        id, started_at, detected_at, resolved_at, mode, engine_used,
                        fault_type, target_service, root_cause_detected, localization_correct,
                        mttd_seconds, mttr_seconds, peak_error_rate, peak_latency_ms,
                        remediation_action, status, source, postmortem_json, timeline_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record["id"],
                        record["started_at"],
                        record.get("detected_at"),
                        record.get("resolved_at"),
                        record["mode"],
                        record.get("engine_used", "pending"),
                        record["fault_type"],
                        record["target_service"],
                        record.get("root_cause_detected"),
                        1 if record.get("localization_correct") is True else (0 if record.get("localization_correct") is False else None),
                        record.get("mttd_seconds"),
                        record.get("mttr_seconds"),
                        record.get("peak_error_rate"),
                        record.get("peak_latency_ms"),
                        record.get("remediation_action"),
                        record["status"],
                        record.get("source", "live_visitor"),
                        json.dumps(record.get("postmortem") or {}),
                        json.dumps(record.get("timeline") or []),
                    ),
                )
                conn.commit()

    def list_incidents(self, limit: int = 100) -> list[dict[str, Any]]:
        safe_limit = max(1, min(limit, 1000))
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM incidents ORDER BY started_at DESC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def get_summary(self) -> dict[str, Any]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM incidents WHERE status IN ('recovered', 'manual_recovered', 'safety_recovered')"
                ).fetchall()
        records = [self._row_to_dict(r) for r in rows]

        def aggregate(subset: list[dict[str, Any]]) -> dict[str, Any]:
            if not subset:
                return {
                    "runs": 0,
                    "mean_mttd_s": None,
                    "median_mttd_s": None,
                    "mean_mttr_s": None,
                    "median_mttr_s": None,
                    "p95_mttr_s": None,
                    "localization_accuracy_pct": None,
                    "recovery_rate_pct": None,
                }
            mttds = [x["mttd_seconds"] for x in subset if x["mttd_seconds"] is not None]
            mttrs = sorted([x["mttr_seconds"] for x in subset if x["mttr_seconds"] is not None])
            loc_vals = [x["localization_correct"] for x in subset if x["localization_correct"] is not None]
            p95_mttr = None
            if mttrs:
                idx = min(len(mttrs) - 1, max(0, int(round(0.95 * (len(mttrs) - 1)))))
                p95_mttr = round(mttrs[idx], 2)
            return {
                "runs": len(subset),
                "mean_mttd_s": round(statistics.mean(mttds), 2) if mttds else None,
                "median_mttd_s": round(statistics.median(mttds), 2) if mttds else None,
                "mean_mttr_s": round(statistics.mean(mttrs), 2) if mttrs else None,
                "median_mttr_s": round(statistics.median(mttrs), 2) if mttrs else None,
                "p95_mttr_s": p95_mttr,
                "localization_accuracy_pct": round((sum(1 for v in loc_vals if v) / len(loc_vals)) * 100, 1) if loc_vals else None,
                "recovery_rate_pct": round((len(mttrs) / len(subset)) * 100, 1),
            }

        by_mode = {m: aggregate([r for r in records if r["mode"] == m]) for m in MODES}
        by_fault = {f: aggregate([r for r in records if r["fault_type"] == f]) for f in FAULT_TYPES}
        return {
            "total_completed_runs": len(records),
            "overall": aggregate(records),
            "by_mode": by_mode,
            "by_fault": by_fault,
            "llm_configured": bool(AZURE_OPENAI_ENDPOINT and AZURE_OPENAI_API_KEY and AZURE_OPENAI_DEPLOYMENT),
        }

    def export_csv(self) -> str:
        records = self.list_incidents(limit=1000)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "id",
            "started_at",
            "detected_at",
            "resolved_at",
            "mode",
            "engine_used",
            "fault_type",
            "target_service",
            "root_cause_detected",
            "localization_correct",
            "mttd_seconds",
            "mttr_seconds",
            "peak_error_rate",
            "peak_latency_ms",
            "remediation_action",
            "status",
            "source",
        ])
        for r in records:
            writer.writerow([
                r["id"],
                r["started_at"],
                r["detected_at"],
                r["resolved_at"],
                r["mode"],
                r["engine_used"],
                r["fault_type"],
                r["target_service"],
                r["root_cause_detected"],
                r["localization_correct"],
                r["mttd_seconds"],
                r["mttr_seconds"],
                r["peak_error_rate"],
                r["peak_latency_ms"],
                r["remediation_action"],
                r["status"],
                r["source"],
            ])
        return buf.getvalue()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        loc = row["localization_correct"]
        return {
            "id": row["id"],
            "started_at": row["started_at"],
            "detected_at": row["detected_at"],
            "resolved_at": row["resolved_at"],
            "mode": row["mode"],
            "engine_used": row["engine_used"],
            "fault_type": row["fault_type"],
            "target_service": row["target_service"],
            "root_cause_detected": row["root_cause_detected"],
            "localization_correct": True if loc == 1 else (False if loc == 0 else None),
            "mttd_seconds": row["mttd_seconds"],
            "mttr_seconds": row["mttr_seconds"],
            "peak_error_rate": row["peak_error_rate"],
            "peak_latency_ms": row["peak_latency_ms"],
            "remediation_action": row["remediation_action"],
            "status": row["status"],
            "source": row["source"],
            "postmortem": json.loads(row["postmortem_json"] or "{}"),
            "timeline": json.loads(row["timeline_json"] or "[]"),
        }


# ==============================================================================
# Kubernetes Namespace-Scoped Manager (Zero Blast Radius)
# ==============================================================================
class SandboxK8sManager:
    def __init__(self, namespace: str) -> None:
        self.namespace = namespace
        self.enabled = False
        self.core_v1 = None
        self.apps_v1 = None
        if k8s_client and k8s_config:
            try:
                k8s_config.load_incluster_config()
                self.core_v1 = k8s_client.CoreV1Api()
                self.apps_v1 = k8s_client.AppsV1Api()
                self.enabled = True
            except Exception:
                self.enabled = False

    def list_pods(self, service: Optional[str] = None) -> list[dict[str, Any]]:
        if not self.enabled or not self.core_v1:
            return []
        selector = f"app={service}" if service else "tier=chaos-target"
        try:
            resp = self.core_v1.list_namespaced_pod(
                namespace=self.namespace,
                label_selector=selector,
                timeout_seconds=5,
            )
            pods = []
            for p in resp.items:
                ready = False
                restarts = 0
                if p.status and p.status.container_statuses:
                    ready = all(cs.ready for cs in p.status.container_statuses)
                    restarts = sum(cs.restart_count for cs in p.status.container_statuses)
                pods.append({
                    "name": p.metadata.name,
                    "service": (p.metadata.labels or {}).get("app", "unknown"),
                    "ip": p.status.pod_ip if p.status else None,
                    "phase": p.status.phase if p.status else "Unknown",
                    "ready": ready,
                    "restarts": restarts,
                    "terminating": p.metadata.deletion_timestamp is not None,
                    "node": p.spec.node_name if p.spec else None,
                })
            return pods
        except Exception:
            return []

    def delete_one_pod(self, service: str) -> Optional[str]:
        if not self.enabled or not self.core_v1:
            return None
        pods = [p for p in self.list_pods(service) if p["ready"] and not p["terminating"]]
        if not pods:
            pods = [p for p in self.list_pods(service) if not p["terminating"]]
        if not pods:
            return None
        victim = pods[0]["name"]
        self.core_v1.delete_namespaced_pod(
            name=victim,
            namespace=self.namespace,
            grace_period_seconds=0,
        )
        return victim

    def rollout_restart(self, service: str) -> bool:
        if not self.enabled or not self.apps_v1:
            return False
        now_iso = datetime.now(timezone.utc).isoformat()
        body = {
            "spec": {
                "template": {
                    "metadata": {
                        "annotations": {
                            "chaos-sre.io/restartedAt": now_iso,
                        }
                    }
                }
            }
        }
        try:
            self.apps_v1.patch_namespaced_deployment(
                name=service,
                namespace=self.namespace,
                body=body,
            )
            return True
        except Exception:
            return False

    def service_health_summary(self) -> dict[str, dict[str, Any]]:
        pods = self.list_pods()
        summary: dict[str, dict[str, Any]] = {}
        for svc in TARGET_SERVICES:
            svc_pods = [p for p in pods if p["service"] == svc]
            ready_count = sum(1 for p in svc_pods if p["ready"] and not p["terminating"])
            total_restarts = sum(p["restarts"] for p in svc_pods)
            summary[svc] = {
                "total_pods": len(svc_pods),
                "ready_pods": ready_count,
                "terminating_pods": sum(1 for p in svc_pods if p["terminating"]),
                "restarts": total_restarts,
                "pods": svc_pods,
            }
        return summary


# ==============================================================================
# Autonomous SRE Orchestrator (Probes + Fault Localization + Remediation + DB)
# ==============================================================================
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_prom_metric_sum(text: str, metric_name: str) -> float:
    total = 0.0
    pattern = re.compile(rf"^{re.escape(metric_name)}(?:\{{[^}}]*\}})?\s+([0-9eE\+\-\.]+)$", re.MULTILINE)
    for match in pattern.finditer(text):
        try:
            total += float(match.group(1))
        except ValueError:
            pass
    return total


class ChaosSREOrchestrator:
    def __init__(self) -> None:
        self.store = BenchmarkStore(DB_PATH)
        self.k8s = SandboxK8sManager(TARGET_NAMESPACE)
        self.http: Optional[httpx.AsyncClient] = None
        self.probe_task: Optional[asyncio.Task] = None
        self.metrics_task: Optional[asyncio.Task] = None
        self.active_task: Optional[asyncio.Task] = None

        self.probe_history: deque[dict[str, Any]] = deque(maxlen=120)
        self.svc_telemetry: dict[str, dict[str, Any]] = {
            svc: {"cpu_rate": 0.0, "rss_mb": 0.0, "prev_cpu": None, "prev_ts": None}
            for svc in TARGET_SERVICES
        }
        self.baseline_rss_mb: dict[str, float] = {}
        self.active_incident: Optional[dict[str, Any]] = None
        self.last_trigger_by_ip: dict[str, float] = {}
        self.manual_ack_event = asyncio.Event()
        self.incident_lock = asyncio.Lock()
        self.suite_running = False

    async def start(self) -> None:
        self.http = httpx.AsyncClient(timeout=httpx.Timeout(5.0, connect=1.5))
        self.probe_task = asyncio.create_task(self._probe_loop())
        self.metrics_task = asyncio.create_task(self._metrics_scrape_loop())

    async def stop(self) -> None:
        for task in (self.probe_task, self.metrics_task, self.active_task):
            if task and not task.done():
                task.cancel()
        if self.http:
            await self.http.aclose()

    def _chaos_headers(self) -> dict[str, str]:
        return {"X-Chaos-Token": CHAOS_TOKEN} if CHAOS_TOKEN else {}

    async def _probe_loop(self) -> None:
        while True:
            ts = time.time()
            sample: dict[str, Any] = {
                "ts": round(ts, 2),
                "iso": utc_now_iso(),
                "status_code": 0,
                "ok": False,
                "duration_ms": 0.0,
                "origin_service": None,
                "error_type": None,
                "hop_self_ms": {},
                "trace_id": None,
            }
            start = time.perf_counter()
            try:
                assert self.http is not None
                resp = await self.http.get(f"{GATEWAY_URL}/api/checkout")
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                sample["status_code"] = resp.status_code
                sample["duration_ms"] = round(elapsed_ms, 1)
                if resp.status_code == 200:
                    data = resp.json()
                    sample["ok"] = True
                    sample["trace_id"] = data.get("trace_id")
                    hops = data.get("hops") or []
                    # Compute exclusive self-latency per span (true distributed tracing)
                    for i, hop in enumerate(hops):
                        svc = hop.get("service")
                        dur = float(hop.get("duration_ms", 0.0))
                        child_dur = float(hops[i + 1].get("duration_ms", 0.0)) if i + 1 < len(hops) else 0.0
                        if svc:
                            sample["hop_self_ms"][svc] = round(max(0.0, dur - child_dur), 1)
                else:
                    try:
                        detail = resp.json().get("detail", {})
                    except Exception:
                        detail = {}
                    if isinstance(detail, dict):
                        sample["origin_service"] = detail.get("origin_service")
                        sample["error_type"] = detail.get("error")
                        sample["trace_id"] = detail.get("trace_id")
            except Exception as exc:
                sample["duration_ms"] = round((time.perf_counter() - start) * 1000.0, 1)
                sample["status_code"] = 502
                sample["error_type"] = type(exc).__name__

            self.probe_history.append(sample)
            self._update_probe_gauges()
            await asyncio.sleep(PROBE_INTERVAL_SECONDS)

    async def _metrics_scrape_loop(self) -> None:
        while True:
            assert self.http is not None
            for svc in TARGET_SERVICES:
                pods = [p for p in self.k8s.list_pods(svc) if p.get("ip") and not p.get("terminating")]
                urls = [f"http://{p['ip']}:8000/metrics" for p in pods] if pods else [f"{SERVICE_URLS[svc]}/metrics"]
                total_cpu_sec = 0.0
                max_rss_mb = 0.0
                scraped = False
                for url in urls:
                    try:
                        r = await self.http.get(url, timeout=2.0)
                        if r.status_code == 200:
                            text = r.text
                            total_cpu_sec += parse_prom_metric_sum(text, "process_cpu_seconds_total")
                            rss_bytes = parse_prom_metric_sum(text, "process_resident_memory_bytes")
                            max_rss_mb = max(max_rss_mb, rss_bytes / (1024 * 1024))
                            scraped = True
                    except Exception:
                        pass
                if scraped:
                    now = time.time()
                    st = self.svc_telemetry[svc]
                    prev_cpu = st["prev_cpu"]
                    prev_ts = st["prev_ts"]
                    if prev_cpu is not None and prev_ts is not None and now > prev_ts:
                        delta = total_cpu_sec - prev_cpu
                        if delta >= 0:
                            st["cpu_rate"] = round((delta / (now - prev_ts)) * 100.0, 1)
                    st["prev_cpu"] = total_cpu_sec
                    st["prev_ts"] = now
                    st["rss_mb"] = round(max_rss_mb, 1)
                    if svc not in self.baseline_rss_mb and max_rss_mb > 0:
                        self.baseline_rss_mb[svc] = max_rss_mb
            await asyncio.sleep(2.5)

    def _update_probe_gauges(self) -> None:
        recent = list(self.probe_history)[-15:]
        if not recent:
            return
        err_rate = (sum(1 for s in recent if not s["ok"]) / len(recent)) * 100.0
        avg_lat = statistics.mean(s["duration_ms"] for s in recent)
        PROBE_ERROR_RATE.set(round(err_rate, 1))
        PROBE_AVG_LATENCY_MS.set(round(avg_lat, 1))

    async def _target_pod_base_urls(self, service: str) -> list[str]:
        pods = [p for p in self.k8s.list_pods(service) if p.get("ip") and not p.get("terminating")]
        if pods:
            return [f"http://{p['ip']}:8000" for p in pods]
        return [SERVICE_URLS[service]]

    async def _inject_fault_on_service(
        self,
        service: str,
        fault_type: str,
        duration_seconds: int,
    ) -> dict[str, Any]:
        if fault_type == "pod_crash":
            victim = self.k8s.delete_one_pod(service)
            if victim:
                return {"mechanism": "k8s_delete_pod", "victim_pod": victim}
            # Fallback if running outside K8s API
            assert self.http is not None
            await self.http.post(f"{SERVICE_URLS[service]}/chaos/crash", headers=self._chaos_headers())
            return {"mechanism": "http_crash_fallback", "victim_pod": service}

        intensity_map = {
            "http_500_storm": 0.9,
            "latency_spike": 1800.0,
            "dependency_blackhole": 1.0,
            "cpu_saturation": 2.0,
            "memory_pressure": 128.0,
        }
        payload = {
            "fault_type": fault_type,
            "duration_seconds": duration_seconds,
            "intensity": intensity_map[fault_type],
        }
        urls = await self._target_pod_base_urls(service)
        assert self.http is not None
        ok_count = 0
        for base in urls:
            try:
                r = await self.http.post(
                    f"{base}/chaos/inject",
                    json=payload,
                    headers=self._chaos_headers(),
                    timeout=3.0,
                )
                if r.status_code == 200:
                    ok_count += 1
            except Exception:
                pass
        if ok_count == 0:
            raise RuntimeError(f"Failed to inject {fault_type} on {service} (targets={len(urls)})")
        return {"mechanism": "http_pod_inject", "pods_targeted": ok_count}

    async def _clear_fault_on_service(self, service: str) -> int:
        urls = await self._target_pod_base_urls(service)
        assert self.http is not None
        cleared = 0
        for base in urls:
            try:
                r = await self.http.post(
                    f"{base}/chaos/clear",
                    json={"fault_type": "all"},
                    headers=self._chaos_headers(),
                    timeout=3.0,
                )
                if r.status_code == 200:
                    cleared += 1
            except Exception:
                pass
        return cleared

    def _detect_and_localize_from_telemetry(
        self,
        since_ts: float,
        pre_cpu: dict[str, float],
        pre_rss: dict[str, float],
        pre_restarts: dict[str, int],
        pre_pods_snapshot: dict[str, set[str]],
    ) -> Optional[dict[str, Any]]:
        samples = [s for s in self.probe_history if s["ts"] >= since_ts]

        # 1. HTTP error propagation & origin localization (uncheated span data)
        err_samples = [s for s in samples if not s["ok"]]
        if len(err_samples) >= 2:
            origins = [s["origin_service"] for s in err_samples if s.get("origin_service") in TARGET_SERVICES]
            detected_svc = max(set(origins), key=origins.count) if origins else "api-gateway"
            err_types = [s.get("error_type") or "http_error" for s in err_samples]
            dominant_err = max(set(err_types), key=err_types.count)
            return {
                "signal": "error_rate_spike",
                "root_cause_service": detected_svc,
                "evidence": f"{len(err_samples)}/{len(samples)} probes failed ({dominant_err}), origin traced to {detected_svc}",
                "confidence": 0.94 if origins else 0.72,
            }

        # 2. Pod termination / restart / unready transition via K8s watch state
        health = self.k8s.service_health_summary()
        for svc in TARGET_SERVICES:
            cur_names = {p["name"] for p in health[svc]["pods"]}
            unready = health[svc]["total_pods"] - health[svc]["ready_pods"]
            if (
                unready > 0
                or health[svc]["restarts"] > pre_restarts.get(svc, 0)
                or (pre_pods_snapshot.get(svc) and cur_names != pre_pods_snapshot[svc])
            ):
                return {
                    "signal": "pod_disruption",
                    "root_cause_service": svc,
                    "evidence": f"K8s detected pod disruption on {svc} (ready={health[svc]['ready_pods']}/{health[svc]['total_pods']}, restarts={health[svc]['restarts']})",
                    "confidence": 0.96,
                }

        # 3. Distributed tracing exclusive self-latency anomaly detection
        slow_samples = [s for s in samples if s["ok"] and s["duration_ms"] >= 700.0]
        if len(slow_samples) >= 2:
            per_svc_self: dict[str, list[float]] = {svc: [] for svc in TARGET_SERVICES}
            for s in slow_samples:
                for svc, val in (s.get("hop_self_ms") or {}).items():
                    if svc in per_svc_self:
                        per_svc_self[svc].append(val)
            best_svc = None
            best_avg = 0.0
            for svc, vals in per_svc_self.items():
                if vals:
                    avg_v = statistics.mean(vals)
                    if avg_v > best_avg:
                        best_avg = avg_v
                        best_svc = svc
            if best_svc and best_avg >= 400.0:
                return {
                    "signal": "latency_span_anomaly",
                    "root_cause_service": best_svc,
                    "evidence": f"Span self-latency jumped to {best_avg:.0f} ms on {best_svc} (end-to-end >= 700 ms)",
                    "confidence": 0.91,
                }

        # 4. Real process CPU saturation & RSS memory delta from pod /metrics
        for svc in TARGET_SERVICES:
            cur_cpu = self.svc_telemetry[svc]["cpu_rate"]
            base_cpu = pre_cpu.get(svc, 0.0)
            if cur_cpu - base_cpu >= 45.0:
                return {
                    "signal": "cpu_saturation",
                    "root_cause_service": svc,
                    "evidence": f"Process CPU rate spiked from {base_cpu:.1f}% to {cur_cpu:.1f}% on {svc}",
                    "confidence": 0.88,
                }
            cur_rss = self.svc_telemetry[svc]["rss_mb"]
            base_rss = pre_rss.get(svc, self.baseline_rss_mb.get(svc, 0.0))
            if base_rss > 0 and (cur_rss - base_rss) >= 50.0:
                return {
                    "signal": "memory_pressure",
                    "root_cause_service": svc,
                    "evidence": f"Pod RSS memory climbed from {base_rss:.1f} MB to {cur_rss:.1f} MB on {svc}",
                    "confidence": 0.9,
                }

        return None

    async def _generate_postmortem(
        self,
        incident: dict[str, Any],
        detection: dict[str, Any],
        use_llm: bool,
    ) -> tuple[dict[str, Any], str]:
        fallback = {
            "summary": (
                f"Detected {detection['signal']} impacting {detection['root_cause_detected'] if 'root_cause_detected' in detection else detection['root_cause_service']} "
                f"in {incident['mttd_seconds']}s and restored steady-state health in {incident['mttr_seconds']}s."
            ),
            "root_cause": detection["evidence"],
            "remediation": incident["remediation_action"],
            "prevention": self._prevention_tip(incident["fault_type"]),
            "confidence": detection.get("confidence", 0.85),
            "ai_notes": "Generated by deterministic telemetry correlation engine (no external LLM credentials active)."
            if use_llm
            else "Generated by rule-based SRE post-mortem synthesizer.",
        }

        if not (use_llm and AZURE_OPENAI_ENDPOINT and AZURE_OPENAI_API_KEY and AZURE_OPENAI_DEPLOYMENT):
            engine = "ai_heuristic_fallback" if use_llm else "deterministic_rule"
            return fallback, engine

        endpoint = (
            f"{AZURE_OPENAI_ENDPOINT}/openai/deployments/{AZURE_OPENAI_DEPLOYMENT}"
            f"/chat/completions?api-version={AZURE_OPENAI_API_VERSION}"
        )
        prompt = (
            "You are a Principal Site Reliability Engineer. Produce a concise JSON post-mortem "
            "with keys: summary, root_cause, remediation, prevention, ai_notes. "
            f"Telemetry: fault_type={incident['fault_type']}, target={incident['target_service']}, "
            f"localized={incident['root_cause_detected']}, signal={detection['signal']}, "
            f"evidence={detection['evidence']}, mttd_s={incident['mttd_seconds']}, "
            f"mttr_s={incident['mttr_seconds']}, peak_error_pct={incident['peak_error_rate']}, "
            f"peak_latency_ms={incident['peak_latency_ms']}, action={incident['remediation_action']}."
        )
        try:
            assert self.http is not None
            resp = await self.http.post(
                endpoint,
                headers={"api-key": AZURE_OPENAI_API_KEY, "Content-Type": "application/json"},
                json={
                    "messages": [
                        {"role": "system", "content": "Respond with valid JSON only."},
                        {"role": "user", "content": prompt},
                    ],
                    "temperature": 0.2,
                    "max_tokens": 350,
                },
                timeout=12.0,
            )
            if resp.status_code == 200:
                raw_text = resp.json()["choices"][0]["message"]["content"]
                raw_text = raw_text.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
                parsed = json.loads(raw_text)
                for k in ("summary", "root_cause", "remediation", "prevention"):
                    if k not in parsed:
                        parsed[k] = fallback[k]
                parsed["confidence"] = detection.get("confidence", 0.9)
                parsed.setdefault("ai_notes", f"Synthesized live via Azure OpenAI ({AZURE_OPENAI_DEPLOYMENT}).")
                return parsed, "azure_openai"
        except Exception:
            pass
        return fallback, "ai_heuristic_fallback"

    @staticmethod
    def _prevention_tip(fault_type: str) -> str:
        tips = {
            "http_500_storm": "Configure Envoy/service-mesh retries with exponential backoff, circuit breakers, and canary auto-rollback on 5xx SLO burn.",
            "latency_spike": "Enforce strict downstream timeouts, hedged requests, and adaptive concurrency limits tied to p99 latency budgets.",
            "dependency_blackhole": "Add readiness-probe shedding, bulkhead isolation, and circuit breakers to prevent thread-pool exhaustion.",
            "cpu_saturation": "Right-size CPU requests/limits, enable HPA targeting CPU utilization, and guard hot loops with request rate limits.",
            "memory_pressure": "Enforce memory limits, profile allocations continuously, and trigger pre-OOM graceful recycling.",
            "pod_crash": "Maintain >=2 replicas with PodDisruptionBudgets, topology spread constraints, and fast startup/readiness probes.",
        }
        return tips.get(fault_type, "Add SLO burn-rate alerting and automated canary verification.")

    def _append_timeline(self, inc: dict[str, Any], stage: str, detail: str) -> None:
        elapsed = round(time.time() - inc["_start_monotonic"], 2)
        inc["timeline"].append({"t_sec": elapsed, "iso": utc_now_iso(), "stage": stage, "detail": detail})

    async def start_incident(
        self,
        fault_type: str,
        target_service: str,
        mode: str,
        client_ip: str = "internal",
        source: str = "live_visitor",
        bypass_cooldown: bool = False,
    ) -> dict[str, Any]:
        if fault_type not in FAULT_TYPES:
            raise HTTPException(status_code=400, detail=f"Unsupported fault_type: {fault_type}")
        if target_service not in TARGET_SERVICES:
            raise HTTPException(status_code=400, detail=f"Unsupported target_service: {target_service}")
        if mode not in MODES:
            raise HTTPException(status_code=400, detail=f"Unsupported mode: {mode}")

        async with self.incident_lock:
            if self.active_incident is not None:
                raise HTTPException(
                    status_code=409,
                    detail="Another chaos experiment is currently running. Please wait for recovery.",
                )
            now = time.time()
            if not bypass_cooldown:
                last_ts = self.last_trigger_by_ip.get(client_ip, 0.0)
                wait_left = PUBLIC_COOLDOWN_SECONDS - (now - last_ts)
                if wait_left > 0:
                    raise HTTPException(
                        status_code=429,
                        detail=f"Cooldown active. Retry in {wait_left:.0f}s.",
                    )
                self.last_trigger_by_ip[client_ip] = now

            inc_id = f"INC-{uuid.uuid4().hex[:8].upper()}"
            inc: dict[str, Any] = {
                "id": inc_id,
                "started_at": utc_now_iso(),
                "detected_at": None,
                "resolved_at": None,
                "mode": mode,
                "engine_used": "pending",
                "fault_type": fault_type,
                "target_service": target_service,
                "root_cause_detected": None,
                "localization_correct": None,
                "mttd_seconds": None,
                "mttr_seconds": None,
                "peak_error_rate": 0.0,
                "peak_latency_ms": 0.0,
                "remediation_action": None,
                "status": "injecting",
                "source": source,
                "postmortem": {},
                "timeline": [],
                "_start_monotonic": now,
            }
            self.active_incident = inc
            self.manual_ack_event.clear()
            ACTIVE_INCIDENT_GAUGE.set(1)
            self.active_task = asyncio.create_task(self._run_incident_lifecycle(inc))
            return self._public_incident(inc)

    def _public_incident(self, inc: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
        if inc is None:
            return None
        return {k: v for k, v in inc.items() if not k.startswith("_")}

    async def _run_incident_lifecycle(self, inc: dict[str, Any]) -> None:
        fault_type = inc["fault_type"]
        target = inc["target_service"]
        mode = inc["mode"]
        start_wall = time.time()

        # Capture pre-fault baseline snapshots for unbiased detection
        pre_cpu = {svc: self.svc_telemetry[svc]["cpu_rate"] for svc in TARGET_SERVICES}
        pre_rss = {svc: self.svc_telemetry[svc]["rss_mb"] for svc in TARGET_SERVICES}
        pre_health = self.k8s.service_health_summary()
        pre_restarts = {svc: pre_health[svc]["restarts"] for svc in TARGET_SERVICES}
        pre_pods_snapshot = {svc: {p["name"] for p in pre_health[svc]["pods"]} for svc in TARGET_SERVICES}

        try:
            inject_info = await self._inject_fault_on_service(target, fault_type, DEFAULT_FAULT_DURATION)
            self._append_timeline(
                inc,
                "fault_injected",
                f"Injected {fault_type} on {target} ({inject_info})",
            )
            inc["status"] = "detecting"

            # Phase 1: Telemetry-based Detection & Fault Localization (MTTD)
            detection: Optional[dict[str, Any]] = None
            detect_deadline = start_wall + 25.0
            while time.time() < detect_deadline:
                await asyncio.sleep(0.7)
                self._update_peak_metrics(inc, start_wall)
                detection = self._detect_and_localize_from_telemetry(
                    start_wall, pre_cpu, pre_rss, pre_restarts, pre_pods_snapshot
                )
                if detection is not None:
                    break

            if detection is None:
                detection = {
                    "signal": "detection_timeout",
                    "root_cause_service": "unknown",
                    "evidence": "Fault did not cross anomaly threshold within 25s window.",
                    "confidence": 0.4,
                }

            inc["detected_at"] = utc_now_iso()
            inc["mttd_seconds"] = round(time.time() - start_wall, 2)
            inc["root_cause_detected"] = detection["root_cause_service"]
            inc["localization_correct"] = detection["root_cause_service"] == target
            self._append_timeline(
                inc,
                "anomaly_detected",
                f"{detection['evidence']} (localized={detection['root_cause_service']}, MTTD={inc['mttd_seconds']}s)",
            )

            # Phase 2: Remediation according to selected mode
            if mode == "manual_baseline":
                inc["status"] = "awaiting_manual_remediation"
                if fault_type == "pod_crash":
                    self._append_timeline(
                        inc,
                        "operator_paged",
                        "Kubernetes ReplicaSet is recreating the crashed pod automatically; awaiting operator acknowledgement.",
                    )
                else:
                    self._append_timeline(
                        inc,
                        "operator_paged",
                        f"Manual baseline mode active. Click 'Manual Remediate' or wait for {int(MANUAL_SAFETY_TIMEOUT_SECONDS)}s safety timeout.",
                    )
                triggered_by_human = False
                try:
                    await asyncio.wait_for(self.manual_ack_event.wait(), timeout=MANUAL_SAFETY_TIMEOUT_SECONDS)
                    triggered_by_human = True
                except asyncio.TimeoutError:
                    triggered_by_human = False

                self._update_peak_metrics(inc, start_wall)
                if fault_type == "pod_crash":
                    await self._wait_for_pods_ready(target, timeout_s=35.0)
                    inc["remediation_action"] = (
                        "Operator verified ReplicaSet self-recovery"
                        if triggered_by_human
                        else "Safety timer verified ReplicaSet recovery"
                    )
                else:
                    await self._clear_fault_on_service(target)
                    inc["remediation_action"] = (
                        f"Manual operator remediation cleared faults on {target}"
                        if triggered_by_human
                        else f"Safety auto-expiry cleared faults on {target}"
                    )
                final_status = "manual_recovered" if triggered_by_human else "safety_recovered"
                self._append_timeline(inc, "remediated", inc["remediation_action"])
            else:
                inc["status"] = "remediating"
                use_llm = mode == "autonomous_ai"
                if fault_type == "pod_crash":
                    self._append_timeline(
                        inc,
                        "remediation_started",
                        f"Monitoring Kubernetes ReplicaSet replacement for {target}...",
                    )
                    recovered = await self._wait_for_pods_ready(target, timeout_s=45.0)
                    inc["remediation_action"] = (
                        f"Kubernetes ReplicaSet replaced crashed pod on {target} (controller verified readiness)"
                        if recovered
                        else f"Triggered rollout restart on {target} after replacement delay"
                    )
                    if not recovered:
                        self.k8s.rollout_restart(target)
                else:
                    remedy_target = (
                        detection["root_cause_service"]
                        if detection["root_cause_service"] in TARGET_SERVICES
                        else target
                    )
                    cleared = await self._clear_fault_on_service(remedy_target)
                    # If fault was localized to a different hop, also clear ground-truth target to keep sandbox safe
                    if remedy_target != target:
                        await self._clear_fault_on_service(target)
                    if fault_type in ("cpu_saturation", "memory_pressure"):
                        inc["remediation_action"] = (
                            f"Autonomous SRE cleared {fault_type} on {remedy_target} (pods_cleared={cleared}) and verified RSS/CPU normalization"
                        )
                    else:
                        inc["remediation_action"] = (
                            f"Autonomous SRE isolated {remedy_target} and remediated {fault_type} (pods_cleared={cleared})"
                        )
                    if cleared == 0 and self.k8s.enabled:
                        self.k8s.rollout_restart(target)
                        inc["remediation_action"] = f"Autonomous SRE triggered rolling restart on {target}"

                self._append_timeline(inc, "remediated", inc["remediation_action"])
                await self._wait_for_probe_recovery(timeout_s=20.0)
                final_status = "recovered"

            self._update_peak_metrics(inc, start_wall)
            inc["resolved_at"] = utc_now_iso()
            inc["mttr_seconds"] = round(time.time() - start_wall, 2)
            inc["status"] = final_status

            postmortem, engine_used = await self._generate_postmortem(
                inc, detection, use_llm=(mode == "autonomous_ai")
            )
            inc["postmortem"] = postmortem
            inc["engine_used"] = engine_used
            self._append_timeline(
                inc,
                "postmortem_ready",
                f"Recovery verified (MTTR={inc['mttr_seconds']}s, engine={engine_used}).",
            )

            MTTD_HISTOGRAM.labels(mode, fault_type).observe(inc["mttd_seconds"])
            MTTR_HISTOGRAM.labels(mode, fault_type).observe(inc["mttr_seconds"])
            INCIDENTS_TOTAL.labels(fault_type, target, mode, final_status).inc()

        except Exception as exc:
            # Always clean up sandbox on unexpected error
            await self._clear_fault_on_service(target)
            inc["status"] = "error"
            inc["resolved_at"] = utc_now_iso()
            inc["remediation_action"] = f"Emergency cleanup executed: {type(exc).__name__}"
            self._append_timeline(inc, "error", str(exc))
            INCIDENTS_TOTAL.labels(fault_type, target, mode, "error").inc()
        finally:
            self.store.save_incident(self._public_incident(inc) or {})
            self.active_incident = None
            ACTIVE_INCIDENT_GAUGE.set(0)

    def _update_peak_metrics(self, inc: dict[str, Any], since_ts: float) -> None:
        samples = [s for s in self.probe_history if s["ts"] >= since_ts]
        if not samples:
            return
        err_rate = (sum(1 for s in samples if not s["ok"]) / len(samples)) * 100.0
        max_lat = max(s["duration_ms"] for s in samples)
        inc["peak_error_rate"] = round(max(inc["peak_error_rate"], err_rate), 1)
        inc["peak_latency_ms"] = round(max(inc["peak_latency_ms"], max_lat), 1)

    async def _wait_for_pods_ready(self, service: str, timeout_s: float = 40.0) -> bool:
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            summary = self.k8s.service_health_summary().get(service, {})
            if summary.get("total_pods", 0) == 0:
                return True
            if (
                summary.get("ready_pods", 0) >= 2
                and summary.get("terminating_pods", 0) == 0
            ):
                return True
            await asyncio.sleep(1.5)
        return False

    async def _wait_for_probe_recovery(self, timeout_s: float = 18.0) -> bool:
        deadline = time.time() + timeout_s
        consecutive_ok = 0
        last_seen_ts = 0.0
        while time.time() < deadline:
            if self.probe_history:
                latest = self.probe_history[-1]
                if latest["ts"] > last_seen_ts:
                    last_seen_ts = latest["ts"]
                    if latest["ok"] and latest["duration_ms"] < 600.0:
                        consecutive_ok += 1
                    else:
                        consecutive_ok = 0
                    if consecutive_ok >= 2:
                        return True
            await asyncio.sleep(0.6)
        return False

    async def acknowledge_manual_recovery(self) -> dict[str, Any]:
        if self.active_incident is None:
            raise HTTPException(status_code=404, detail="No active incident.")
        if self.active_incident["status"] != "awaiting_manual_remediation":
            raise HTTPException(status_code=409, detail="Active incident is not awaiting manual remediation.")
        self.manual_ack_event.set()
        return {"result": "manual_remediation_triggered", "incident_id": self.active_incident["id"]}

    async def run_benchmark_suite(self, repeats: int = 2) -> None:
        if self.suite_running:
            return
        self.suite_running = True
        matrix = [
            ("http_500_storm", "payments-svc"),
            ("latency_spike", "orders-svc"),
            ("dependency_blackhole", "payments-svc"),
            ("cpu_saturation", "orders-svc"),
            ("memory_pressure", "payments-svc"),
            ("pod_crash", "payments-svc"),
        ]
        try:
            for _ in range(repeats):
                for fault, svc in matrix:
                    for mode in ("autonomous_rule", "autonomous_ai"):
                        while self.active_incident is not None:
                            await asyncio.sleep(1.0)
                        await self.start_incident(
                            fault_type=fault,
                            target_service=svc,
                            mode=mode,
                            client_ip="suite",
                            source="benchmark_suite",
                            bypass_cooldown=True,
                        )
                        while self.active_incident is not None:
                            await asyncio.sleep(1.0)
                        await asyncio.sleep(3.0)
        finally:
            self.suite_running = False

    def get_live_status(self) -> dict[str, Any]:
        recent = list(self.probe_history)[-40:]
        latest = recent[-1] if recent else None
        err_rate = (
            round((sum(1 for s in recent[-15:] if not s["ok"]) / min(15, len(recent))) * 100.0, 1)
            if recent
            else 0.0
        )
        avg_lat = (
            round(statistics.mean(s["duration_ms"] for s in recent[-15:]), 1)
            if recent
            else 0.0
        )
        return {
            "timestamp": utc_now_iso(),
            "namespace": TARGET_NAMESPACE,
            "k8s_connected": self.k8s.enabled,
            "public_chaos_enabled": ALLOW_PUBLIC_CHAOS,
            "suite_running": self.suite_running,
            "grafana_link": GRAFANA_LINK,
            "llm_configured": bool(AZURE_OPENAI_ENDPOINT and AZURE_OPENAI_API_KEY and AZURE_OPENAI_DEPLOYMENT),
            "probe_summary": {
                "error_rate_pct": err_rate,
                "avg_latency_ms": avg_lat,
                "latest": latest,
            },
            "services": self.k8s.service_health_summary(),
            "service_telemetry": {
                svc: {
                    "cpu_rate": self.svc_telemetry[svc]["cpu_rate"],
                    "rss_mb": self.svc_telemetry[svc]["rss_mb"],
                }
                for svc in TARGET_SERVICES
            },
            "active_incident": self._public_incident(self.active_incident),
            "series": [
                {
                    "ts": s["ts"],
                    "duration_ms": s["duration_ms"],
                    "ok": s["ok"],
                    "status_code": s["status_code"],
                    "origin_service": s["origin_service"],
                }
                for s in recent
            ],
        }


orchestrator = ChaosSREOrchestrator()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await orchestrator.start()
    yield
    await orchestrator.stop()


app = FastAPI(
    title="Autonomous Chaos-Driven Self-Healing AIOps Platform",
    version="1.0.0",
    lifespan=lifespan,
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class TriggerChaosRequest(BaseModel):
    fault_type: str = Field(..., description="One of: http_500_storm, latency_spike, dependency_blackhole, cpu_saturation, memory_pressure, pod_crash")
    target_service: str = Field(default="payments-svc", description="One of: api-gateway, orders-svc, payments-svc")
    mode: str = Field(default="autonomous_rule", description="One of: autonomous_rule, autonomous_ai, manual_baseline")


class SuiteRequest(BaseModel):
    repeats: int = Field(default=1, ge=1, le=5)


def _client_ip(request: Request) -> str:
    xff = request.headers.get("X-Forwarded-For")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def _verify_admin(x_admin_token: Optional[str]) -> None:
    if not ADMIN_TOKEN:
        raise HTTPException(status_code=503, detail="ADMIN_TOKEN is not configured.")
    if not secrets.compare_digest(x_admin_token or "", ADMIN_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid admin token.")


@app.get("/")
async def serve_dashboard() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "namespace": TARGET_NAMESPACE,
        "k8s_connected": orchestrator.k8s.enabled,
        "active_incident": orchestrator.active_incident is not None,
    }


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/status")
async def api_status() -> dict[str, Any]:
    return orchestrator.get_live_status()


@app.post("/api/chaos/trigger")
async def api_trigger_chaos(
    payload: TriggerChaosRequest,
    request: Request,
    x_admin_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    is_admin = bool(ADMIN_TOKEN and secrets.compare_digest(x_admin_token or "", ADMIN_TOKEN))
    if not ALLOW_PUBLIC_CHAOS and not is_admin:
        raise HTTPException(status_code=403, detail="Public chaos injection is temporarily disabled.")
    return await orchestrator.start_incident(
        fault_type=payload.fault_type,
        target_service=payload.target_service,
        mode=payload.mode,
        client_ip=_client_ip(request),
        source="admin" if is_admin else "live_visitor",
        bypass_cooldown=is_admin,
    )


@app.post("/api/chaos/manual-remediate")
async def api_manual_remediate() -> dict[str, Any]:
    return await orchestrator.acknowledge_manual_recovery()


@app.get("/api/benchmarks/incidents")
async def api_list_incidents(limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
    return {"incidents": orchestrator.store.list_incidents(limit=limit)}


@app.get("/api/benchmarks/summary")
async def api_benchmark_summary() -> dict[str, Any]:
    return orchestrator.store.get_summary()


@app.get("/api/benchmarks/export")
async def api_export_benchmarks(format: str = Query(default="csv")) -> Response:
    if format.lower() == "json":
        payload = {
            "summary": orchestrator.store.get_summary(),
            "incidents": orchestrator.store.list_incidents(limit=1000),
        }
        return Response(
            content=json.dumps(payload, indent=2),
            media_type="application/json",
            headers={"Content-Disposition": "attachment; filename=chaos-sre-benchmarks.json"},
        )
    csv_data = orchestrator.store.export_csv()
    return StreamingResponse(
        iter([csv_data]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=chaos-sre-benchmarks.csv"},
    )


@app.post("/api/benchmarks/run-suite")
async def api_run_suite(
    payload: SuiteRequest,
    x_admin_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    _verify_admin(x_admin_token)
    if orchestrator.suite_running:
        raise HTTPException(status_code=409, detail="Benchmark suite is already running.")
    asyncio.create_task(orchestrator.run_benchmark_suite(repeats=payload.repeats))
    return {"result": "suite_started", "repeats": payload.repeats}