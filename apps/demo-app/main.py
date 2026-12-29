import asyncio
import math
import os
import random
import secrets
import threading
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Optional

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from pydantic import BaseModel, Field

SERVICE_NAME = os.getenv("SERVICE_NAME", "api-gateway")
SERVICE_ROLE = os.getenv("SERVICE_ROLE", "gateway").lower()  # gateway | orders | payments
DOWNSTREAM_URL = os.getenv("DOWNSTREAM_URL", "").rstrip("/")
POD_NAME = os.getenv("POD_NAME", os.getenv("HOSTNAME", "local-pod"))
CHAOS_TOKEN = os.getenv("CHAOS_TOKEN", "")
ALLOW_UNAUTH_CHAOS = os.getenv("ALLOW_UNAUTH_CHAOS", "false").lower() == "true"
MAX_FAULT_TTL_SECONDS = int(os.getenv("MAX_FAULT_TTL_SECONDS", "180"))
MAX_MEMORY_MB = int(os.getenv("MAX_MEMORY_MB", "256"))
MAX_CPU_WORKERS = int(os.getenv("MAX_CPU_WORKERS", "4"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "4.0"))

# Prometheus telemetry metrics
HTTP_REQUESTS_TOTAL = Counter(
    "sre_http_requests_total",
    "Total HTTP requests handled by this microservice",
    ["service", "role", "endpoint", "status_code"],
)
HTTP_REQUEST_DURATION = Histogram(
    "sre_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "role", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.5, 5.0, 10.0),
)
ACTIVE_FAULT_GAUGE = Gauge(
    "sre_active_fault",
    "Indicates whether a specific chaos fault is currently active (1=active, 0=inactive)",
    ["service", "fault_type"],
)
ALLOCATED_LEAK_MB = Gauge(
    "sre_simulated_memory_mb",
    "Simulated memory pressure allocated by chaos injector in MB",
    ["service"],
)
DOWNSTREAM_ERRORS_TOTAL = Counter(
    "sre_downstream_errors_total",
    "Total failed downstream dependency calls",
    ["service", "downstream_url", "reason"],
)


class FaultState:
    """Thread-safe in-memory chaos fault controller with bounded TTL safety nets."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.http_500_rate: float = 0.0
        self.http_500_until: float = 0.0

        self.latency_ms: int = 0
        self.latency_until: float = 0.0

        self.blackhole: bool = False
        self.blackhole_until: float = 0.0

        self.cpu_workers: int = 0
        self.cpu_until: float = 0.0
        self._cpu_stop = threading.Event()
        self._cpu_threads: list[threading.Thread] = []

        self.memory_mb: int = 0
        self.memory_until: float = 0.0
        self._memory_chunks: list[bytearray] = []

    def _update_gauges(self, now: float) -> None:
        ACTIVE_FAULT_GAUGE.labels(SERVICE_NAME, "http_500_storm").set(
            1 if self.http_500_rate > 0 and now < self.http_500_until else 0
        )
        ACTIVE_FAULT_GAUGE.labels(SERVICE_NAME, "latency_spike").set(
            1 if self.latency_ms > 0 and now < self.latency_until else 0
        )
        ACTIVE_FAULT_GAUGE.labels(SERVICE_NAME, "dependency_blackhole").set(
            1 if self.blackhole and now < self.blackhole_until else 0
        )
        ACTIVE_FAULT_GAUGE.labels(SERVICE_NAME, "cpu_saturation").set(
            1 if self.cpu_workers > 0 and now < self.cpu_until else 0
        )
        ACTIVE_FAULT_GAUGE.labels(SERVICE_NAME, "memory_pressure").set(
            1 if self.memory_mb > 0 and now < self.memory_until else 0
        )
        ALLOCATED_LEAK_MB.labels(SERVICE_NAME).set(len(self._memory_chunks))

    def _stop_cpu_threads_unlocked(self) -> None:
        self._cpu_stop.set()
        threads = self._cpu_threads
        self._cpu_threads = []
        for t in threads:
            t.join(timeout=0.5)
        self._cpu_stop = threading.Event()
        self.cpu_workers = 0
        self.cpu_until = 0.0

    def _cpu_burn_loop(self, stop_event: threading.Event, deadline: float) -> None:
        x = 1.0001
        while not stop_event.is_set() and time.time() < deadline:
            for _ in range(25000):
                x = math.sqrt(x * 1.00001) + math.sin(x)
                if x > 1e6:
                    x = 1.0001

    def inject(
        self,
        fault_type: str,
        duration_seconds: int,
        intensity: float,
    ) -> dict[str, Any]:
        ttl = max(5, min(int(duration_seconds), MAX_FAULT_TTL_SECONDS))
        now = time.time()
        deadline = now + ttl

        with self._lock:
            if fault_type == "http_500_storm":
                self.http_500_rate = max(0.05, min(float(intensity), 1.0))
                self.http_500_until = deadline
            elif fault_type == "latency_spike":
                # intensity interpreted as milliseconds if > 10, else scaled up to 3500ms
                ms = int(intensity) if intensity > 10 else int(max(0.1, min(intensity, 1.0)) * 3000)
                self.latency_ms = max(100, min(ms, 4500))
                self.latency_until = deadline
            elif fault_type == "dependency_blackhole":
                self.blackhole = True
                self.blackhole_until = deadline
            elif fault_type == "cpu_saturation":
                self._stop_cpu_threads_unlocked()
                workers = int(round(intensity)) if intensity >= 1 else 2
                workers = max(1, min(workers, MAX_CPU_WORKERS))
                self.cpu_workers = workers
                self.cpu_until = deadline
                stop_ev = self._cpu_stop
                for i in range(workers):
                    thread = threading.Thread(
                        target=self._cpu_burn_loop,
                        args=(stop_ev, deadline),
                        name=f"chaos-cpu-{i}",
                        daemon=True,
                    )
                    thread.start()
                    self._cpu_threads.append(thread)
            elif fault_type == "memory_pressure":
                target_mb = int(round(intensity)) if intensity >= 1 else 128
                target_mb = max(16, min(target_mb, MAX_MEMORY_MB))
                self._memory_chunks = []
                # Allocate in 1 MB chunks filled with non-zero bytes so OS commits pages
                for _ in range(target_mb):
                    self._memory_chunks.append(bytearray(b"\x5a" * (1024 * 1024)))
                self.memory_mb = target_mb
                self.memory_until = deadline
            else:
                raise ValueError(f"Unsupported fault type: {fault_type}")

            self._update_gauges(now)
            return self.snapshot_unlocked(now)

    def clear(self, fault_type: Optional[str] = None) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            if fault_type in (None, "all", "http_500_storm"):
                self.http_500_rate = 0.0
                self.http_500_until = 0.0
            if fault_type in (None, "all", "latency_spike"):
                self.latency_ms = 0
                self.latency_until = 0.0
            if fault_type in (None, "all", "dependency_blackhole"):
                self.blackhole = False
                self.blackhole_until = 0.0
            if fault_type in (None, "all", "cpu_saturation"):
                self._stop_cpu_threads_unlocked()
            if fault_type in (None, "all", "memory_pressure"):
                self._memory_chunks.clear()
                self.memory_mb = 0
                self.memory_until = 0.0

            self._update_gauges(now)
            return self.snapshot_unlocked(now)

    def reap_expired(self) -> None:
        now = time.time()
        with self._lock:
            if self.http_500_rate > 0 and now >= self.http_500_until:
                self.http_500_rate = 0.0
                self.http_500_until = 0.0
            if self.latency_ms > 0 and now >= self.latency_until:
                self.latency_ms = 0
                self.latency_until = 0.0
            if self.blackhole and now >= self.blackhole_until:
                self.blackhole = False
                self.blackhole_until = 0.0
            if self.cpu_workers > 0 and now >= self.cpu_until:
                self._stop_cpu_threads_unlocked()
            if self.memory_mb > 0 and now >= self.memory_until:
                self._memory_chunks.clear()
                self.memory_mb = 0
                self.memory_until = 0.0
            self._update_gauges(now)

    def evaluate_request_fault(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            return {
                "blackhole": self.blackhole and now < self.blackhole_until,
                "http_500_rate": self.http_500_rate if now < self.http_500_until else 0.0,
                "latency_ms": self.latency_ms if now < self.latency_until else 0,
            }

    def snapshot_unlocked(self, now: float) -> dict[str, Any]:
        active: list[str] = []
        details: dict[str, Any] = {}

        if self.http_500_rate > 0 and now < self.http_500_until:
            active.append("http_500_storm")
            details["http_500_storm"] = {
                "rate": self.http_500_rate,
                "remaining_s": round(self.http_500_until - now, 1),
            }
        if self.latency_ms > 0 and now < self.latency_until:
            active.append("latency_spike")
            details["latency_spike"] = {
                "latency_ms": self.latency_ms,
                "remaining_s": round(self.latency_until - now, 1),
            }
        if self.blackhole and now < self.blackhole_until:
            active.append("dependency_blackhole")
            details["dependency_blackhole"] = {
                "remaining_s": round(self.blackhole_until - now, 1),
            }
        if self.cpu_workers > 0 and now < self.cpu_until:
            active.append("cpu_saturation")
            details["cpu_saturation"] = {
                "workers": self.cpu_workers,
                "remaining_s": round(self.cpu_until - now, 1),
            }
        if self.memory_mb > 0 and now < self.memory_until:
            active.append("memory_pressure")
            details["memory_pressure"] = {
                "allocated_mb": len(self._memory_chunks),
                "remaining_s": round(self.memory_until - now, 1),
            }

        return {
            "service": SERVICE_NAME,
            "role": SERVICE_ROLE,
            "pod": POD_NAME,
            "active_faults": active,
            "details": details,
        }

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            return self.snapshot_unlocked(now)


fault_state = FaultState()
http_client: Optional[httpx.AsyncClient] = None
reaper_task: Optional[asyncio.Task] = None


async def _fault_reaper() -> None:
    while True:
        fault_state.reap_expired()
        await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global http_client, reaper_task
    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS, connect=1.5),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
    )
    reaper_task = asyncio.create_task(_fault_reaper())
    yield
    if reaper_task:
        reaper_task.cancel()
    fault_state.clear("all")
    if http_client:
        await http_client.aclose()


app = FastAPI(
    title=f"Chaos Sandbox Microservice ({SERVICE_NAME})",
    version="1.0.0",
    lifespan=lifespan,
)


class InjectFaultRequest(BaseModel):
    fault_type: str = Field(
        ...,
        description="http_500_storm | latency_spike | dependency_blackhole | cpu_saturation | memory_pressure",
    )
    duration_seconds: int = Field(default=60, ge=5, le=180)
    intensity: float = Field(default=0.85)


class ClearFaultRequest(BaseModel):
    fault_type: Optional[str] = Field(default="all")


def _verify_chaos_token(x_chaos_token: Optional[str]) -> None:
    if not CHAOS_TOKEN:
        if ALLOW_UNAUTH_CHAOS:
            return
        raise HTTPException(status_code=503, detail="CHAOS_TOKEN is not configured")
    if not secrets.compare_digest(x_chaos_token or "", CHAOS_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid chaos control token")


def _record_metrics(endpoint: str, status_code: int, elapsed: float) -> None:
    HTTP_REQUESTS_TOTAL.labels(SERVICE_NAME, SERVICE_ROLE, endpoint, str(status_code)).inc()
    HTTP_REQUEST_DURATION.labels(SERVICE_NAME, SERVICE_ROLE, endpoint).observe(elapsed)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "service": SERVICE_NAME, "role": SERVICE_ROLE, "pod": POD_NAME}


@app.get("/ready")
async def ready() -> Response:
    snap = fault_state.snapshot()
    if "dependency_blackhole" in snap["active_faults"]:
        return Response(
            content='{"status":"degraded","reason":"dependency_blackhole"}',
            status_code=503,
            media_type="application/json",
        )
    return Response(
        content=f'{{"status":"ready","service":"{SERVICE_NAME}","pod":"{POD_NAME}"}}',
        status_code=200,
        media_type="application/json",
    )


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/info")
async def info() -> dict[str, Any]:
    return {
        "service": SERVICE_NAME,
        "role": SERVICE_ROLE,
        "pod": POD_NAME,
        "downstream_configured": bool(DOWNSTREAM_URL),
        "fault_state": fault_state.snapshot(),
    }


async def _handle_business_request(request: Request, endpoint_label: str) -> dict[str, Any]:
    start = time.perf_counter()
    trace_id = request.headers.get("X-Trace-Id", uuid.uuid4().hex[:16])
    active = fault_state.evaluate_request_fault()

    # Simulate realistic micro-processing baseline latency (8-22ms)
    base_sleep_ms = random.uniform(8.0, 22.0)
    await asyncio.sleep(base_sleep_ms / 1000.0)

    # Apply latency spike fault if active on this tier
    if active["latency_ms"] > 0:
        jitter = random.uniform(0.85, 1.15)
        await asyncio.sleep((active["latency_ms"] * jitter) / 1000.0)

    # Apply blackhole fault (simulates hung/unresponsive dependency)
    if active["blackhole"]:
        await asyncio.sleep(2.2)
        elapsed = time.perf_counter() - start
        _record_metrics(endpoint_label, 504, elapsed)
        raise HTTPException(
            status_code=504,
            detail={
                "error": "dependency_blackhole",
                "origin_service": SERVICE_NAME,
                "pod": POD_NAME,
                "trace_id": trace_id,
                "duration_ms": round(elapsed * 1000, 1),
            },
        )

    # Apply probabilistic HTTP 500 error storm
    if active["http_500_rate"] > 0 and random.random() < active["http_500_rate"]:
        elapsed = time.perf_counter() - start
        _record_metrics(endpoint_label, 500, elapsed)
        raise HTTPException(
            status_code=500,
            detail={
                "error": "injected_http_500_fault",
                "origin_service": SERVICE_NAME,
                "pod": POD_NAME,
                "trace_id": trace_id,
                "duration_ms": round(elapsed * 1000, 1),
            },
        )

    downstream_payload: Optional[dict[str, Any]] = None
    if DOWNSTREAM_URL:
        next_path = "/internal/order" if SERVICE_ROLE == "gateway" else "/internal/charge"
        target_url = f"{DOWNSTREAM_URL}{next_path}"
        assert http_client is not None
        try:
            resp = await http_client.get(target_url, headers={"X-Trace-Id": trace_id})
            if resp.status_code >= 400:
                DOWNSTREAM_ERRORS_TOTAL.labels(SERVICE_NAME, DOWNSTREAM_URL, f"http_{resp.status_code}").inc()
                elapsed = time.perf_counter() - start
                _record_metrics(endpoint_label, resp.status_code, elapsed)
                upstream_detail: Any
                try:
                    upstream_detail = resp.json().get("detail", resp.text)
                except Exception:
                    upstream_detail = resp.text
                origin = (
                    upstream_detail.get("origin_service", "downstream")
                    if isinstance(upstream_detail, dict)
                    else "downstream"
                )
                raise HTTPException(
                    status_code=resp.status_code,
                    detail={
                        "error": "downstream_failure",
                        "origin_service": origin,
                        "propagated_through": SERVICE_NAME,
                        "pod": POD_NAME,
                        "trace_id": trace_id,
                        "downstream_detail": upstream_detail,
                        "duration_ms": round(elapsed * 1000, 1),
                    },
                )
            downstream_payload = resp.json()
        except httpx.TimeoutException:
            DOWNSTREAM_ERRORS_TOTAL.labels(SERVICE_NAME, DOWNSTREAM_URL, "timeout").inc()
            elapsed = time.perf_counter() - start
            _record_metrics(endpoint_label, 504, elapsed)
            raise HTTPException(
                status_code=504,
                detail={
                    "error": "downstream_timeout",
                    "origin_service": SERVICE_NAME,
                    "downstream_url": DOWNSTREAM_URL,
                    "trace_id": trace_id,
                    "duration_ms": round(elapsed * 1000, 1),
                },
            )
        except httpx.HTTPError as exc:
            DOWNSTREAM_ERRORS_TOTAL.labels(SERVICE_NAME, DOWNSTREAM_URL, "connection_error").inc()
            elapsed = time.perf_counter() - start
            _record_metrics(endpoint_label, 502, elapsed)
            raise HTTPException(
                status_code=502,
                detail={
                    "error": "downstream_unreachable",
                    "origin_service": SERVICE_NAME,
                    "reason": type(exc).__name__,
                    "trace_id": trace_id,
                    "duration_ms": round(elapsed * 1000, 1),
                },
            )

    elapsed = time.perf_counter() - start
    _record_metrics(endpoint_label, 200, elapsed)

    hops = [
        {
            "service": SERVICE_NAME,
            "role": SERVICE_ROLE,
            "pod": POD_NAME,
            "status": 200,
            "duration_ms": round(elapsed * 1000, 1),
        }
    ]
    if downstream_payload and isinstance(downstream_payload.get("hops"), list):
        hops.extend(downstream_payload["hops"])

    return {
        "status": "ok",
        "trace_id": trace_id,
        "service": SERVICE_NAME,
        "pod": POD_NAME,
        "total_duration_ms": round(elapsed * 1000, 1),
        "hops": hops,
    }


@app.get("/api/checkout")
async def api_checkout(request: Request) -> dict[str, Any]:
    return await _handle_business_request(request, "/api/checkout")


@app.get("/internal/order")
async def internal_order(request: Request) -> dict[str, Any]:
    return await _handle_business_request(request, "/internal/order")


@app.get("/internal/charge")
async def internal_charge(request: Request) -> dict[str, Any]:
    return await _handle_business_request(request, "/internal/charge")


@app.get("/chaos/status")
async def chaos_status(x_chaos_token: Optional[str] = Header(default=None)) -> dict[str, Any]:
    _verify_chaos_token(x_chaos_token)
    return fault_state.snapshot()


@app.post("/chaos/inject")
async def chaos_inject(
    payload: InjectFaultRequest,
    x_chaos_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    _verify_chaos_token(x_chaos_token)
    try:
        state = fault_state.inject(
            fault_type=payload.fault_type,
            duration_seconds=payload.duration_seconds,
            intensity=payload.intensity,
        )
        return {"result": "injected", "state": state}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/chaos/clear")
async def chaos_clear(
    payload: ClearFaultRequest,
    x_chaos_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    _verify_chaos_token(x_chaos_token)
    state = fault_state.clear(payload.fault_type)
    return {"result": "cleared", "state": state}


@app.post("/chaos/crash")
async def chaos_crash(x_chaos_token: Optional[str] = Header(default=None)) -> dict[str, Any]:
    _verify_chaos_token(x_chaos_token)

    def _delayed_exit() -> None:
        time.sleep(0.25)
        os._exit(137)

    threading.Thread(target=_delayed_exit, daemon=True).start()
    return {"result": "crashing_pod", "service": SERVICE_NAME, "pod": POD_NAME}